#include "plugin/auto_tune/chain.h"

#include <algorithm>
#include <cmath>
#include <functional>
#include <map>

#include "db/db_impl/db_impl.h"
#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/memory.h"
#include "plugin/auto_tune/methods/methods.h"
#include "plugin/auto_tune/prune.h"
#include "plugin/auto_tune/recording.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/table.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr uint64_t kTunerSeedOffset = 0x9e3779b97f4a7c15ull;
// A trial stops once the process holds this share of the memory limit.
constexpr uint64_t kCeilingTenths = 9;
// With a memory limit, trials stop once one leaves this much behind.
constexpr uint64_t kKeptLimit = uint64_t{64} << 20;
// The caches the cost order weighs are this many times the live ones.
constexpr double kCacheGrown = 4.0;

// The window's point-read keys in order, and the mean size of a row a Get
// found.
Status ReadPointKeys(const std::shared_ptr<FileSystem>& fs,
                     const std::string& path, std::vector<std::string>* keys,
                     double* row_bytes) {
  std::unique_ptr<RecordingReader> reader;
  Status s = RecordingReader::Open(fs, path, &reader);
  if (!s.ok()) {
    return s;
  }
  Record record;
  uint64_t rows = 0;
  double bytes = 0.0;
  while (reader->Next(&record)) {
    if (record.type == RecordType::kGet) {
      if (record.found) {
        ++rows;
        bytes += static_cast<double>(record.key.size() + record.value_size);
      }
      keys->push_back(std::move(record.key));
    } else if (record.type == RecordType::kMultiGet) {
      for (std::string& key : record.keys) {
        keys->push_back(std::move(key));
      }
    }
  }
  *row_bytes = rows > 0 ? bytes / static_cast<double>(rows) : 0.0;
  return reader->status();
}

class ChainTuning : public Tuning {
 public:
  ChainTuning(const AutoTuneOptions& options,
              std::unique_ptr<KnobSelector> selector,
              std::unique_ptr<Tuner> tuner)
      : options_(options),
        selector_(std::move(selector)),
        tuner_(std::move(tuner)),
        seed_(options.seed != 0 ? options.seed
                                : SystemClock::Default()->NowNanos()) {}

  Status Run(const Window& window, DB* live, const std::atomic<bool>& cancel,
             std::string* report) override {
    JsonWriter json;
    json.BeginObject();
    json.Key("selector").String(selector_->Name());
    json.Key("tuner").String(tuner_->Name());
    json.Key("seed").Uint(seed_ + window.number);
    Machine machine{};
    uint64_t resident = 0;
    uint64_t ceiling = 0;
    Status s = TrialMachine(live, &machine, &resident, &ceiling);
    const ValidationPolicy policy{options_.relax_doc};
    std::unique_ptr<TrialRunner> trials;
    if (s.ok()) {
      json.Key("trial_memory_bytes").Uint(machine.memory_bytes);
      json.Key("resident_bytes").Uint(resident);
      json.Key("memory_ceiling_bytes").Uint(ceiling);
      TrialSetup setup;
      setup.live = live;
      setup.fs = live->GetEnv()->GetFileSystem();
      setup.snapshot = window.snapshot;
      setup.recording = window.recording;
      setup.dir = window.snapshot + ".trials";
      setup.machine = machine;
      setup.policy = policy;
      setup.time_cap = options_.trial_time_cap;
      setup.memory_ceiling = ceiling;
      setup.kept_limit = ceiling > 0 ? kKeptLimit : 0;
      setup.budget = static_cast<uint64_t>(options_.trial_budget) + Reserve();
      setup.cancel = &cancel;
      setup.before_trial = options_.before_trial;
      setup.on_start = [&](const TrialResult& trial) {
        JsonWriter event;
        event.BeginObject()
            .Key("phase")
            .Uint(window.phase)
            .Key("window")
            .Uint(window.number)
            .Key("trial")
            .Uint(trial.id);
        if (trial.repeat) {
          event.Key("repeat").Bool(true);
        }
        event.Key("change");
        WriteChange(trial.change, &event);
        event.EndObject();
        Emit("trial_started", event.str());
      };
      setup.on_trial = [&](const TrialResult& trial) {
        JsonWriter event;
        event.BeginObject()
            .Key("phase")
            .Uint(window.phase)
            .Key("window")
            .Uint(window.number)
            .Key("trial");
        trial.WriteJson(&event);
        event.EndObject();
        Emit("trial", event.str());
      };
      s = NewSnapshotTrialRunner(setup, &trials);
    }
    if (s.ok()) {
      s = Chain(window, live, cancel, trials.get(), machine, policy,
                seed_ + window.number, &json);
    }
    trials.reset();
    json.Key("status").String(s.ToString());
    json.EndObject();
    *report = json.str();
    return s;
  }

 private:
  // The machine trials are checked against, and the memory at which a trial
  // stops (zero without a memory limit). A trial runs beside the live
  // database, which holds still while it is tuned, so its candidates get
  // what the process does not hold yet (where that is unknown, what the live
  // database's memtables and caches leave).
  Status TrialMachine(DB* live, Machine* machine, uint64_t* resident,
                      uint64_t* ceiling) const {
    *machine = Machine::Detect();
    *ceiling = 0;
    if (options_.memory_limit > 0) {
      machine->memory_bytes = options_.memory_limit;
      *ceiling = options_.memory_limit / 10 * kCeilingTenths;
    }
    ReleaseFreeMemory();
    *resident = ResidentBytes();
    Settings current;
    const Status s = ReadSettings(live, live->DefaultColumnFamily(), &current);
    if (s.ok() && machine->memory_bytes > 0) {
      const uint64_t top = *ceiling > 0 ? *ceiling : machine->memory_bytes;
      const uint64_t held = *resident > 0 ? *resident : MemoryBudget(current);
      machine->memory_bytes = held < top ? top - held : 1;
    }
    return s;
  }

  Status Chain(const Window& window, DB* live,
               const std::atomic<bool>& cancel, TrialRunner* trials,
               const Machine& machine, const ValidationPolicy& policy,
               uint64_t seed, JsonWriter* json) {
    const TrialResult* baseline = nullptr;
    Status s = trials->Run(Settings(), &baseline);
    if (!s.ok()) {
      return s;
    }
    json->Key("baseline");
    baseline->WriteJson(json);
    if (baseline->outcome != TrialResult::Outcome::kMeasured) {
      return Status::Aborted("the baseline trial did not finish",
                             OutcomeName(baseline->outcome));
    }

    WindowShape shape;
    for (size_t kind = 0; kind < shape.counts.size(); ++kind) {
      shape.counts[kind] = window.mix.count(static_cast<Profile::Kind>(kind));
    }
    shape.prefix_iterators = window.mix.prefix_iterators();
    shape.read_nanos = baseline->replay.read_nanos;
    shape.scan_nanos = baseline->replay.scan_nanos;
    shape.write_nanos = baseline->replay.write_nanos;
    shape.pending_compaction_bytes = window.pending_compaction_bytes;
    const Pruning pruning =
        Prune(trials->current(), shape, machine, options_.prune_share);
    json->Key("pruning");
    pruning.WriteJson(json);
    Space space = BuildSpace(pruning.kept, trials->current(), machine, policy);
    NarrowSpace(options_.ranges, &space);
    json->Key("space");
    space.WriteJson(json);

    Objective objective{options_.min_improvement, options_.stall_slack};
    if (options_.count_debt && baseline->replay.nanos > 0) {
      objective.debt_rate = static_cast<double>(baseline->compaction_read_bytes) *
                            1e9 / static_cast<double>(baseline->replay.nanos);
    }
    json->Key("objective")
        .BeginObject()
        .Key("count_debt")
        .Bool(options_.count_debt)
        .Key("debt_rate")
        .Double(objective.debt_rate)
        .Key("baseline_score")
        .Double(objective.Score(*baseline))
        .EndObject();
    const std::map<std::string, double> relevance =
        GroupRelevance(space, *baseline, objective);
    json->Key("relevance").BeginObject();
    for (const std::pair<const std::string, double>& group : relevance) {
      json->Key(group.first).Double(group.second);
    }
    json->EndObject();
    const uint64_t reserve = Reserve();
    const auto budget = [&]() {
      return trials->remaining() > reserve ? trials->remaining() - reserve : 0;
    };
    MethodContext context;
    context.space = &space;
    context.trials = trials;
    context.objective = &objective;
    context.machine = machine;
    context.policy = policy;
    context.budget = static_cast<uint64_t>(
        options_.selection_share * static_cast<double>(budget()));
    context.seed = seed;
    context.baseline = baseline;
    context.profile = window.profile;
    context.tree = window.tree;
    context.ranker = options_.knob_ranker.get();
    if (options_.group_order == "signals") {
      context.relevance = &relevance;
    }
    std::map<std::string, GroupCost> costs;
    if (options_.group_order == "costs") {
      s = WindowCosts(window, live, *baseline, objective, space, &costs,
                      json);
      if (!s.ok()) {
        return s;
      }
      context.costs = &costs;
    }
    std::vector<RankedKnob> ranked;
    s = selector_->Select(context, &ranked);
    json->Key("selector_status").String(s.ToString());
    if (!s.ok() && !s.IsIncomplete()) {
      return s;
    }
    const size_t top = options_.top_knobs > 0 && selector_->Ranks()
                           ? std::min(ranked.size(),
                                      static_cast<size_t>(options_.top_knobs))
                           : ranked.size();
    std::vector<std::string> chosen;
    json->Key("ranked").BeginArray();
    for (size_t i = 0; i < ranked.size(); ++i) {
      json->BeginObject()
          .Key("knob")
          .String(ranked[i].knob)
          .Key("importance")
          .Double(ranked[i].importance)
          .Key("direction")
          .Int(ranked[i].direction)
          .Key("tuned")
          .Bool(i < top)
          .EndObject();
      if (i < top) {
        chosen.push_back(ranked[i].knob);
      }
    }
    json->EndArray();

    const Space tuned = space.Subspace(chosen);
    context.space = &tuned;
    context.budget = budget();
    context.seed = seed ^ kTunerSeedOffset;
    s = tuner_->Tune(context);
    json->Key("tuner_status").String(s.ToString());
    if (!s.ok() && !s.IsIncomplete()) {
      return s;
    }

    const TrialResult* winner = nullptr;
    for (const TrialResult* trial : trials->results()) {
      if (trial != baseline && !trial->repeat &&
          objective.Beats(*trial, *baseline) &&
          (winner == nullptr ||
           objective.Score(*trial) > objective.Score(*winner))) {
        winner = trial;
      }
    }
    bool confirmed = winner != nullptr;
    if (winner != nullptr && options_.confirm_trials > 1) {
      s = Confirm(trials, *winner, objective, &confirmed, json);
      if (!s.ok() && !s.IsIncomplete()) {
        WriteTrials(*trials, objective, json);
        return s;
      }
    }
    WriteTrials(*trials, objective, json);
    if (winner == nullptr || !confirmed) {
      json->Key("winner");
      if (winner == nullptr) {
        json->Null();
      } else {
        json->Uint(winner->id);
      }
      json->Key("applied").Bool(false);
      return Status::OK();
    }
    json->Key("winner").Uint(winner->id);
    json->Key("improvement")
        .Double(objective.Score(*winner) / objective.Score(*baseline) - 1.0);
    if (cancel.load()) {
      return Status::Aborted("cancelled before applying the winner");
    }
    return ApplyToLive(live, trials->current(), winner->change, json);
  }

  // What each group of the space can act on in the baseline trial, from the
  // window's point reads and the live caches, compaction and flush slots.
  static Status WindowCosts(const Window& window, DB* live,
                            const TrialResult& baseline,
                            const Objective& objective, const Space& space,
                            std::map<std::string, GroupCost>* groups,
                            JsonWriter* json) {
    CacheGain gain;
    {
      std::vector<std::string> keys;
      double row_bytes = 0.0;
      const Status s = ReadPointKeys(live->GetEnv()->GetFileSystem(),
                                     window.recording, &keys, &row_bytes);
      if (!s.ok()) {
        return s;
      }
      const Options options = live->GetOptions();
      uint64_t block_slots = 0;
      const BlockBasedTableOptions* table =
          options.table_factory == nullptr
              ? nullptr
              : options.table_factory->GetOptions<BlockBasedTableOptions>();
      if (table != nullptr && !table->no_block_cache &&
          table->block_cache != nullptr && table->block_size > 0) {
        block_slots = table->block_cache->GetCapacity() / table->block_size;
      }
      uint64_t row_slots = 0;
      if (options.row_cache != nullptr && row_bytes > 0.0) {
        row_slots = static_cast<uint64_t>(
            static_cast<double>(options.row_cache->GetCapacity()) / row_bytes);
      }
      gain = MeasureCacheGain(keys, block_slots, row_slots, kCacheGrown);
    }
    const DBOptions db = live->GetDBOptions();
    const DBImpl::BGJobLimits limits = DBImpl::GetBGJobLimits(
        db.max_background_flushes, db.max_background_compactions,
        db.max_background_jobs, true);
    const Costs costs =
        MeasureCosts(baseline, gain, objective.RepayNanos(baseline),
                     limits.max_compactions, limits.max_flushes);
    *groups = GroupCosts(space, costs);
    json->Key("costs");
    WriteCostsJson(gain, costs, *groups, json);
    return Status::OK();
  }

  // Trials kept back from the methods for the confirmation.
  uint64_t Reserve() const {
    return options_.confirm_trials > 1
               ? 2 * static_cast<uint64_t>(options_.confirm_trials - 1)
               : 0;
  }

  // Measures the winner and the current options again, alternating,
  // confirm_trials - 1 times each, and whether the winner's repeats beat the
  // current options' repeats. Only repeats count: the first trial of the
  // window is the first to read its snapshot, and the winner was picked for
  // its score.
  Status Confirm(TrialRunner* trials, const TrialResult& winner,
                 const Objective& objective, bool* confirmed,
                 JsonWriter* json) {
    const size_t before = trials->results().size();
    Status s;
    for (int i = 1; s.ok() && i < options_.confirm_trials; ++i) {
      const TrialResult* result = nullptr;
      s = trials->Repeat(winner.change, &result);
      if (s.ok()) {
        s = trials->Repeat(Settings(), &result);
      }
    }
    const std::string winner_key = ChangeKey(winner.change);
    const std::string baseline_key = ChangeKey(Settings());
    std::vector<const TrialResult*> mine;
    std::vector<const TrialResult*> theirs;
    const std::vector<const TrialResult*>& results = trials->results();
    for (size_t i = before; i < results.size(); ++i) {
      const TrialResult* trial = results[i];
      const std::string key = ChangeKey(trial->change);
      if (key == winner_key) {
        mine.push_back(trial);
      } else if (key == baseline_key) {
        theirs.push_back(trial);
      }
    }
    *confirmed = s.ok() && objective.Beats(mine, theirs);
    json->Key("confirm").BeginObject();
    json->Key("status").String(s.ToString());
    const std::function<void(const char*,
                             const std::vector<const TrialResult*>&)>
        list = [&](const char* name,
                   const std::vector<const TrialResult*>& results) {
          json->Key(name).BeginArray();
          for (const TrialResult* trial : results) {
            json->Uint(trial->id);
          }
          json->EndArray();
        };
    list("winner_trials", mine);
    list("baseline_trials", theirs);
    double log_gain = 0.0;
    if (mine.empty() || theirs.empty()) {
      *confirmed = false;
    }
    for (const TrialResult* trial : mine) {
      log_gain += std::log(std::max(objective.Score(*trial), 1e-300)) /
                  static_cast<double>(mine.size());
    }
    for (const TrialResult* trial : theirs) {
      log_gain -= std::log(std::max(objective.Score(*trial), 1e-300)) /
                  static_cast<double>(theirs.size());
    }
    json->Key("improvement").Double(std::expm1(log_gain));
    json->Key("confirmed").Bool(*confirmed);
    json->EndObject();
    return s;
  }

  static void WriteTrials(const TrialRunner& trials, const Objective& objective,
                          JsonWriter* json) {
    json->Key("trials").BeginArray();
    for (const TrialResult* trial : trials.results()) {
      json->BeginObject()
          .Key("id")
          .Uint(trial->id)
          .Key("outcome")
          .String(OutcomeName(trial->outcome))
          .Key("repeat")
          .Bool(trial->repeat)
          .Key("knobs")
          .Uint(trial->change.size())
          .Key("throughput")
          .Double(trial->throughput())
          .Key("score")
          .Double(objective.Score(*trial))
          .Key("debt_added_bytes")
          .Double(static_cast<double>(trial->debt_end_bytes) -
                  static_cast<double>(trial->debt_start_bytes))
          .Key("stall_share")
          .Double(trial->stall_share())
          .EndObject();
    }
    json->EndArray();
  }

  void Emit(const char* name, const std::string& json) {
    if (options_.listener != nullptr) {
      options_.listener->OnEvent(name, json);
    }
  }

  const AutoTuneOptions options_;
  std::unique_ptr<KnobSelector> selector_;
  std::unique_ptr<Tuner> tuner_;
  const uint64_t seed_;
};

bool InUnit(double value) { return value >= 0.0 && value <= 1.0; }

}  // namespace

Status NewChainTuning(const AutoTuneOptions& options,
                      std::unique_ptr<Tuning>* tuning) {
  tuning->reset();
  if (options.trial_budget < 1) {
    return Status::InvalidArgument(
        "AutoTuneOptions::trial_budget must be at least 1");
  }
  if (!InUnit(options.selection_share) || !InUnit(options.prune_share)) {
    return Status::InvalidArgument(
        "AutoTuneOptions::selection_share and prune_share must be in [0, 1]");
  }
  if (options.top_knobs < 0) {
    return Status::InvalidArgument(
        "AutoTuneOptions::top_knobs must not be negative");
  }
  if (!(options.trial_time_cap >= 1.0)) {
    return Status::InvalidArgument(
        "AutoTuneOptions::trial_time_cap must be at least 1");
  }
  if (!(options.min_improvement >= 0.0) || !(options.stall_slack >= 0.0)) {
    return Status::InvalidArgument(
        "AutoTuneOptions::min_improvement and stall_slack must not be "
        "negative");
  }
  if (options.confirm_trials < 1) {
    return Status::InvalidArgument(
        "AutoTuneOptions::confirm_trials must be at least 1");
  }
  if (options.group_order != "random" && options.group_order != "signals" &&
      options.group_order != "costs") {
    return Status::InvalidArgument(
        "AutoTuneOptions::group_order must be random, signals or costs");
  }
  if ((options.selector == "callback" || options.screen == "callback") &&
      options.knob_ranker == nullptr) {
    return Status::InvalidArgument(
        "AutoTuneOptions::selector or screen callback needs a knob_ranker");
  }
  std::unique_ptr<KnobSelector> selector;
  Status s = NewKnobSelector(options.selector, &selector);
  if (s.ok() && !options.screen.empty()) {
    std::unique_ptr<KnobSelector> screen;
    s = NewKnobSelector(options.screen, &screen);
    if (s.ok()) {
      selector = NewScreenedSelector(std::move(screen), std::move(selector));
    }
  }
  std::unique_ptr<Tuner> tuner;
  if (s.ok()) {
    s = NewTuner(options.tuner, &tuner);
  }
  if (!s.ok()) {
    return s;
  }
  tuning->reset(
      new ChainTuning(options, std::move(selector), std::move(tuner)));
  return Status::OK();
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
