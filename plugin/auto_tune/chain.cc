#include "plugin/auto_tune/chain.h"

#include <algorithm>

#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/methods.h"
#include "plugin/auto_tune/prune.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr uint64_t kTunerSeedOffset = 0x9e3779b97f4a7c15ull;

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
    Machine machine = Machine::Detect();
    if (options_.memory_limit > 0) {
      machine.memory_bytes = options_.memory_limit;
    }
    const ValidationPolicy policy{options_.relax_doc};
    TrialSetup setup;
    setup.live = live;
    setup.fs = live->GetEnv()->GetFileSystem();
    setup.snapshot = window.snapshot;
    setup.recording = window.recording;
    setup.dir = window.snapshot + ".trials";
    setup.machine = machine;
    setup.policy = policy;
    setup.time_cap = options_.trial_time_cap;
    setup.budget = static_cast<uint64_t>(options_.trial_budget);
    setup.cancel = &cancel;
    setup.before_trial = options_.before_trial;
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

    JsonWriter json;
    json.BeginObject();
    json.Key("selector").String(selector_->Name());
    json.Key("tuner").String(tuner_->Name());
    json.Key("seed").Uint(seed_ + window.number);
    std::unique_ptr<TrialRunner> trials;
    Status s = NewSnapshotTrialRunner(setup, &trials);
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
    const Space space =
        BuildSpace(pruning.kept, trials->current(), machine, policy);
    json->Key("space");
    space.WriteJson(json);

    const Objective objective{options_.min_improvement, options_.stall_slack};
    MethodContext context;
    context.space = &space;
    context.trials = trials;
    context.objective = &objective;
    context.machine = machine;
    context.policy = policy;
    context.budget = static_cast<uint64_t>(
        options_.selection_share * static_cast<double>(trials->remaining()));
    context.seed = seed;
    std::vector<RankedKnob> ranked;
    s = selector_->Select(context, &ranked);
    if (!s.ok() && !s.IsIncomplete()) {
      return s;
    }
    const size_t top = options_.top_knobs > 0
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
    context.budget = trials->remaining();
    context.seed = seed ^ kTunerSeedOffset;
    s = tuner_->Tune(context);
    if (!s.ok() && !s.IsIncomplete()) {
      return s;
    }

    const TrialResult* winner = nullptr;
    json->Key("trials").BeginArray();
    for (const TrialResult* trial : trials->results()) {
      json->BeginObject()
          .Key("id")
          .Uint(trial->id)
          .Key("outcome")
          .String(OutcomeName(trial->outcome))
          .Key("knobs")
          .Uint(trial->change.size())
          .Key("throughput")
          .Double(trial->throughput())
          .Key("stall_share")
          .Double(trial->stall_share())
          .EndObject();
      if (trial != baseline && objective.Beats(*trial, *baseline) &&
          (winner == nullptr ||
           objective.Score(*trial) > objective.Score(*winner))) {
        winner = trial;
      }
    }
    json->EndArray();
    if (winner == nullptr) {
      json->Key("winner").Null();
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

Status ApplyToLive(DB* live, const Settings& current, const Settings& change,
                 JsonWriter* json) {
  ColumnFamilyHandle* family = live->DefaultColumnFamily();
  const Settings completed = CompleteChange(current, change);
  Change rendered;
  ApplyResult applied;
  Status s = RenderChange(current, completed, &rendered);
  if (s.ok()) {
    s = ApplyChange(live, family, completed, rendered, &applied);
  }
  json->Key("apply");
  applied.WriteJson(json);
  const bool held = s.ok() && applied.AllHeld();
  json->Key("applied").Bool(held);
  if (held) {
    return Status::OK();
  }
  Settings now;
  Settings back;
  for (const std::pair<const std::string, std::string>& entry : completed) {
    const Settings::const_iterator found = current.find(entry.first);
    if (found != current.end()) {
      back[found->first] = found->second;
    }
  }
  Change undo;
  ApplyResult reverted;
  Status r = ReadSettings(live, family, &now);
  if (r.ok()) {
    r = RenderChange(now, back, &undo);
  }
  if (r.ok()) {
    r = ApplyChange(live, family, back, undo, &reverted);
  }
  json->Key("revert");
  reverted.WriteJson(json);
  json->Key("revert_status").String(r.ToString());
  json->Key("not_restored").BeginArray();
  Settings restored;
  if (r.ok() && ReadSettings(live, family, &restored).ok()) {
    for (const std::pair<const std::string, std::string>& entry : back) {
      const Settings::const_iterator value = restored.find(entry.first);
      const KnobInfo* knob = FindKnob(entry.first);
      if (value == restored.end() || knob == nullptr ||
          !SameValue(*knob, entry.second, value->second)) {
        json->String(entry.first);
      }
    }
  }
  json->EndArray();
  r.PermitUncheckedError();
  return s.ok() ? Status::Aborted(
                      "the live database did not hold the change")
                : s;
}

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
  std::unique_ptr<KnobSelector> selector;
  Status s = NewKnobSelector(options.selector, &selector);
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
