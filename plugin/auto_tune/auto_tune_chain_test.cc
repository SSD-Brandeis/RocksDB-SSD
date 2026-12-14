#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include "file/file_util.h"
#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/auto_tune_db_impl.h"
#include "plugin/auto_tune/chain.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/methods.h"
#include "plugin/auto_tune/prune.h"
#include "plugin/auto_tune/recording.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/checkpoint.h"
#include "test_util/testharness.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr char kWriteBufferSize[] = "ColumnFamilyOptions.write_buffer_size";
constexpr char kBackgroundJobs[] = "DBOptions.max_background_jobs";
constexpr char kDelayedWriteRate[] = "DBOptions.delayed_write_rate";
constexpr char kL0Trigger[] =
    "ColumnFamilyOptions.level0_file_num_compaction_trigger";
constexpr char kCompression[] = "ColumnFamilyOptions.compression";
constexpr char kOffpeak[] = "DBOptions.daily_offpeak_time_utc";
constexpr char kPrefixExtractor[] = "ColumnFamilyOptions.prefix_extractor";
constexpr char kPrefixLength[] =
    "ColumnFamilyOptions.prefix_extractor.NewFixedPrefixTransform.prefix_len";
constexpr char kFilterPolicy[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.filter_policy";
constexpr char kBloomBits[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.filter_policy."
    "NewBloomFilterPolicy.bits_per_key";
constexpr char kBlockSize[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.block_size";
constexpr char kBlockCacheCapacity[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.block_cache."
    "HyperClockCacheOptions.capacity";
constexpr char kUniversalSizeRatio[] =
    "AdvancedColumnFamilyOptions.compaction_options_universal.size_ratio";
constexpr char kHugePageSize[] =
    "AdvancedColumnFamilyOptions.memtable_huge_page_size";

constexpr int kKeys = 2000;

Machine UnknownMachine() { return Machine{0, 0, -1, -1}; }

// Every live knob at its catalog default, with a 10-bit Bloom filter.
Settings Defaults() {
  Settings settings;
  for (const KnobInfo& knob : KnobTable()) {
    if (knob.has_default) {
      settings[knob.name] = knob.default_value;
    }
  }
  settings[kFilterPolicy] = "NewBloomFilterPolicy";
  settings[kBloomBits] = "10";
  return settings;
}

std::vector<const KnobInfo*> LiveKnobs() {
  std::vector<const KnobInfo*> knobs;
  for (size_t i = 0; i < NumLiveKnobs(); ++i) {
    knobs.push_back(&KnobTable()[i]);
  }
  return knobs;
}

std::vector<const KnobInfo*> Knobs(const std::vector<std::string>& names) {
  std::vector<const KnobInfo*> knobs;
  for (const std::string& name : names) {
    knobs.push_back(FindKnob(name));
    EXPECT_NE(knobs.back(), nullptr) << name;
  }
  return knobs;
}

bool HasPair(const std::vector<std::pair<std::string, std::string>>& pairs,
             const std::string& first) {
  return std::any_of(pairs.begin(), pairs.end(),
                     [&](const std::pair<std::string, std::string>& pair) {
                       return pair.first == first;
                     });
}

std::string Why(const Pruning& pruning, const std::string& knob) {
  for (const std::pair<std::string, std::string>& entry : pruning.dropped) {
    if (entry.first == knob) {
      return entry.second;
    }
  }
  return "";
}

// The knobs whose values differ, as "knob: a -> b" lines.
std::string Diff(const Settings& a, const Settings& b) {
  std::string out;
  for (const std::pair<const std::string, std::string>& entry : a) {
    const Settings::const_iterator other = b.find(entry.first);
    const std::string theirs = other == b.end() ? "(missing)" : other->second;
    if (theirs != entry.second) {
      out += entry.first + ": " + entry.second + " -> " + theirs + "\n";
    }
  }
  for (const std::pair<const std::string, std::string>& entry : b) {
    if (a.count(entry.first) == 0) {
      out += entry.first + ": (missing) -> " + entry.second + "\n";
    }
  }
  return out;
}

bool Kept(const Pruning& pruning, const std::string& knob) {
  return std::any_of(pruning.kept.begin(), pruning.kept.end(),
                     [&](const KnobInfo* kept) { return kept->name == knob; });
}

std::string Key(int i) {
  char key[16];
  snprintf(key, sizeof(key), "key%06d", i);
  return key;
}

std::string Value(int i) { return std::string(100, static_cast<char>('a' + i % 26)); }

TrialResult Measured(double throughput, double stall_share) {
  TrialResult trial;
  trial.outcome = TrialResult::Outcome::kMeasured;
  trial.replay.operations = 1000000;
  trial.replay.nanos = static_cast<uint64_t>(1e15 / throughput);
  trial.stall_micros = static_cast<uint64_t>(
      stall_share * static_cast<double>(trial.replay.nanos) / 1000.0);
  return trial;
}

// Trials on a synthetic response surface: the throughput of a config is a
// function of its knobs.
class SurfaceRunner : public TrialRunner {
 public:
  SurfaceRunner(Settings current, uint64_t budget,
                std::function<double(const Settings&)> surface)
      : current_(std::move(current)),
        budget_(budget),
        surface_(std::move(surface)) {}

  const Settings& current() const override { return current_; }
  uint64_t remaining() const override { return budget_ - results_.size(); }

  std::vector<const TrialResult*> results() const override {
    std::vector<const TrialResult*> out;
    for (const std::unique_ptr<TrialResult>& result : results_) {
      out.push_back(result.get());
    }
    return out;
  }

  Status Run(const Settings& change, const TrialResult** result) override {
    *result = nullptr;
    const std::string key = ChangeKey(change);
    if (index_.count(key) > 0) {
      *result = results_[index_[key]].get();
      return Status::OK();
    }
    if (results_.empty() != change.empty()) {
      return Status::InvalidArgument("the baseline comes first");
    }
    if (remaining() == 0) {
      return Status::Incomplete("the trial budget is spent");
    }
    std::unique_ptr<TrialResult> trial(new TrialResult(
        Measured(surface_(Merge(current_, change)), 0.0)));
    trial->id = results_.size();
    trial->change = change;
    index_[key] = results_.size();
    results_.push_back(std::move(trial));
    *result = results_.back().get();
    return Status::OK();
  }

 private:
  const Settings current_;
  const uint64_t budget_;
  const std::function<double(const Settings&)> surface_;
  std::vector<std::unique_ptr<TrialResult>> results_;
  std::map<std::string, size_t> index_;
};

class EventLog : public AutoTuneListener {
 public:
  void OnEvent(const std::string& name, const std::string& json) override {
    std::lock_guard<std::mutex> lock(mutex_);
    events_.emplace_back(name, json);
  }
  size_t Count(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<size_t>(
        std::count_if(events_.begin(), events_.end(),
                      [&](const std::pair<std::string, std::string>& event) {
                        return event.first == name;
                      }));
  }
  std::string Last(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (size_t i = events_.size(); i > 0; --i) {
      if (events_[i - 1].first == name) {
        return events_[i - 1].second;
      }
    }
    return "";
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::pair<std::string, std::string>> events_;
};

class ManualClock : public SystemClockWrapper {
 public:
  ManualClock() : SystemClockWrapper(SystemClock::Default()) {}
  static const char* kClassName() { return "ManualClock"; }
  const char* Name() const override { return kClassName(); }
  uint64_t NowMicros() override { return now_.load(); }
  uint64_t NowNanos() override { return now_.load() * 1000; }
  void Advance(std::chrono::microseconds by) {
    now_.fetch_add(static_cast<uint64_t>(by.count()));
  }

 private:
  std::atomic<uint64_t> now_{1000000};
};

Options BloomOptions() {
  Options options;
  options.create_if_missing = true;
  BlockBasedTableOptions table;
  table.filter_policy.reset(NewBloomFilterPolicy(10));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  return options;
}

}  // namespace

TEST(SpaceTest, DimensionsMapTheUnitIntervalToValues) {
  Dimension range;
  range.knob = FindKnob(kWriteBufferSize);
  range.low = 4194304;
  range.high = 1073741824;
  range.log = true;
  EXPECT_EQ(range.Value(0.0), "4194304");
  EXPECT_EQ(range.Value(0.5), "67108864");
  range.specials = {"0"};
  EXPECT_EQ(range.Value(0.1), "0");
  EXPECT_EQ(range.Value(Dimension::kSpecialShare), "4194304");
  EXPECT_EQ(range.Value(0.6), "67108864");

  Dimension levels;
  levels.knob = FindKnob(kCompression);
  levels.levels = {"a", "b", "c"};
  EXPECT_EQ(levels.Value(0.0), "a");
  EXPECT_EQ(levels.Value(0.34), "b");
  EXPECT_EQ(levels.Value(0.999), "c");

  Dimension power;
  power.knob = FindKnob(kBlockSize);
  power.low = 256;
  power.high = 65536;
  power.log = true;
  power.power_of_two = true;
  EXPECT_EQ(power.Value(0.5), "4096");
  EXPECT_EQ(power.Value(0.52), "4096");

  Dimension linear;
  linear.knob = FindKnob(kBackgroundJobs);
  linear.low = 1;
  linear.high = 32;
  EXPECT_EQ(linear.Value(0.0), "1");
  EXPECT_EQ(linear.Value(0.5), "16");
  EXPECT_EQ(linear.Value(15.5 / 31.0 + 1.0 / 31.0), "18");
  EXPECT_EQ(linear.Value(0.9999999), "32");

  Dimension ratio;
  ratio.knob = FindKnob(
      "ColumnFamilyOptions.table_factory.BlockBasedTableOptions."
      "data_block_hash_table_util_ratio");
  ASSERT_NE(ratio.knob, nullptr);
  ratio.low = 0.25;
  ratio.high = 1.0;
  EXPECT_EQ(ratio.Value(0.5), "0.625");
}

TEST(SpaceTest, LeavesOutWhatCannotBeDrawnOrRun) {
  const Space space = BuildSpace(LiveKnobs(), Defaults(), UnknownMachine(),
                                 ValidationPolicy{false});
  EXPECT_TRUE(HasPair(space.excluded, std::string(kDelayedWriteRate) + "=0"));
  EXPECT_TRUE(HasPair(space.excluded, std::string(kL0Trigger) + "=-1"));
  EXPECT_TRUE(
      HasPair(space.excluded, std::string(kCompression) + "=kXpressCompression"));
  EXPECT_TRUE(HasPair(space.fixed, kOffpeak));
  EXPECT_TRUE(HasPair(space.fixed, "AdvancedColumnFamilyOptions.compression_per_level"));
  EXPECT_EQ(space.dimensions.size() + space.fixed.size(), NumLiveKnobs());

  size_t factory = space.dimensions.size();
  size_t parameter = space.dimensions.size();
  for (size_t i = 0; i < space.dimensions.size(); ++i) {
    EXPECT_TRUE(space.dimensions[i].knob->live());
    if (space.dimensions[i].knob->name == kPrefixExtractor) {
      factory = i;
      const std::vector<std::string>& levels = space.dimensions[i].levels;
      EXPECT_NE(std::find(levels.begin(), levels.end(),
                          "NewFixedPrefixTransform"),
                levels.end());
    } else if (space.dimensions[i].knob->name == kPrefixLength) {
      parameter = i;
    }
  }
  ASSERT_LT(factory, space.dimensions.size());
  ASSERT_LT(parameter, space.dimensions.size());
  EXPECT_LT(factory, parameter);
}

TEST(SpaceTest, DrawsParametersOnlyWithTheirFactory) {
  const Settings current = Defaults();
  const Space space =
      BuildSpace(Knobs({kPrefixExtractor, kPrefixLength, kWriteBufferSize}),
                 current, UnknownMachine(), ValidationPolicy{false});
  ASSERT_EQ(space.dimensions.size(), 3u);
  ASSERT_EQ(space.dimensions[0].knob->name, kPrefixExtractor);
  ASSERT_EQ(space.dimensions[1].knob->name, kWriteBufferSize);
  ASSERT_EQ(space.dimensions[2].knob->name, kPrefixLength);
  const std::vector<std::string>& levels = space.dimensions[0].levels;
  const size_t fixed = static_cast<size_t>(
      std::find(levels.begin(), levels.end(), "NewFixedPrefixTransform") -
      levels.begin());
  ASSERT_LT(fixed, levels.size());
  const double pick_fixed =
      (static_cast<double>(fixed) + 0.5) / static_cast<double>(levels.size());

  Settings change = ChangeAt(space, current, {pick_fixed, 0.5, 0.0});
  EXPECT_EQ(change.count(kWriteBufferSize), 0u);
  EXPECT_EQ(change[kPrefixExtractor], "NewFixedPrefixTransform");
  EXPECT_EQ(change.count(kPrefixLength), 1u);

  const size_t none = static_cast<size_t>(
      std::find(levels.begin(), levels.end(), "nullptr") - levels.begin());
  ASSERT_LT(none, levels.size());
  change = ChangeAt(
      space, current,
      {(static_cast<double>(none) + 0.5) / static_cast<double>(levels.size()),
       0.0, 0.0});
  EXPECT_EQ(change, (Settings{{kWriteBufferSize, "4194304"}}));
}

TEST(SpaceTest, DrawnChangesPassValidation) {
  const Settings current = Defaults();
  const Machine machine = UnknownMachine();
  const ValidationPolicy policy{false};
  const Space space = BuildSpace(LiveKnobs(), current, machine, policy);
  const uint64_t seed = static_cast<uint64_t>(
      std::chrono::steady_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random64 random(seed);
  for (int i = 0; i < 20; ++i) {
    Settings change;
    ASSERT_OK(DrawChange(space, current, machine, policy, 100, &random,
                         &change));
    EXPECT_FALSE(change.empty());
    const std::vector<Issue> issues = Validate(current, change, machine, policy);
    EXPECT_TRUE(Runnable(issues));
    Change rendered;
    EXPECT_OK(RenderChange(current, change, &rendered));
  }
}

TEST(PruneTest, ReadsAndWritesOpenTheirBranches) {
  const Settings current = Defaults();
  WindowShape reads;
  reads.counts[Profile::kGet] = 1000;
  reads.read_nanos = 1000000000;
  Pruning pruning = Prune(current, reads, UnknownMachine(), 0.05);
  EXPECT_TRUE(pruning.branches["point-lookups"]);
  EXPECT_FALSE(pruning.branches["scans"]);
  EXPECT_FALSE(pruning.branches["writes"]);
  EXPECT_FALSE(pruning.branches["compaction"]);
  EXPECT_TRUE(Kept(pruning, kBloomBits));
  EXPECT_NE(Why(pruning, kWriteBufferSize).find("writes"), std::string::npos);
  EXPECT_NE(Why(pruning, kBackgroundJobs).find("compaction debt"),
            std::string::npos);

  reads.pending_compaction_bytes = 1 << 20;
  pruning = Prune(current, reads, UnknownMachine(), 0.05);
  EXPECT_TRUE(pruning.branches["compaction"]);
  EXPECT_TRUE(Kept(pruning, kBackgroundJobs));

  WindowShape writes;
  writes.counts[Profile::kPut] = 1000;
  writes.write_nanos = 1000000000;
  pruning = Prune(current, writes, UnknownMachine(), 0.05);
  EXPECT_TRUE(pruning.branches["writes"]);
  EXPECT_TRUE(pruning.branches["compaction"]);
  EXPECT_FALSE(pruning.branches["point-lookups"]);
  EXPECT_TRUE(Kept(pruning, kWriteBufferSize));
  EXPECT_FALSE(Kept(pruning, kBloomBits));

  WindowShape few;
  few.counts[Profile::kGet] = 1000;
  few.counts[Profile::kPut] = 40;
  few.read_nanos = 1000000000;
  few.write_nanos = 1000000000;
  pruning = Prune(current, few, UnknownMachine(), 0.05);
  EXPECT_FALSE(pruning.branches["writes"]);
  EXPECT_TRUE(pruning.branches["point-lookups"]);
}

TEST(PruneTest, PolicyAndConditionsDropKnobs) {
  Settings current = Defaults();
  WindowShape mixed;
  mixed.counts[Profile::kGet] = 1000;
  mixed.counts[Profile::kScan] = 1000;
  mixed.counts[Profile::kPut] = 1000;
  mixed.read_nanos = 1000000000;
  mixed.scan_nanos = 1000000000;
  mixed.write_nanos = 1000000000;
  Pruning pruning = Prune(current, mixed, UnknownMachine(), 0.05);
  EXPECT_FALSE(Kept(pruning, kFilterPolicy));
  EXPECT_TRUE(Kept(pruning, kPrefixExtractor));
  EXPECT_TRUE(Kept(pruning, kPrefixLength));
  EXPECT_NE(Why(pruning, kUniversalSizeRatio).find("kCompactionStyleUniversal"),
            std::string::npos);
  EXPECT_NE(Why(pruning, kHugePageSize).find("huge pages"), std::string::npos);
  EXPECT_FALSE(Kept(pruning, kOffpeak));

  Machine huge = UnknownMachine();
  huge.huge_pages = 16;
  EXPECT_TRUE(Kept(Prune(current, mixed, huge, 0.05), kHugePageSize));

  mixed.prefix_iterators = 1;
  pruning = Prune(current, mixed, UnknownMachine(), 0.05);
  EXPECT_FALSE(Kept(pruning, kPrefixExtractor));
  EXPECT_FALSE(Kept(pruning, kPrefixLength));

  current["AdvancedColumnFamilyOptions.compaction_style"] =
      "kCompactionStyleUniversal";
  EXPECT_TRUE(
      Kept(Prune(current, mixed, UnknownMachine(), 0.05), kUniversalSizeRatio));
}

TEST(ObjectiveTest, AWinnerIsFasterAndStallsNoMore) {
  const Objective objective{0.05, 0.01};
  const TrialResult baseline = Measured(1e6, 0.0);
  EXPECT_TRUE(objective.Beats(Measured(1.06e6, 0.0), baseline));
  EXPECT_FALSE(objective.Beats(Measured(1.04e6, 0.0), baseline));
  EXPECT_TRUE(objective.Beats(Measured(1.06e6, 0.009), baseline));
  EXPECT_FALSE(objective.Beats(Measured(1.06e6, 0.02), baseline));
  TrialResult capped = Measured(2e6, 0.0);
  capped.outcome = TrialResult::Outcome::kCapped;
  EXPECT_FALSE(objective.Beats(capped, baseline));
  EXPECT_EQ(objective.Score(capped), 2e6);
}

TEST(MethodsTest, BuiltInMethodsByName) {
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("all", &selector));
  EXPECT_STREQ(selector->Name(), "all");
  EXPECT_TRUE(NewKnobSelector("lasso2", &selector).IsInvalidArgument());
  std::unique_ptr<Tuner> tuner;
  ASSERT_OK(NewTuner("random", &tuner));
  EXPECT_STREQ(tuner->Name(), "random");
  EXPECT_TRUE(NewTuner("annealing", &tuner).IsInvalidArgument());

  std::unique_ptr<Tuning> chain;
  AutoTuneOptions options;
  ASSERT_OK(NewChainTuning(options, &chain));
  const std::vector<std::function<void(AutoTuneOptions*)>> invalid = {
      [](AutoTuneOptions* o) { o->trial_budget = 0; },
      [](AutoTuneOptions* o) { o->selection_share = 1.5; },
      [](AutoTuneOptions* o) { o->prune_share = -0.1; },
      [](AutoTuneOptions* o) { o->top_knobs = -1; },
      [](AutoTuneOptions* o) { o->trial_time_cap = 0.9; },
      [](AutoTuneOptions* o) { o->min_improvement = -0.01; },
      [](AutoTuneOptions* o) { o->selector = "none"; },
      [](AutoTuneOptions* o) { o->tuner = "none"; },
  };
  for (size_t i = 0; i < invalid.size(); ++i) {
    SCOPED_TRACE("case " + std::to_string(i));
    AutoTuneOptions bad;
    invalid[i](&bad);
    EXPECT_TRUE(NewChainTuning(bad, &chain).IsInvalidArgument());
    EXPECT_EQ(chain, nullptr);
  }
}

TEST(MethodsTest, AllSelectorRanksEveryCandidate) {
  const Space space = BuildSpace(Knobs({kWriteBufferSize, kBackgroundJobs}),
                                 Defaults(), UnknownMachine(),
                                 ValidationPolicy{false});
  SurfaceRunner trials(Defaults(), 5,
                       [](const Settings&) { return 1e6; });
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("all", &selector));
  MethodContext context;
  context.space = &space;
  context.trials = &trials;
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(context, &ranked));
  ASSERT_EQ(ranked.size(), 2u);
  EXPECT_EQ(ranked[0].knob, kWriteBufferSize);
  EXPECT_EQ(ranked[1].knob, kBackgroundJobs);
  EXPECT_TRUE(trials.results().empty());
}

TEST(MethodsTest, RandomTunerSpendsItsBudgetOnDistinctValidChanges) {
  const Settings current = Defaults();
  const Space space = BuildSpace(
      Knobs({kWriteBufferSize, kBackgroundJobs, kL0Trigger, kBloomBits}),
      current, UnknownMachine(), ValidationPolicy{false});
  // Best at write_buffer_size 256 MiB, better with more background jobs.
  SurfaceRunner trials(current, 31, [](const Settings& s) {
    const double buffer = std::stod(s.at(kWriteBufferSize));
    const double jobs = std::stod(s.at(kBackgroundJobs));
    const double distance = std::abs(std::log2(buffer / 268435456.0));
    return 1e6 * (1.0 + 1.0 / (1.0 + distance)) * (1.0 + jobs / 64.0);
  });
  const TrialResult* baseline = nullptr;
  ASSERT_OK(trials.Run(Settings(), &baseline));
  const Objective objective;
  MethodContext context;
  context.space = &space;
  context.trials = &trials;
  context.objective = &objective;
  context.machine = UnknownMachine();
  context.policy = ValidationPolicy{false};
  context.budget = 30;
  context.seed = 42;
  std::unique_ptr<Tuner> tuner;
  ASSERT_OK(NewTuner("random", &tuner));
  ASSERT_OK(tuner->Tune(context));
  const std::vector<const TrialResult*> results = trials.results();
  ASSERT_EQ(results.size(), 31u);
  std::set<std::string> seen;
  double best = 0;
  for (const TrialResult* trial : results) {
    EXPECT_TRUE(seen.insert(ChangeKey(trial->change)).second);
    EXPECT_TRUE(Runnable(Validate(current, trial->change, context.machine,
                                  context.policy)));
    best = std::max(best, trial->throughput());
  }
  EXPECT_GT(best, baseline->throughput() * 1.3);
}

class TrialTest : public testing::Test {
 protected:
  TrialTest()
      : dir_(test::PerThreadDBPath("auto_tune_trial_test")),
        fs_(Env::Default()->GetFileSystem()),
        options_(BloomOptions()) {
    DestroyDir(Env::Default(), dir_).PermitUncheckedError();
    EXPECT_OK(Env::Default()->CreateDirIfMissing(dir_));
    EXPECT_OK(DB::Open(options_, dir_ + "/live", &live_));
    for (int i = 0; i < kKeys; ++i) {
      EXPECT_OK(live_->Put(WriteOptions(), Key(i), Value(i)));
    }
    EXPECT_OK(live_->Flush(FlushOptions()));
    for (int i = kKeys; i < kKeys + 100; ++i) {
      EXPECT_OK(live_->Put(WriteOptions(), Key(i), Value(i)));
    }
    Checkpoint* raw = nullptr;
    EXPECT_OK(Checkpoint::Create(live_.get(), &raw));
    std::unique_ptr<Checkpoint> checkpoint(raw);
    EXPECT_OK(checkpoint->CreateCheckpoint(
        Snapshot(), std::numeric_limits<uint64_t>::max(), nullptr));
    Record(Recording(), false);
  }

  ~TrialTest() override {
    if (live_ != nullptr) {
      EXPECT_OK(live_->Close());
      live_.reset();
    }
    DestroyDir(Env::Default(), dir_).PermitUncheckedError();
  }

  std::string Snapshot() const { return dir_ + "/snapshot"; }
  std::string Recording() const { return dir_ + "/window.rec"; }
  std::string Trials() const { return dir_ + "/trials"; }

  // Writes new keys, reads old, new and missing ones, and scans. With `lie`,
  // a read of a missing key is recorded as found.
  void Record(const std::string& path, bool lie) {
    std::unique_ptr<RecordingWriter> writer;
    ASSERT_OK(RecordingWriter::Create(fs_, path, true, 0, &writer));
    uint64_t micros = 0;
    for (int i = 0; i < 500; ++i) {
      const int key = kKeys + 100 + i;
      writer->Put(++micros, 0, Key(key), Value(key));
      writer->Get(++micros, 0, Key(i * 4), true, 100);
      writer->Get(++micros, 0, Key(key), true, 100);
      writer->Get(++micros, 0, "missing" + std::to_string(i), lie && i == 7,
                  0);
    }
    for (uint64_t id = 1; id <= 20; ++id) {
      writer->IteratorNew(++micros, id, 0, IteratorFlags::kTotalOrderSeek, "",
                          "");
      writer->Seek(++micros, id, Key(static_cast<int>(id) * 50));
      for (int step = 0; step < 30; ++step) {
        writer->Next(++micros, id);
      }
      writer->IteratorDelete(++micros, id);
    }
    ASSERT_OK(writer->Finish());
  }

  TrialSetup MakeSetup(uint64_t budget) {
    TrialSetup setup;
    setup.live = live_.get();
    setup.fs = fs_;
    setup.snapshot = Snapshot();
    setup.recording = Recording();
    setup.dir = Trials();
    setup.machine = UnknownMachine();
    setup.policy = ValidationPolicy{false};
    setup.budget = budget;
    setup.cancel = &cancel_;
    return setup;
  }

  Settings Live() {
    Settings settings;
    EXPECT_OK(ReadSettings(live_.get(), live_->DefaultColumnFamily(),
                           &settings));
    return settings;
  }

  std::string dir_;
  std::shared_ptr<FileSystem> fs_;
  Options options_;
  std::unique_ptr<DB> live_;
  std::atomic<bool> cancel_{false};
};

TEST_F(TrialTest, BaselineReplaysTheWindowOnAnExactCopy) {
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(3), &trials));
  EXPECT_EQ(trials->current(), Live());
  const TrialResult* baseline = nullptr;
  ASSERT_OK(trials->Run(Settings(), &baseline));
  ASSERT_NE(baseline, nullptr);
  EXPECT_EQ(baseline->outcome, TrialResult::Outcome::kMeasured)
      << baseline->error;
  EXPECT_EQ(baseline->replay.mismatches, 0u);
  EXPECT_EQ(baseline->replay.requests, 500u * 4 + 20u * 33);
  EXPECT_GT(baseline->replay.read_nanos, 0u);
  EXPECT_GT(baseline->replay.scan_nanos, 0u);
  EXPECT_GT(baseline->replay.write_nanos, 0u);
  EXPECT_GT(baseline->throughput(), 0.0);
  EXPECT_EQ(trials->remaining(), 2u);

  const TrialResult* again = nullptr;
  ASSERT_OK(trials->Run(Settings(), &again));
  EXPECT_EQ(again, baseline);
  EXPECT_EQ(trials->remaining(), 2u);
  EXPECT_EQ(trials->results().size(), 1u);
}

TEST_F(TrialTest, TheBaselineComesFirst) {
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(3), &trials));
  const TrialResult* result = nullptr;
  EXPECT_TRUE(trials->Run(Settings{{kWriteBufferSize, "8388608"}}, &result)
                  .IsInvalidArgument());
  EXPECT_EQ(result, nullptr);
}

TEST_F(TrialTest, AChangeActsOnTheBranchAlone) {
  const Settings before = Live();
  std::vector<std::string> snapshot_files;
  ASSERT_OK(Env::Default()->GetChildren(Snapshot(), &snapshot_files));
  {
    std::unique_ptr<TrialRunner> trials;
    ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(3), &trials));
    const TrialResult* result = nullptr;
    ASSERT_OK(trials->Run(Settings(), &result));
    const Settings change{{kWriteBufferSize, "8388608"},
                          {kBlockCacheCapacity, "16777216"},
                          {kBackgroundJobs, "4"}};
    ASSERT_OK(trials->Run(change, &result));
    EXPECT_EQ(result->outcome, TrialResult::Outcome::kMeasured)
        << result->error;
    EXPECT_TRUE(result->apply.AllHeld());
    std::set<std::string> calls;
    for (const ApplyResult::Call& call : result->apply.calls) {
      EXPECT_OK(call.status);
      calls.insert(call.name);
    }
    EXPECT_EQ(calls.count("SetOptions"), 1u);
    EXPECT_EQ(calls.count("SetDBOptions"), 1u);
    EXPECT_EQ(result->replay.mismatches, 0u);
    EXPECT_EQ(Diff(before, Live()), "");
  }
  EXPECT_TRUE(Env::Default()->FileExists(Trials()).IsNotFound());
  std::vector<std::string> after;
  ASSERT_OK(Env::Default()->GetChildren(Snapshot(), &after));
  std::sort(snapshot_files.begin(), snapshot_files.end());
  std::sort(after.begin(), after.end());
  EXPECT_EQ(after, snapshot_files);
}

TEST_F(TrialTest, RefusedChangesCostNoBudget) {
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(2), &trials));
  const TrialResult* result = nullptr;
  ASSERT_OK(trials->Run(Settings(), &result));
  ASSERT_OK(trials->Run(Settings{{kDelayedWriteRate, "0"}}, &result));
  EXPECT_EQ(result->outcome, TrialResult::Outcome::kInvalid);
  EXPECT_TRUE(std::any_of(result->issues.begin(), result->issues.end(),
                          [](const Issue& issue) {
                            return issue.code ==
                                   "special-resolved-only-at-open";
                          }));
  EXPECT_EQ(trials->remaining(), 1u);

  const Settings valid{{kWriteBufferSize, "8388608"}};
  ASSERT_OK(trials->Run(valid, &result));
  EXPECT_EQ(result->outcome, TrialResult::Outcome::kMeasured);
  EXPECT_EQ(trials->remaining(), 0u);
  EXPECT_TRUE(trials->Run(Settings{{kBackgroundJobs, "4"}}, &result)
                  .IsIncomplete());
  EXPECT_EQ(result, nullptr);
  ASSERT_OK(trials->Run(valid, &result));
  EXPECT_EQ(result->id, 2u);
  EXPECT_EQ(trials->results().size(), 3u);
}

TEST_F(TrialTest, ReadsThatDisagreeWithTheWindowAreCaught) {
  Record(Recording(), true);
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(2), &trials));
  const TrialResult* result = nullptr;
  ASSERT_OK(trials->Run(Settings(), &result));
  EXPECT_EQ(result->outcome, TrialResult::Outcome::kWrongResults);
  EXPECT_EQ(result->replay.mismatches, 1u);
  EXPECT_EQ(result->throughput(), 0.0);
}

TEST_F(TrialTest, CancelledTrialsStop) {
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(3), &trials));
  cancel_.store(true);
  const TrialResult* result = nullptr;
  EXPECT_TRUE(trials->Run(Settings(), &result).IsAborted());
  EXPECT_TRUE(trials->results().empty());
}

TEST_F(TrialTest, CallbacksRunForEveryTrial) {
  int before = 0;
  std::vector<std::string> outcomes;
  TrialSetup setup = MakeSetup(3);
  setup.before_trial = [&] { ++before; };
  setup.on_trial = [&](const TrialResult& trial) {
    outcomes.push_back(OutcomeName(trial.outcome));
  };
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(setup, &trials));
  const TrialResult* result = nullptr;
  ASSERT_OK(trials->Run(Settings(), &result));
  ASSERT_OK(trials->Run(Settings{{kDelayedWriteRate, "0"}}, &result));
  ASSERT_OK(trials->Run(Settings{{kBackgroundJobs, "4"}}, &result));
  ASSERT_OK(trials->Run(Settings{{kBackgroundJobs, "4"}}, &result));
  EXPECT_EQ(before, 2);
  EXPECT_EQ(outcomes,
            (std::vector<std::string>{"measured", "invalid", "measured"}));
  JsonWriter json;
  result->WriteJson(&json);
  EXPECT_NE(json.str().find("\"outcome\":\"measured\""), std::string::npos);
  EXPECT_NE(json.str().find("\"DBOptions.max_background_jobs\":\"4\""),
            std::string::npos);
}

TEST_F(TrialTest, BranchesLinkTablesAndGetObjectsOfTheirOwn) {
  ASSERT_OK(BranchSnapshot(fs_.get(), Snapshot(), Trials()));
  std::vector<std::string> files;
  ASSERT_OK(Env::Default()->GetChildren(Snapshot(), &files));
  int tables = 0;
  for (const std::string& name : files) {
    if (name == "." || name == "..") {
      continue;
    }
    bool same = false;
    const IOStatus io =
        fs_->AreFilesSame(Snapshot() + "/" + name, Trials() + "/" + name,
                          IOOptions(), &same, nullptr);
    if (io.IsNotSupported()) {
      ROCKSDB_GTEST_BYPASS("the file system cannot compare files");
      return;
    }
    ASSERT_OK(io);
    const bool table = name.size() > 4 && name.substr(name.size() - 4) == ".sst";
    EXPECT_EQ(same, table) << name;
    tables += table ? 1 : 0;
  }
  EXPECT_GT(tables, 0);

  Options a;
  Options b;
  ASSERT_OK(TrialOptions(live_.get(), &a));
  ASSERT_OK(TrialOptions(live_.get(), &b));
  const Options live = live_->GetOptions();
  const std::shared_ptr<Cache> live_cache =
      live.table_factory->GetOptions<BlockBasedTableOptions>()->block_cache;
  const std::shared_ptr<Cache> cache_a =
      a.table_factory->GetOptions<BlockBasedTableOptions>()->block_cache;
  const std::shared_ptr<Cache> cache_b =
      b.table_factory->GetOptions<BlockBasedTableOptions>()->block_cache;
  ASSERT_NE(cache_a, nullptr);
  EXPECT_NE(cache_a, live_cache);
  EXPECT_NE(cache_a, cache_b);
  EXPECT_EQ(cache_a->GetCapacity(), live_cache->GetCapacity());
  EXPECT_STREQ(cache_a->Name(), live_cache->Name());
  EXPECT_NE(a.statistics, nullptr);
  EXPECT_NE(a.statistics, b.statistics);
  EXPECT_TRUE(a.listeners.empty());
  EXPECT_FALSE(a.create_if_missing);
  EXPECT_EQ(a.table_factory->GetOptions<BlockBasedTableOptions>()
                ->filter_policy,
            live.table_factory->GetOptions<BlockBasedTableOptions>()
                ->filter_policy);
}

TEST_F(TrialTest, TheWinnerIsAppliedOrPutBack) {
  const Settings current = Live();
  JsonWriter applied;
  applied.BeginObject();
  ASSERT_OK(ApplyToLive(live_.get(), current,
                        Settings{{kWriteBufferSize, "8388608"}}, &applied));
  applied.EndObject();
  EXPECT_EQ(Live().at(kWriteBufferSize), "8388608");
  EXPECT_NE(applied.str().find("\"applied\":true"), std::string::npos);

  const Settings now = Live();
  JsonWriter refused;
  refused.BeginObject();
  const Status s = ApplyToLive(
      live_.get(), now,
      Settings{{kBackgroundJobs, "5"}, {kBlockSize, "many"}}, &refused);
  refused.EndObject();
  EXPECT_FALSE(s.ok());
  EXPECT_NE(refused.str().find("\"applied\":false"), std::string::npos);
  EXPECT_NE(refused.str().find("\"revert_status\":\"OK\""), std::string::npos);
  // SetDBOptions turns bytes_per_sync 0 into 1 MiB, so the revert cannot put
  // it back.
  EXPECT_EQ(Diff(now, Live()), "DBOptions.bytes_per_sync: 0 -> 1048576\n");
  EXPECT_NE(
      refused.str().find("\"not_restored\":[\"DBOptions.bytes_per_sync\"]"),
      std::string::npos)
      << refused.str();
}

class ChainTest : public testing::Test {
 protected:
  ChainTest()
      : dbname_(test::PerThreadDBPath("auto_tune_chain_test")),
        options_(BloomOptions()),
        clock_(std::make_shared<ManualClock>()),
        events_(std::make_shared<EventLog>()) {
    EXPECT_OK(DestroyDB(dbname_, options_));
    DestroyDir(Env::Default(), dbname_).PermitUncheckedError();
    tuning_.window = std::chrono::seconds(60);
    tuning_.clock = clock_;
    tuning_.listener = events_;
    tuning_.max_tunings_per_phase = 1;
    tuning_.trial_budget = 4;
    tuning_.seed = 7;
    tuning_.before_trial = [this] { before_trial_.fetch_add(1); };
  }

  ~ChainTest() override {
    if (db_ != nullptr) {
      EXPECT_OK(db_->Close());
      db_.reset();
    }
    DestroyDir(Env::Default(), dbname_).PermitUncheckedError();
  }

  std::string dbname_;
  Options options_;
  AutoTuneOptions tuning_;
  std::shared_ptr<ManualClock> clock_;
  std::shared_ptr<EventLog> events_;
  std::atomic<int> before_trial_{0};
  std::unique_ptr<DB> db_;
};

TEST_F(ChainTest, TunesAWindowFromShiftToReport) {
  ASSERT_OK(AutoTuneDB::Open(options_, tuning_, dbname_, &db_));
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), Key(i), Value(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  AutoTuneDB* tuned = static_cast<AutoTuneDB*>(db_.get());
  ASSERT_OK(tuned->NotifyShift());
  for (int i = 0; i < 1000; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), Key(kKeys + i), Value(i)));
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), Key(i), &value));
    EXPECT_TRUE(db_->Get(ReadOptions(), "missing" + std::to_string(i), &value)
                    .IsNotFound());
  }
  clock_->Advance(std::chrono::seconds(60));
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), Key(1), &value));
  ASSERT_OK(db_->Get(ReadOptions(), Key(2), &value));

  const AutoTuneStatus status = tuned->GetAutoTuneStatus();
  EXPECT_EQ(status.tunings, 1u);
  EXPECT_EQ(status.last_error, "");
  const std::string report = events_->Last("tuning_finished");
  ASSERT_NE(report, "") << events_->Last("tuning_failed");
  EXPECT_NE(report.find("\"baseline\""), std::string::npos);
  EXPECT_NE(report.find("\"pruning\""), std::string::npos);
  EXPECT_NE(report.find("\"status\":\"OK\""), std::string::npos);
  const size_t trials = events_->Count("trial");
  EXPECT_GE(trials, 1u);
  EXPECT_GE(static_cast<size_t>(before_trial_.load()), 1u);
  EXPECT_LE(before_trial_.load(), tuning_.trial_budget);
  EXPECT_NE(status.last_tuning.find("\"baseline\""), std::string::npos);
  ASSERT_OK(db_->Get(ReadOptions(), Key(kKeys + 999), &value));
  EXPECT_TRUE(
      Env::Default()->FileExists(dbname_ + "/auto_tune/snapshot-1.trials")
          .IsNotFound());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
