#include <algorithm>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cmath>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "file/file_util.h"
#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/auto_tune_db_impl.h"
#include "plugin/auto_tune/auto_tune_test_util.h"
#include "plugin/auto_tune/chain.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/prune.h"
#include "plugin/auto_tune/recording.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "plugin/auto_tune/validate.h"
#include "port/lang.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/checkpoint.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

using test_util::BloomOptions;
using test_util::Defaults;
using test_util::EventLog;
using test_util::kBackgroundJobs;
using test_util::kBlockCacheCapacity;
using test_util::kBlockSize;
using test_util::kBloomBits;
using test_util::kCompression;
using test_util::kDelayedWriteRate;
using test_util::kFilterPolicy;
using test_util::kHugePageSize;
using test_util::kL0Trigger;
using test_util::kMaxBytesForLevelBase;
using test_util::kOffpeak;
using test_util::kPrefixExtractor;
using test_util::kPrefixLength;
using test_util::Knobs;
using test_util::kUniversalSizeRatio;
using test_util::kWriteBufferSize;
using test_util::LiveKnobs;
using test_util::ManualClock;
using test_util::UnknownMachine;

namespace {

constexpr int kKeys = 2000;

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

// Sanitizers bring their own allocators (ASAN also keeps freed memory in
// quarantine), so the heap readings say nothing under them.
bool HeapReadable() {
#if defined(__SANITIZE_THREAD__)
  return false;
#else
  return !kMustFreeHeapAllocations;
#endif
}

std::string Value(int i) { return std::string(100, static_cast<char>('a' + i % 26)); }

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

TEST(SpaceTest, RangesMustNameALiveKnobAndFitIt) {
  struct Case {
    std::string knob;
    AutoTuneRange range;
    bool ok;
  };
  const std::vector<std::string> light = {"kNoCompression", "kLZ4Compression"};
  const std::vector<Case> cases = {
      {kBackgroundJobs, {2.0, 32.0, {}}, true},
      {kCompression, {0.0, 0.0, light}, true},
      {"DBOptions.no_such_knob", {1.0, 2.0, {}}, false},
      {"DBOptions.use_direct_io_for_flush_and_compaction",
       {0.0, 0.0, {"false", "true"}},
       false},
      {kBackgroundJobs, {0.0, 8.0, {}}, false},
      {kBackgroundJobs, {2.0, 64.0, {}}, false},
      {kBackgroundJobs, {8.0, 8.0, {}}, false},
      {kBackgroundJobs, {0.0, 0.0, {"2", "4"}}, false},
      {kCompression, {1.0, 2.0, {}}, false},
      {kCompression, {0.0, 0.0, {"kNoCompression"}}, false},
      {kCompression, {0.0, 0.0, {"kNoCompression", "kNoSuchCompression"}}, false},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.knob);
    const Status s = CheckRanges({{c.knob, c.range}});
    EXPECT_EQ(s.ok(), c.ok) << s.ToString();
    if (!c.ok) {
      EXPECT_TRUE(s.IsInvalidArgument());
    }
  }
}

TEST(SpaceTest, RangesNarrowTheDimensionsTheyName) {
  const char* pinning =
      "ColumnFamilyOptions.table_factory.BlockBasedTableOptions."
      "metadata_cache_options.top_level_index_pinning";
  const Settings current = Defaults();
  const Machine machine = UnknownMachine();
  const ValidationPolicy policy{false};
  Space space = BuildSpace(
      Knobs({kWriteBufferSize, kBackgroundJobs, kL0Trigger, pinning}), current,
      machine, policy);
  ASSERT_EQ(space.dimensions.size(), 4u);
  const std::map<std::string, AutoTuneRange> ranges = {
      {kWriteBufferSize, {33554432.0, 536870912.0, {}}},
      {kBackgroundJobs, {2.0, 8.0, {}}},
      {kL0Trigger, {2.0, 12.0, {}}},
      {pinning, {0.0, 0.0, {"kAll", "kNone"}}},
  };
  ASSERT_OK(CheckRanges(ranges));
  NarrowSpace(ranges, &space);
  ASSERT_EQ(space.dimensions.size(), 4u);
  for (const Dimension& dimension : space.dimensions) {
    const std::string& name = dimension.knob->name;
    SCOPED_TRACE(name);
    EXPECT_TRUE(dimension.specials.empty());
    if (name == pinning) {
      EXPECT_EQ(dimension.levels, (std::vector<std::string>{"kNone", "kAll"}));
      continue;
    }
    const AutoTuneRange& range = ranges.at(name);
    EXPECT_EQ(dimension.low, range.low);
    EXPECT_EQ(dimension.high, range.high);
    EXPECT_EQ(dimension.log, name == kWriteBufferSize);
  }

  const uint64_t seed = static_cast<uint64_t>(
      std::chrono::steady_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random64 random(seed);
  for (int i = 0; i < 50; ++i) {
    Settings change;
    ASSERT_OK(DrawChange(space, current, machine, policy, 100, &random,
                         &change));
    for (const std::pair<const std::string, std::string>& knob : change) {
      if (knob.first == pinning) {
        EXPECT_TRUE(knob.second == "kNone" || knob.second == "kAll");
        continue;
      }
      const AutoTuneRange& range = ranges.at(knob.first);
      const double value = std::stod(knob.second);
      EXPECT_GE(value, range.low) << knob.first;
      EXPECT_LE(value, range.high) << knob.first;
    }
  }

  Space single = BuildSpace(Knobs({pinning}), current, machine, policy);
  ASSERT_EQ(single.dimensions.size(), 1u);
  std::vector<std::string>& levels = single.dimensions[0].levels;
  const std::vector<std::string>::iterator all =
      std::find(levels.begin(), levels.end(), "kAll");
  ASSERT_NE(all, levels.end());
  levels.erase(all);
  NarrowSpace({{pinning, {0.0, 0.0, {"kNone", "kAll"}}}}, &single);
  EXPECT_TRUE(single.dimensions.empty());
  EXPECT_TRUE(HasPair(single.fixed, pinning));

  Space empty = BuildSpace(Knobs({kBackgroundJobs}), current, machine, policy);
  ASSERT_EQ(empty.dimensions.size(), 1u);
  empty.dimensions[0].high = 4.0;
  NarrowSpace({{kBackgroundJobs, {8.0, 16.0, {}}}}, &empty);
  EXPECT_TRUE(empty.dimensions.empty());
  EXPECT_TRUE(HasPair(empty.fixed, kBackgroundJobs));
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
    // These tests are not about the cap; a tiny replay can take 1.25x the
    // baseline's time on a busy machine.
    setup.time_cap = 1000.0;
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
  EXPECT_GT(baseline->debt_end_bytes, 0u);
  EXPECT_GE(baseline->debt_end_bytes, baseline->debt_start_bytes);
  EXPECT_EQ(trials->remaining(), 2u);

  const TrialResult* again = nullptr;
  ASSERT_OK(trials->Run(Settings(), &again));
  EXPECT_EQ(again, baseline);
  EXPECT_EQ(trials->remaining(), 2u);
  EXPECT_EQ(trials->results().size(), 1u);
}

TEST_F(TrialTest, DebtCountsL0ThatARaisedTriggerHides) {
  Options options = options_;
  options.level0_file_num_compaction_trigger = 8;
  options.disable_auto_compactions = true;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dir_ + "/debt", &db));
  Random random(301);
  for (int file = 0; file < 3; ++file) {
    for (int i = 0; i < 100; ++i) {
      ASSERT_OK(db->Put(WriteOptions(), Key(file * 100 + i),
                        random.RandomString(4096)));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(meta.levels[0].files.size(), 3u);
  const uint64_t l0 = meta.levels[0].size;
  EXPECT_LT(DebtBytes(db.get(), 8), l0);
  EXPECT_LT(DebtBytes(db.get(), 4), l0);
  EXPECT_GE(DebtBytes(db.get(), 3), l0);
  EXPECT_GE(DebtBytes(db.get(), 2), l0);
  ASSERT_OK(db->SetOptions({{"level0_file_num_compaction_trigger", "2"}}));
  EXPECT_GE(DebtBytes(db.get(), 2), l0);
  EXPECT_GE(DebtBytes(db.get(), 8), l0);
  ASSERT_OK(db->Close());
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

TEST_F(TrialTest, TrialsStopNearTheMemoryCeiling) {
  TrialSetup setup = MakeSetup(3);
  setup.memory_ceiling = uint64_t{1} << 50;
  {
    std::unique_ptr<TrialRunner> trials;
    ASSERT_OK(NewSnapshotTrialRunner(setup, &trials));
    const TrialResult* result = nullptr;
    ASSERT_OK(trials->Run(Settings(), &result));
    EXPECT_EQ(result->outcome, TrialResult::Outcome::kMeasured)
        << result->error;
    EXPECT_GT(result->resident_bytes, 0u);
    EXPECT_GT(result->peak_resident_bytes, 0u);
  }
  setup.memory_ceiling = 1;
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(setup, &trials));
  const TrialResult* result = nullptr;
  ASSERT_OK(trials->Run(Settings(), &result));
  EXPECT_EQ(result->outcome, TrialResult::Outcome::kMemory);
  EXPECT_FALSE(result->measured());
  EXPECT_EQ(result->replay.requests, 0u);
  JsonWriter json;
  result->WriteJson(&json);
  EXPECT_NE(json.str().find("\"outcome\":\"memory\""), std::string::npos);
}

TEST_F(TrialTest, TrialsStopOnceOneKeepsMemory) {
  std::vector<char> kept;
  TrialSetup setup = MakeSetup(4);
  setup.kept_limit = uint64_t{64} << 20;
  setup.before_trial = [&]() {
    if (kept.empty()) {
      kept.assign(size_t{128} << 20, 'k');
    }
  };
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(setup, &trials));
  const TrialResult* baseline = nullptr;
  ASSERT_OK(trials->Run(Settings(), &baseline));
  EXPECT_EQ(baseline->outcome, TrialResult::Outcome::kMeasured)
      << baseline->error;
  const ProcessMemory& before = baseline->process_before;
  const ProcessMemory& after = baseline->process_after;
  EXPECT_GT(after.resident_bytes, before.resident_bytes + setup.kept_limit);
  if (HeapReadable()) {
    EXPECT_GE(after.heap_bytes, before.heap_bytes + kept.size());
  }
  EXPECT_GT(after.threads, 0u);
  EXPECT_EQ(trials->remaining(), 0u);
  const TrialResult* next = nullptr;
  const Status s = trials->Run({{kBloomBits, "12"}}, &next);
  EXPECT_TRUE(s.IsIncomplete()) << s.ToString();
  EXPECT_NE(s.ToString().find("after trial 0"), std::string::npos);
  EXPECT_EQ(next, nullptr);
  JsonWriter json;
  baseline->WriteJson(&json);
  EXPECT_NE(json.str().find("\"process\":{\"before\":{\"resident_bytes\""),
            std::string::npos);
  EXPECT_NE(json.str().find("\"heap_free_bytes\""), std::string::npos);
  EXPECT_NE(json.str().find("\"threads\""), std::string::npos);
}

TEST_F(TrialTest, AWriteHeavyTrialGivesBackItsHeap) {
  const std::string recording = dir_ + "/writes.rec";
  {
    std::unique_ptr<RecordingWriter> writer;
    ASSERT_OK(RecordingWriter::Create(fs_, recording, true, 0, &writer));
    Random random(17);
    for (int i = 0; i < 40000; ++i) {
      writer->Put(static_cast<uint64_t>(i + 1), 0, Key(kKeys + 1000 + i),
                  random.RandomString(1024));
    }
    ASSERT_OK(writer->Finish());
  }
  TrialSetup setup = MakeSetup(3);
  setup.recording = recording;
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(setup, &trials));
  const TrialResult* result = nullptr;
  ASSERT_OK(trials->Run(Settings(), &result));
  ASSERT_EQ(result->outcome, TrialResult::Outcome::kMeasured) << result->error;
  const Settings heavy = {
      {"ColumnFamilyOptions.write_buffer_size", std::to_string(4 << 20)},
      {"AdvancedColumnFamilyOptions.arena_block_size",
       std::to_string(4 << 20)},
      {"AdvancedColumnFamilyOptions.max_write_buffer_number", "8"},
      {"DBOptions.max_background_jobs", "12"},
      {"DBOptions.max_subcompactions", "4"},
      {"ColumnFamilyOptions.compression_opts.parallel_threads", "4"},
      {"ColumnFamilyOptions.level0_file_num_compaction_trigger", "2"},
  };
  for (int round = 0; round < 2; ++round) {
    const TrialResult* trial = nullptr;
    ASSERT_OK(round == 0 ? trials->Run(heavy, &trial)
                         : trials->Repeat(heavy, &trial));
    std::string issues;
    for (const Issue& issue : trial->issues) {
      issues += issue.code + " ";
    }
    ASSERT_TRUE(trial->measured()) << OutcomeName(trial->outcome) << " "
                                   << trial->error << " " << issues;
    EXPECT_GT(trial->flush_write_bytes, 0u);
    const ProcessMemory& before = trial->process_before;
    const ProcessMemory& after = trial->process_after;
    const int64_t kept = static_cast<int64_t>(after.heap_bytes) -
                         static_cast<int64_t>(before.heap_bytes);
    fprintf(stderr,
            "trial %d: heap before %" PRIu64 " after %" PRIu64
            " free after %" PRIu64 " resident before %" PRIu64
            " after %" PRIu64 " peak %" PRIu64 " threads %" PRIu64
            " -> %" PRIu64 "\n",
            static_cast<int>(trial->id), before.heap_bytes, after.heap_bytes,
            after.heap_free_bytes, before.resident_bytes,
            after.resident_bytes, trial->peak_resident_bytes, before.threads,
            after.threads);
    if (HeapReadable()) {
      EXPECT_LT(kept, int64_t{16} << 20);
    }
  }
}

TEST_F(TrialTest, AStalledTrialStopsAtTheCap) {
  const std::string path = dir_ + "/large.rec";
  {
    std::unique_ptr<RecordingWriter> writer;
    ASSERT_OK(RecordingWriter::Create(fs_, path, true, 0, &writer));
    uint64_t micros = 0;
    for (int i = 0; i < 200; ++i) {
      writer->Put(++micros, 0, Key(kKeys + 100 + i), std::string(4096, 'v'));
    }
    ASSERT_OK(writer->Finish());
  }
  TrialSetup setup = MakeSetup(3);
  setup.recording = path;
  setup.time_cap = 1.25;
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(setup, &trials));
  const TrialResult* result = nullptr;
  ASSERT_OK(trials->Run(Settings(), &result));
  ASSERT_EQ(result->outcome, TrialResult::Outcome::kMeasured) << result->error;

  const std::chrono::seconds held(3);
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:num_memtables",
      [&](void*) { std::this_thread::sleep_for(held); });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status s = trials->Run(
      Settings{{kWriteBufferSize, "65536"},
               {"AdvancedColumnFamilyOptions.arena_block_size", "8192"}},
      &result);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(s);
  EXPECT_EQ(result->outcome, TrialResult::Outcome::kCapped) << result->error;
  EXPECT_GT(result->stall_micros, 0u);
  EXPECT_GT(result->counters.memtable_stall_nanos, 0u);
  EXPECT_EQ(result->counters.l0_stall_nanos, 0u);
  EXPECT_LT(result->replay.nanos,
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(held)
                    .count()));
}

TEST_F(TrialTest, TrialsCountWhatTheirReadsTouchedAndMeasureDebtAsLive) {
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(3), &trials));
  const TrialResult* baseline = nullptr;
  ASSERT_OK(trials->Run(Settings(), &baseline));
  ASSERT_EQ(baseline->outcome, TrialResult::Outcome::kMeasured)
      << baseline->error;
  const TrialResult::Counters& c = baseline->counters;
  EXPECT_GT(c.block_reads, 0u);
  EXPECT_GT(c.block_read_micros, 0u);
  // The missing keys are filtered, the window's new keys are in the
  // memtable, the old ones in files.
  EXPECT_GT(c.bloom_useful, 0u);
  EXPECT_GT(c.memtable_hits, 0u);
  EXPECT_GT(c.file_hits, 0u);
  EXPECT_EQ(c.l0_stall_nanos + c.memtable_stall_nanos, 0u);
  EXPECT_FALSE(baseline->debt_end_own_options);

  const TrialResult* raised = nullptr;
  ASSERT_OK(trials->Run(Settings{{kMaxBytesForLevelBase, "1073741824"},
                                 {kWriteBufferSize, "8388608"}},
                        &raised));
  ASSERT_EQ(raised->outcome, TrialResult::Outcome::kMeasured) << raised->error;
  EXPECT_FALSE(raised->debt_end_own_options);
  JsonWriter json;
  raised->WriteJson(&json);
  EXPECT_NE(json.str().find("\"counters\":{\"block_reads\":"),
            std::string::npos)
      << json.str();
  EXPECT_EQ(json.str().find("debt_end_own_options"), std::string::npos);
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

TEST_F(TrialTest, RepeatsMeasureAChangeAgain) {
  std::unique_ptr<TrialRunner> trials;
  ASSERT_OK(NewSnapshotTrialRunner(MakeSetup(4), &trials));
  const TrialResult* baseline = nullptr;
  ASSERT_OK(trials->Run(Settings(), &baseline));
  const Settings change{{kWriteBufferSize, "8388608"}};
  const TrialResult* first = nullptr;
  ASSERT_OK(trials->Run(change, &first));
  const TrialResult* again = nullptr;
  ASSERT_OK(trials->Repeat(change, &again));
  EXPECT_NE(again, first);
  EXPECT_TRUE(again->repeat);
  EXPECT_FALSE(first->repeat);
  EXPECT_EQ(again->change, first->change);
  EXPECT_EQ(again->outcome, TrialResult::Outcome::kMeasured) << again->error;
  EXPECT_EQ(trials->remaining(), 1u);
  const TrialResult* found = nullptr;
  ASSERT_OK(trials->Run(change, &found));
  EXPECT_EQ(found, first);

  const TrialResult* refused = nullptr;
  ASSERT_OK(trials->Run(Settings{{kDelayedWriteRate, "0"}}, &refused));
  const TrialResult* refused_again = nullptr;
  ASSERT_OK(trials->Repeat(Settings{{kDelayedWriteRate, "0"}}, &refused_again));
  EXPECT_EQ(refused_again, refused);

  const TrialResult* base_again = nullptr;
  ASSERT_OK(trials->Repeat(Settings(), &base_again));
  EXPECT_TRUE(base_again->repeat);
  EXPECT_EQ(trials->remaining(), 0u);
  EXPECT_TRUE(trials->Repeat(change, &found).IsIncomplete());
  EXPECT_EQ(trials->results().size(), 5u);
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

  // Loads keys, shifts, runs a window of writes and reads and lets it end,
  // which tunes it.
  void TuneOneWindow() {
    for (int i = 0; i < kKeys; ++i) {
      ASSERT_OK(db_->Put(WriteOptions(), Key(i), Value(i)));
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
    ASSERT_OK(static_cast<AutoTuneDB*>(db_.get())->NotifyShift());
    for (int i = 0; i < 1000; ++i) {
      ASSERT_OK(db_->Put(WriteOptions(), Key(kKeys + i), Value(i)));
      std::string value;
      ASSERT_OK(db_->Get(ReadOptions(), Key(i), &value));
      EXPECT_TRUE(
          db_->Get(ReadOptions(), "missing" + std::to_string(i), &value)
              .IsNotFound());
    }
    clock_->Advance(std::chrono::seconds(60));
    std::string value;
    ASSERT_OK(db_->Get(ReadOptions(), Key(1), &value));
    ASSERT_OK(db_->Get(ReadOptions(), Key(2), &value));
  }

  std::string dbname_;
  Options options_;
  AutoTuneOptions tuning_;
  std::shared_ptr<ManualClock> clock_;
  std::shared_ptr<EventLog> events_;
  std::atomic<int> before_trial_{0};
  std::unique_ptr<DB> db_;
};

size_t Occurrences(const std::string& text, const std::string& part) {
  size_t count = 0;
  for (size_t at = text.find(part); at != std::string::npos;
       at = text.find(part, at + part.size())) {
    ++count;
  }
  return count;
}

TEST_F(ChainTest, TunesAWindowFromShiftToReport) {
  tuning_.memory_limit = uint64_t{4} << 30;
  ASSERT_OK(AutoTuneDB::Open(options_, tuning_, dbname_, &db_));
  TuneOneWindow();
  AutoTuneDB* tuned = static_cast<AutoTuneDB*>(db_.get());
  std::string value;

  const AutoTuneStatus status = tuned->GetAutoTuneStatus();
  EXPECT_EQ(status.tunings, 1u);
  EXPECT_EQ(status.last_error, "");
  const std::string report = events_->Last("tuning_finished");
  ASSERT_NE(report, "") << events_->Last("tuning_failed");
  EXPECT_NE(report.find("\"baseline\""), std::string::npos);
  EXPECT_NE(report.find("\"pruning\""), std::string::npos);
  EXPECT_NE(report.find("\"status\":\"OK\""), std::string::npos);
  EXPECT_NE(report.find("\"objective\":{\"count_debt\":true"),
            std::string::npos);
  EXPECT_NE(report.find("\"relevance\":{"), std::string::npos);
  EXPECT_NE(report.find("\"debt_added_bytes\""), std::string::npos);
  EXPECT_GT(Occurrences(report, "\"tuned\":true"), 5u);
  EXPECT_EQ(Occurrences(report, "\"tuned\":false"), 0u);
  const uint64_t ceiling = tuning_.memory_limit / 10 * 9;
  EXPECT_NE(report.find("\"memory_ceiling_bytes\":" + std::to_string(ceiling)),
            std::string::npos)
      << report;
  const std::string resident_key = "\"resident_bytes\":";
  const size_t at = report.find(resident_key);
  ASSERT_NE(at, std::string::npos) << report;
  const uint64_t resident =
      std::stoull(report.substr(at + resident_key.size()));
  ASSERT_GT(resident, 0u);
  ASSERT_LT(resident, ceiling);
  EXPECT_NE(report.find("\"trial_memory_bytes\":" +
                        std::to_string(ceiling - resident)),
            std::string::npos)
      << report;
  const size_t trials = events_->Count("trial");
  EXPECT_GE(trials, 1u);
  EXPECT_GE(events_->Count("trial_started"),
            static_cast<size_t>(before_trial_.load()));
  EXPECT_LE(events_->Count("trial_started"), trials);
  EXPECT_GE(static_cast<size_t>(before_trial_.load()), 1u);
  EXPECT_LE(before_trial_.load(),
            tuning_.trial_budget + 2 * (tuning_.confirm_trials - 1));
  EXPECT_NE(status.last_tuning.find("\"baseline\""), std::string::npos);
  ASSERT_OK(db_->Get(ReadOptions(), Key(kKeys + 999), &value));
  EXPECT_TRUE(
      Env::Default()->FileExists(dbname_ + "/auto_tune/snapshot-1.trials")
          .IsNotFound());
}

// The ids in the JSON array that follows `key` in `report`.
std::vector<uint64_t> IdsAfter(const std::string& report,
                               const std::string& key) {
  std::vector<uint64_t> ids;
  const size_t at = report.find("\"" + key + "\":[");
  if (at == std::string::npos) {
    return ids;
  }
  size_t next = at + key.size() + 4;
  while (next < report.size() && report[next] != ']') {
    size_t used = 0;
    ids.push_back(std::stoull(report.substr(next), &used));
    next += used;
    if (report[next] == ',') {
      ++next;
    }
  }
  return ids;
}

TEST_F(ChainTest, CostsOrderTheGroupsAndOnlyRepeatsConfirm) {
  tuning_.selector = "group_screening";
  tuning_.group_order = "costs";
  tuning_.trial_budget = 6;
  tuning_.min_improvement = 0.0;
  tuning_.stall_slack = 1.0;
  ASSERT_OK(AutoTuneDB::Open(options_, tuning_, dbname_, &db_));
  TuneOneWindow();
  const std::string report = events_->Last("tuning_finished");
  ASSERT_NE(report, "") << events_->Last("tuning_failed");
  EXPECT_NE(report.find("\"costs\":{\"cache_gain\":{\"grown\":4"),
            std::string::npos)
      << report;
  EXPECT_NE(report.find("\"filters\":{\"tagged\":true"), std::string::npos);
  if (report.find("\"confirm\":{") != std::string::npos) {
    const std::vector<uint64_t> winner = IdsAfter(report, "winner_trials");
    const std::vector<uint64_t> baseline = IdsAfter(report, "baseline_trials");
    EXPECT_EQ(winner.size(),
              static_cast<size_t>(tuning_.confirm_trials - 1));
    EXPECT_EQ(baseline.size(),
              static_cast<size_t>(tuning_.confirm_trials - 1));
    for (uint64_t id : baseline) {
      EXPECT_NE(id, 0u);
    }
  }
}

TEST_F(ChainTest, TheTunerSearchesTheTopKnobsOfARanking) {
  tuning_.selector = "random";
  ASSERT_OK(AutoTuneDB::Open(options_, tuning_, dbname_, &db_));
  TuneOneWindow();
  const std::string report = events_->Last("tuning_finished");
  ASSERT_NE(report, "") << events_->Last("tuning_failed");
  EXPECT_EQ(Occurrences(report, "\"tuned\":true"),
            static_cast<size_t>(AutoTuneOptions().top_knobs));
  EXPECT_GT(Occurrences(report, "\"tuned\":false"), 0u);
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
