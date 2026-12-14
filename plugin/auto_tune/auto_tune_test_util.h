#pragma once

#include <atomic>
#include <chrono>
#include <cmath>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/knobs.h"
#include "plugin/auto_tune/methods/math/design.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/table.h"
#include "test_util/testharness.h"
#include "util/random.h"

// Helpers shared by the auto_tune tests.

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {
namespace test_util {

constexpr char kWriteBufferSize[] = "ColumnFamilyOptions.write_buffer_size";
constexpr char kBackgroundJobs[] = "DBOptions.max_background_jobs";
constexpr char kDelayedWriteRate[] = "DBOptions.delayed_write_rate";
constexpr char kL0Trigger[] =
    "ColumnFamilyOptions.level0_file_num_compaction_trigger";
constexpr char kCompression[] = "ColumnFamilyOptions.compression";
constexpr char kPrepopulate[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions."
    "prepopulate_block_cache";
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
constexpr char kCacheIndexAndFilterBlocks[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions."
    "cache_index_and_filter_blocks";
constexpr char kTargetFileSize[] =
    "AdvancedColumnFamilyOptions.target_file_size_base";
constexpr char kMaxBytesForLevelBase[] =
    "ColumnFamilyOptions.max_bytes_for_level_base";

inline Machine UnknownMachine() { return Machine{0, 0, -1, -1}; }

// Every live knob at its catalog default, with a 10-bit Bloom filter.
inline Settings Defaults() {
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

inline std::vector<const KnobInfo*> LiveKnobs() {
  std::vector<const KnobInfo*> knobs;
  for (size_t i = 0; i < NumLiveKnobs(); ++i) {
    knobs.push_back(&KnobTable()[i]);
  }
  return knobs;
}

inline std::vector<const KnobInfo*> Knobs(
    const std::vector<std::string>& names) {
  std::vector<const KnobInfo*> knobs;
  for (const std::string& name : names) {
    const KnobInfo* knob = FindKnob(name);
    EXPECT_NE(knob, nullptr) << name;
    if (knob != nullptr) {
      knobs.push_back(knob);
    }
  }
  return knobs;
}

inline double Number(const Settings& settings, const std::string& knob) {
  return std::stod(settings.at(knob));
}

inline TrialResult Measured(double throughput, double stall_share) {
  TrialResult trial;
  trial.outcome = TrialResult::Outcome::kMeasured;
  trial.replay.requests = 1000000;
  trial.replay.operations = 1000000;
  trial.replay.nanos = static_cast<uint64_t>(1e15 / throughput);
  trial.stall_micros = static_cast<uint64_t>(
      stall_share * static_cast<double>(trial.replay.nanos) / 1000.0);
  return trial;
}

// Trials on a synthetic response surface: the throughput of the options a
// change leads to, times log-normal noise of sigma `noise`. Like the real
// runner, it completes and validates each change, remembers results, and
// charges the budget only for trials that replay.
class SurfaceRunner : public TrialRunner {
 public:
  SurfaceRunner(Settings current, uint64_t budget,
                std::function<double(const Settings&)> surface, double noise,
                uint64_t seed)
      : current_(std::move(current)),
        budget_(budget),
        surface_(std::move(surface)),
        noise_(noise),
        random_(seed) {}

  const Settings& current() const override { return current_; }
  uint64_t remaining() const override { return budget_ - replays_; }

  std::vector<const TrialResult*> results() const override {
    std::vector<const TrialResult*> out;
    for (const std::unique_ptr<TrialResult>& result : results_) {
      out.push_back(result.get());
    }
    return out;
  }

  Status Run(const Settings& change, const TrialResult** result) override {
    return Measure(change, false, result);
  }

  Status Repeat(const Settings& change, const TrialResult** result) override {
    return Measure(change, true, result);
  }

  // Trials that replayed, the baseline excluded.
  uint64_t replays() const { return replays_ == 0 ? 0 : replays_ - 1; }

 private:
  Status Measure(const Settings& requested, bool repeat,
                 const TrialResult** result) {
    *result = nullptr;
    const Settings change = CompleteChange(current_, requested);
    const std::string key = ChangeKey(change);
    const std::map<std::string, size_t>::const_iterator found =
        index_.find(key);
    if (found != index_.end() &&
        (!repeat || results_[found->second]->replay.requests == 0)) {
      *result = results_[found->second].get();
      return Status::OK();
    }
    if (results_.empty() != change.empty()) {
      return Status::InvalidArgument("the baseline comes first");
    }
    std::unique_ptr<TrialResult> trial(new TrialResult());
    trial->issues =
        Validate(current_, change, UnknownMachine(), ValidationPolicy{false});
    if (Runnable(trial->issues)) {
      if (remaining() == 0) {
        return Status::Incomplete("the trial budget is spent");
      }
      ++replays_;
      const double rate = surface_(Merge(current_, change)) *
                          std::exp(noise_ * Normal(&random_));
      const std::vector<Issue> issues = std::move(trial->issues);
      *trial = Measured(rate, 0.0);
      trial->issues = issues;
    } else {
      trial->outcome = TrialResult::Outcome::kInvalid;
    }
    trial->id = results_.size();
    trial->repeat = found != index_.end();
    trial->change = change;
    if (!trial->repeat) {
      index_[key] = results_.size();
    }
    results_.push_back(std::move(trial));
    *result = results_.back().get();
    return Status::OK();
  }

  const Settings current_;
  const uint64_t budget_;
  const std::function<double(const Settings&)> surface_;
  const double noise_;
  Random64 random_;
  uint64_t replays_ = 0;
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
    size_t count = 0;
    for (const std::pair<std::string, std::string>& event : events_) {
      count += event.first == name ? 1 : 0;
    }
    return count;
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
  std::vector<std::string> All(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> out;
    for (const std::pair<std::string, std::string>& event : events_) {
      if (event.first == name) {
        out.push_back(event.second);
      }
    }
    return out;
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

inline Options BloomOptions() {
  Options options;
  options.create_if_missing = true;
  BlockBasedTableOptions table;
  table.filter_policy.reset(NewBloomFilterPolicy(10));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  return options;
}

}  // namespace test_util
}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
