#include "plugin/auto_tune/trial.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>

#include "cache/lru_cache.h"
#include "cache/sharded_cache.h"
#include "file/file_util.h"
#include "plugin/auto_tune/auto_tune_db_impl.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/memory.h"
#include "plugin/auto_tune/recording.h"
#include "rocksdb/cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/listener.h"
#include "rocksdb/rate_limiter.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/write_buffer_manager.h"
#include "util/cast_util.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

using Clock = std::chrono::steady_clock;

constexpr uint64_t kCopyBufferBytes = 1 << 20;
constexpr std::chrono::milliseconds kWatchEvery{50};
// Past the time cap, the replay stops by itself at its next request; the
// watchdog steps in only for a request stuck longer (a stalled write).
constexpr std::chrono::seconds kStuckGrace{1};

uint64_t StallCount(const std::map<std::string, std::string>& stats,
                    WriteStallCause cause) {
  uint64_t total = 0;
  for (WriteStallCondition condition :
       {WriteStallCondition::kDelayed, WriteStallCondition::kStopped}) {
    const std::map<std::string, std::string>::const_iterator found =
        stats.find(WriteStallStatsMapKeys::CauseConditionCount(cause, condition));
    if (found != stats.end()) {
      total += ParseUint64(found->second);
    }
  }
  return total;
}

// Stall conditions entered so far: [0] by L0 files or pending compaction
// bytes, [1] by memtables.
std::array<uint64_t, 2> StallsByCause(DB* db) {
  std::map<std::string, std::string> stats;
  if (!db->GetMapProperty(DB::Properties::kCFWriteStallStats, &stats)) {
    return {0, 0};
  }
  return {StallCount(stats, WriteStallCause::kL0FileCountLimit) +
              StallCount(stats, WriteStallCause::kPendingCompactionBytes),
          StallCount(stats, WriteStallCause::kMemtableLimit)};
}

// Times the stall conditions of a trial's database by cause. RocksDB tells a
// listener only that the condition changed; the cause is the one whose count
// in its write stall stats went up with the change.
class StallClock : public EventListener {
 public:
  const char* Name() const override { return "AutoTuneStallClock"; }

  void Watch(DB* db) {
    std::lock_guard<std::mutex> lock(mutex_);
    db_ = db;
    counts_ = StallsByCause(db);
    uint64_t stopped = 0;
    uint64_t delayed = 0;
    const bool stalled =
        (db->GetIntProperty(DB::Properties::kIsWriteStopped, &stopped) &&
         stopped > 0) ||
        (db->GetIntProperty(DB::Properties::kActualDelayedWriteRate,
                            &delayed) &&
         delayed > 0 && counts_[0] + counts_[1] > 0);
    if (stalled) {
      memtable_ = counts_[1] > 0 && counts_[0] == 0;
      Open(Clock::now());
    }
  }

  void OnStallConditionsChanged(const WriteStallInfo& info) override {
    std::lock_guard<std::mutex> lock(mutex_);
    if (db_ == nullptr) {
      return;
    }
    const Clock::time_point now = Clock::now();
    Close(now);
    if (info.condition.cur == WriteStallCondition::kNormal) {
      return;
    }
    const std::array<uint64_t, 2> counts = StallsByCause(db_);
    if (counts[1] > counts_[1]) {
      memtable_ = true;
    } else if (counts[0] > counts_[0]) {
      memtable_ = false;
    }
    counts_ = counts;
    Open(now);
  }

  void Finish(TrialResult::Counters* counters) {
    std::lock_guard<std::mutex> lock(mutex_);
    Close(Clock::now());
    db_ = nullptr;
    counters->l0_stall_nanos = l0_nanos_;
    counters->memtable_stall_nanos = memtable_nanos_;
  }

 private:
  void Open(Clock::time_point now) {
    open_ = true;
    since_ = now;
  }

  void Close(Clock::time_point now) {
    if (!open_) {
      return;
    }
    open_ = false;
    const uint64_t nanos = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - since_)
            .count());
    (memtable_ ? memtable_nanos_ : l0_nanos_) += nanos;
  }

  std::mutex mutex_;
  DB* db_ = nullptr;
  std::array<uint64_t, 2> counts_{};
  Clock::time_point since_;
  bool open_ = false;
  bool memtable_ = false;
  uint64_t l0_nanos_ = 0;
  uint64_t memtable_nanos_ = 0;
};

uint64_t HistogramCount(Statistics* statistics, uint32_t type) {
  HistogramData data;
  statistics->histogramData(type, &data);
  return data.count;
}

uint64_t HistogramSum(Statistics* statistics, uint32_t type) {
  HistogramData data;
  statistics->histogramData(type, &data);
  return data.sum;
}

void ReadCounters(Statistics* statistics, TrialResult::Counters* counters) {
  counters->block_reads = HistogramCount(statistics, READ_BLOCK_GET_MICROS);
  counters->block_read_micros = HistogramSum(statistics, READ_BLOCK_GET_MICROS);
  counters->data_block_hits = statistics->getTickerCount(BLOCK_CACHE_DATA_HIT);
  counters->index_filter_misses =
      statistics->getTickerCount(BLOCK_CACHE_INDEX_MISS) +
      statistics->getTickerCount(BLOCK_CACHE_FILTER_MISS);
  counters->bloom_useful = statistics->getTickerCount(BLOOM_FILTER_USEFUL);
  counters->bloom_positive =
      statistics->getTickerCount(BLOOM_FILTER_FULL_POSITIVE);
  counters->bloom_true_positive =
      statistics->getTickerCount(BLOOM_FILTER_FULL_TRUE_POSITIVE);
  counters->memtable_hits = statistics->getTickerCount(MEMTABLE_HIT);
  counters->file_hits = statistics->getTickerCount(GET_HIT_L0) +
                        statistics->getTickerCount(GET_HIT_L1) +
                        statistics->getTickerCount(GET_HIT_L2_AND_UP);
  counters->compaction_micros = HistogramSum(statistics, COMPACTION_TIME);
  counters->compaction_cpu_micros =
      HistogramSum(statistics, COMPACTION_CPU_TIME);
  counters->flush_micros = HistogramSum(statistics, FLUSH_TIME);
}

// Sets the knobs of `change` on `db` back to their values in `current`.
// False when one cannot be put back.
bool PutBack(DB* db, const Settings& current, const Settings& change) {
  Settings now = current;
  Settings back;
  for (const std::pair<const std::string, std::string>& entry : change) {
    now[entry.first] = entry.second;
    const Settings::const_iterator found = current.find(entry.first);
    if (found != current.end()) {
      back[entry.first] = found->second;
    }
  }
  if (back.empty()) {
    return true;
  }
  Change undo;
  ApplyResult result;
  Status s = RenderChange(now, back, &undo);
  if (s.ok()) {
    s = ApplyChange(db, db->DefaultColumnFamily(), back, undo, &result);
  }
  return s.ok() && result.AllHeld();
}

void CountStalls(DB* db, TrialResult* trial) {
  std::map<std::string, std::string> stats;
  if (!db->GetMapProperty(DB::Properties::kCFWriteStallStats, &stats)) {
    return;
  }
  trial->memtable_stalls = StallCount(stats, WriteStallCause::kMemtableLimit);
  trial->l0_stalls = StallCount(stats, WriteStallCause::kL0FileCountLimit);
  trial->pending_stalls =
      StallCount(stats, WriteStallCause::kPendingCompactionBytes);
}

uint64_t NanosSince(Clock::time_point start) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                           start)
          .count());
}

bool Linked(const std::string& name) {
  return EndsWith(name, ".sst") || EndsWith(name, ".blob");
}

bool Skipped(const std::string& name) {
  return name == "." || name == ".." || name == "LOCK" ||
         name.rfind("LOG", 0) == 0;
}

// A new, empty cache of the same kind and size.
Status CopyCache(const std::shared_ptr<Cache>& cache,
                 std::shared_ptr<Cache>* copy) {
  if (cache == nullptr) {
    copy->reset();
    return Status::OK();
  }
  const std::string name = cache->Name();
  if (name == "LRUCache") {
    lru_cache::LRUCache* lru =
        static_cast_with_check<lru_cache::LRUCache>(cache.get());
    LRUCacheOptions options;
    options.capacity = cache->GetCapacity();
    options.num_shard_bits = lru->GetNumShardBits();
    options.strict_capacity_limit = cache->HasStrictCapacityLimit();
    options.high_pri_pool_ratio = lru->GetHighPriPoolRatio();
    *copy = options.MakeSharedCache();
    return Status::OK();
  }
  if (name == "AutoHyperClockCache" || name == "FixedHyperClockCache") {
    // A fixed cache's entry charge cannot be read back; the copy sizes its
    // table automatically.
    HyperClockCacheOptions options(
        cache->GetCapacity(), 0,
        static_cast_with_check<ShardedCacheBase>(cache.get())
            ->GetNumShardBits(),
        cache->HasStrictCapacityLimit());
    *copy = options.MakeSharedCache();
    return Status::OK();
  }
  return Status::NotSupported("trials cannot copy a cache of this kind", name);
}

// Ends a trial database's work without the flush closing does: a trial's
// data is thrown away. Writes stalled in it fail, and its flushes and
// compactions stop.
void ShutDown(DB* db) {
  db->SetDBOptions({{"avoid_flush_during_shutdown", "true"}})
      .PermitUncheckedError();
  CancelAllBackgroundWork(db, false);
}

// Watches a replay, sampling the process's memory when it starts and then
// from a thread of its own. Once the process holds `ceiling` bytes, past
// `deadline` or on cancel, it stops the replay and shuts the database down,
// which also wakes a write stalled in it.
class Watchdog {
 public:
  Watchdog(DB* db, Clock::time_point deadline, uint64_t ceiling,
           const std::atomic<bool>* cancel)
      : db_(db), deadline_(deadline), ceiling_(ceiling), cancel_(cancel) {
    if (!Stops()) {
      thread_ = std::thread([this] { Watch(); });
    }
  }

  ~Watchdog() { Finish(); }

  void Finish() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      done_ = true;
    }
    wake_.notify_all();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  const std::atomic<bool>* stop() const { return &stop_; }
  // After Finish.
  bool out_of_memory() const { return out_of_memory_; }
  uint64_t peak() const { return peak_; }

 private:
  bool Stops() {
    const uint64_t resident = ResidentBytes();
    peak_ = std::max(peak_, resident);
    out_of_memory_ = ceiling_ > 0 && resident >= ceiling_;
    const bool cancelled = cancel_ != nullptr && cancel_->load();
    if (out_of_memory_ || cancelled || Clock::now() >= deadline_) {
      stop_.store(true);
    }
    return stop_.load();
  }

  void Watch() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!wake_.wait_for(lock, kWatchEvery, [this] { return done_; })) {
      if (Stops()) {
        lock.unlock();
        ShutDown(db_);
        return;
      }
    }
  }

  DB* const db_;
  const Clock::time_point deadline_;
  const uint64_t ceiling_;
  const std::atomic<bool>* const cancel_;
  std::mutex mutex_;
  std::condition_variable wake_;
  bool done_ = false;
  std::atomic<bool> stop_{false};
  bool out_of_memory_ = false;
  uint64_t peak_ = 0;
  std::thread thread_;
};

RateLimiter::Mode ModeOf(RateLimiter* limiter) {
  const bool reads = limiter->IsRateLimited(RateLimiter::OpType::kRead);
  const bool writes = limiter->IsRateLimited(RateLimiter::OpType::kWrite);
  if (reads && writes) {
    return RateLimiter::Mode::kAllIo;
  }
  return reads ? RateLimiter::Mode::kReadsOnly : RateLimiter::Mode::kWritesOnly;
}

class SnapshotTrialRunner : public TrialRunner {
 public:
  SnapshotTrialRunner(const TrialSetup& setup, Settings current)
      : setup_(setup), current_(std::move(current)) {}

  ~SnapshotTrialRunner() override {
    DeleteTree(setup_.fs.get(), setup_.dir).PermitUncheckedError();
  }

  const Settings& current() const override { return current_; }

  uint64_t remaining() const override {
    return kept_.empty() && setup_.budget > replays_ ? setup_.budget - replays_
                                                     : 0;
  }

  std::vector<const TrialResult*> results() const override {
    std::vector<const TrialResult*> out;
    out.reserve(results_.size());
    for (const std::unique_ptr<TrialResult>& result : results_) {
      out.push_back(result.get());
    }
    return out;
  }

  Status Run(const Settings& requested,
             const TrialResult** result) override {
    return Measure(requested, false, result);
  }

  Status Repeat(const Settings& requested,
                const TrialResult** result) override {
    return Measure(requested, true, result);
  }

 private:
  Status Measure(const Settings& requested, bool repeat,
                 const TrialResult** result) {
    *result = nullptr;
    const Settings change = CompleteChange(current_, requested);
    const std::map<std::string, size_t>::const_iterator found =
        index_.find(ChangeKey(change));
    if (found != index_.end() &&
        (!repeat || results_[found->second]->replay.requests == 0)) {
      *result = results_[found->second].get();
      return Status::OK();
    }
    repeat = found != index_.end();
    if (Cancelled()) {
      return Status::Aborted("trials cancelled");
    }
    if (results_.empty() && !change.empty()) {
      return Status::InvalidArgument(
          "the first trial is the baseline, the empty change");
    }
    std::unique_ptr<TrialResult> trial(new TrialResult());
    trial->id = results_.size();
    trial->repeat = repeat;
    trial->change = change;
    trial->issues =
        Validate(current_, change, setup_.machine, setup_.policy);
    Change rendered;
    if (!Runnable(trial->issues)) {
      trial->outcome = TrialResult::Outcome::kInvalid;
      return Keep(std::move(trial), result);
    }
    Status s = RenderChange(current_, change, &rendered);
    if (!s.ok()) {
      trial->outcome = TrialResult::Outcome::kInvalid;
      trial->error = s.ToString();
      return Keep(std::move(trial), result);
    }
    if (!kept_.empty()) {
      return Status::Incomplete(kept_);
    }
    if (remaining() == 0) {
      return Status::Incomplete("the trial budget is spent");
    }
    ++replays_;
    if (setup_.on_start) {
      setup_.on_start(*trial);
    }
    trial->process_before = ReadProcessMemory();
    if (results_.empty()) {
      start_bytes_ = trial->process_before.resident_bytes;
    }
    s = Trial(rendered, trial.get());
    ReleaseFreeMemory();
    trial->process_after = ReadProcessMemory();
    if (!s.ok()) {
      return s;
    }
    const uint64_t after = trial->process_after.resident_bytes;
    if (setup_.kept_limit > 0 && start_bytes_ > 0 &&
        after > start_bytes_ + setup_.kept_limit) {
      kept_ = "trials stopped: after trial " + std::to_string(trial->id) +
              " the process held " + std::to_string(after - start_bytes_) +
              " bytes more than before the first";
    }
    if (trial->outcome == TrialResult::Outcome::kCancelled) {
      return Status::Aborted("trials cancelled");
    }
    if (results_.empty() &&
        trial->outcome == TrialResult::Outcome::kMeasured) {
      cap_nanos_ = static_cast<uint64_t>(
          static_cast<double>(trial->replay.nanos) * setup_.time_cap);
    }
    return Keep(std::move(trial), result);
  }

  bool Cancelled() const {
    return setup_.cancel != nullptr && setup_.cancel->load();
  }

  Status Keep(std::unique_ptr<TrialResult> trial,
              const TrialResult** result) {
    if (!trial->repeat) {
      index_[ChangeKey(trial->change)] = results_.size();
    }
    results_.push_back(std::move(trial));
    *result = results_.back().get();
    if (setup_.on_trial) {
      setup_.on_trial(**result);
    }
    return Status::OK();
  }

  // Runs one trial into *trial. Fails only when no trial can run (the
  // snapshot cannot be branched, opened or replayed from).
  Status Trial(const Change& rendered, TrialResult* trial) {
    FileSystem* fs = setup_.fs.get();
    const Clock::time_point start = Clock::now();
    Options options;
    Status s = TrialOptions(setup_.live, &options);
    if (s.ok()) {
      s = DeleteTree(fs, setup_.dir);
    }
    if (s.ok()) {
      s = BranchSnapshot(fs, setup_.snapshot, setup_.dir);
    }
    const std::shared_ptr<StallClock> stall_clock =
        std::make_shared<StallClock>();
    options.listeners.push_back(stall_clock);
    std::unique_ptr<DB> db;
    if (s.ok()) {
      s = DB::Open(options, setup_.dir, &db);
    }
    std::unique_ptr<RecordingReader> reader;
    if (s.ok()) {
      s = RecordingReader::Open(setup_.fs, setup_.recording, &reader);
    }
    if (!s.ok()) {
      Close(std::move(db));
      return s;
    }
    trial->open_nanos = NanosSince(start);
    trial->debt_start_bytes =
        DebtBytes(db.get(), options.level0_file_num_compaction_trigger);

    s = ApplyChange(db.get(), db->DefaultColumnFamily(), trial->change,
                    rendered, &trial->apply);
    if (!s.ok() || !trial->apply.AllHeld()) {
      trial->outcome = s.ok() ? TrialResult::Outcome::kRewritten
                              : TrialResult::Outcome::kRejected;
      trial->error = s.ToString();
      Close(std::move(db));
      return Status::OK();
    }
    if (setup_.before_trial) {
      setup_.before_trial();
    }
    Statistics* statistics = options.statistics.get();
    statistics->Reset().PermitUncheckedError();
    stall_clock->Watch(db.get());
    const Clock::time_point stuck =
        cap_nanos_ > 0
            ? Clock::now() + std::chrono::nanoseconds(cap_nanos_) + kStuckGrace
            : Clock::time_point::max();
    trial->resident_bytes = ResidentBytes();
    Watchdog watchdog(db.get(), stuck, setup_.memory_ceiling, setup_.cancel);
    ReplayOptions replay;
    replay.limit = std::chrono::nanoseconds(cap_nanos_);
    replay.cancel = setup_.cancel;
    replay.stop = watchdog.stop();
    replay.time_kinds = true;
    s = Replay(db.get(), reader.get(), replay, &trial->replay);
    const bool failed = !s.ok();
    watchdog.Finish();
    trial->peak_resident_bytes = watchdog.peak();
    trial->stall_micros = statistics->getTickerCount(STALL_MICROS);
    trial->compaction_read_bytes =
        statistics->getTickerCount(COMPACT_READ_BYTES);
    trial->compaction_write_bytes =
        statistics->getTickerCount(COMPACT_WRITE_BYTES);
    trial->flush_write_bytes = statistics->getTickerCount(FLUSH_WRITE_BYTES);
    stall_clock->Finish(&trial->counters);
    ReadCounters(statistics, &trial->counters);
    trial->debt_end_own_options = !PutBack(db.get(), current_, trial->change);
    trial->debt_end_bytes =
        DebtBytes(db.get(), options.level0_file_num_compaction_trigger);
    CountStalls(db.get(), trial);
    if (trial->replay.cancelled || Cancelled()) {
      trial->outcome = TrialResult::Outcome::kCancelled;
    } else if (watchdog.out_of_memory()) {
      trial->outcome = TrialResult::Outcome::kMemory;
    } else if (failed) {
      trial->outcome = TrialResult::Outcome::kFailed;
      trial->error = s.ToString();
    } else if (trial->replay.mismatches > 0) {
      trial->outcome = TrialResult::Outcome::kWrongResults;
    } else if (trial->replay.truncated) {
      trial->outcome = TrialResult::Outcome::kCapped;
    } else {
      trial->outcome = TrialResult::Outcome::kMeasured;
    }
    Close(std::move(db));
    return Status::OK();
  }

  void Close(std::unique_ptr<DB> db) {
    if (db != nullptr) {
      ShutDown(db.get());
      CancelAllBackgroundWork(db.get(), true);
      db->Close().PermitUncheckedError();
      db.reset();
    }
    DeleteTree(setup_.fs.get(), setup_.dir).PermitUncheckedError();
  }

  const TrialSetup setup_;
  const Settings current_;
  std::vector<std::unique_ptr<TrialResult>> results_;
  std::map<std::string, size_t> index_;
  uint64_t replays_ = 0;
  uint64_t cap_nanos_ = 0;
  uint64_t start_bytes_ = 0;
  // Why no more trials run, once one left memory behind.
  std::string kept_;
};

void WriteProcessMemory(const ProcessMemory& memory, JsonWriter* json) {
  json->BeginObject()
      .Key("resident_bytes")
      .Uint(memory.resident_bytes)
      .Key("anonymous_bytes")
      .Uint(memory.anonymous_bytes)
      .Key("file_bytes")
      .Uint(memory.file_bytes)
      .Key("heap_bytes")
      .Uint(memory.heap_bytes)
      .Key("heap_free_bytes")
      .Uint(memory.heap_free_bytes)
      .Key("threads")
      .Uint(memory.threads)
      .EndObject();
}

}  // namespace

double TrialResult::throughput() const {
  return measured() ? replay.throughput() : 0.0;
}

double TrialResult::stall_share() const {
  return replay.nanos == 0 ? 0.0
                           : static_cast<double>(stall_micros) * 1000.0 /
                                 static_cast<double>(replay.nanos);
}

void TrialResult::WriteJson(JsonWriter* json) const {
  json->BeginObject();
  json->Key("id").Uint(id);
  json->Key("outcome").String(OutcomeName(outcome));
  if (repeat) {
    json->Key("repeat").Bool(true);
  }
  json->Key("change");
  WriteChange(change, json);
  if (!error.empty()) {
    json->Key("error").String(error);
  }
  if (!issues.empty()) {
    json->Key("issues");
    WriteIssuesJson(issues, json);
  }
  if (!apply.calls.empty()) {
    json->Key("apply");
    apply.WriteJson(json);
  }
  if (replay.requests > 0) {
    json->Key("throughput").Double(throughput());
    json->Key("requests").Uint(replay.requests);
    json->Key("operations").Uint(replay.operations);
    json->Key("nanos").Uint(replay.nanos);
    json->Key("read_nanos").Uint(replay.read_nanos);
    json->Key("scan_nanos").Uint(replay.scan_nanos);
    json->Key("write_nanos").Uint(replay.write_nanos);
    json->Key("mismatches").Uint(replay.mismatches);
    json->Key("stall_micros").Uint(stall_micros);
    json->Key("stall_share").Double(stall_share());
    json->Key("compaction_read_bytes").Uint(compaction_read_bytes);
    json->Key("compaction_write_bytes").Uint(compaction_write_bytes);
    json->Key("flush_write_bytes").Uint(flush_write_bytes);
    json->Key("debt_start_bytes").Uint(debt_start_bytes);
    json->Key("debt_end_bytes").Uint(debt_end_bytes);
    if (debt_end_own_options) {
      json->Key("debt_end_own_options").Bool(true);
    }
    json->Key("counters")
        .BeginObject()
        .Key("block_reads")
        .Uint(counters.block_reads)
        .Key("block_read_micros")
        .Uint(counters.block_read_micros)
        .Key("data_block_hits")
        .Uint(counters.data_block_hits)
        .Key("index_filter_misses")
        .Uint(counters.index_filter_misses)
        .Key("bloom_useful")
        .Uint(counters.bloom_useful)
        .Key("bloom_positive")
        .Uint(counters.bloom_positive)
        .Key("bloom_true_positive")
        .Uint(counters.bloom_true_positive)
        .Key("memtable_hits")
        .Uint(counters.memtable_hits)
        .Key("file_hits")
        .Uint(counters.file_hits)
        .Key("compaction_micros")
        .Uint(counters.compaction_micros)
        .Key("compaction_cpu_micros")
        .Uint(counters.compaction_cpu_micros)
        .Key("flush_micros")
        .Uint(counters.flush_micros)
        .Key("l0_stall_nanos")
        .Uint(counters.l0_stall_nanos)
        .Key("memtable_stall_nanos")
        .Uint(counters.memtable_stall_nanos)
        .EndObject();
    json->Key("stalls")
        .BeginObject()
        .Key("memtable")
        .Uint(memtable_stalls)
        .Key("l0")
        .Uint(l0_stalls)
        .Key("pending_compaction")
        .Uint(pending_stalls)
        .EndObject();
    json->Key("open_nanos").Uint(open_nanos);
  }
  if (peak_resident_bytes > 0) {
    json->Key("resident_bytes").Uint(resident_bytes);
    json->Key("peak_resident_bytes").Uint(peak_resident_bytes);
  }
  if (process_after.resident_bytes > 0) {
    json->Key("process").BeginObject();
    json->Key("before");
    WriteProcessMemory(process_before, json);
    json->Key("after");
    WriteProcessMemory(process_after, json);
    json->EndObject();
  }
  json->EndObject();
}

void WriteChange(const Settings& change, JsonWriter* json) {
  json->BeginObject();
  for (const std::pair<const std::string, std::string>& entry : change) {
    json->Key(entry.first).String(entry.second);
  }
  json->EndObject();
}

const char* OutcomeName(TrialResult::Outcome outcome) {
  switch (outcome) {
    case TrialResult::Outcome::kMeasured:
      return "measured";
    case TrialResult::Outcome::kCapped:
      return "capped";
    case TrialResult::Outcome::kInvalid:
      return "invalid";
    case TrialResult::Outcome::kRejected:
      return "rejected";
    case TrialResult::Outcome::kRewritten:
      return "rewritten";
    case TrialResult::Outcome::kWrongResults:
      return "wrong-results";
    case TrialResult::Outcome::kMemory:
      return "memory";
    case TrialResult::Outcome::kFailed:
      return "failed";
    case TrialResult::Outcome::kCancelled:
      return "cancelled";
  }
  return "unknown";
}

std::string ChangeKey(const Settings& change) {
  std::string key;
  for (const std::pair<const std::string, std::string>& entry : change) {
    key += entry.first;
    key += '=';
    key += entry.second;
    key += '\n';
  }
  return key;
}

uint64_t DebtBytes(DB* db, int trigger) {
  uint64_t pending = 0;
  uint64_t memtables = 0;
  if (!db->GetIntProperty(DB::Properties::kEstimatePendingCompactionBytes,
                          &pending)) {
    pending = 0;
  }
  if (!db->GetIntProperty(DB::Properties::kCurSizeAllMemTables, &memtables)) {
    memtables = 0;
  }
  uint64_t debt = pending + memtables;
  const Options options = db->GetOptions(db->DefaultColumnFamily());
  if (options.compaction_style != kCompactionStyleLevel) {
    return debt;
  }
  ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(&meta);
  if (meta.levels.empty()) {
    return debt;
  }
  const LevelMetaData& l0 = meta.levels[0];
  const int files = static_cast<int>(l0.files.size());
  const bool hidden =
      files >= trigger && files < options.level0_file_num_compaction_trigger &&
      l0.size < options.max_bytes_for_level_base;
  if (hidden) {
    debt += l0.size;
    for (size_t level = 1; level < meta.levels.size(); ++level) {
      if (meta.levels[level].size > 0) {
        debt += meta.levels[level].size;
        break;
      }
    }
  }
  return debt;
}

IOStatus BranchSnapshot(FileSystem* fs, const std::string& snapshot,
                        const std::string& dir) {
  IOStatus io = fs->CreateDir(dir, IOOptions(), nullptr);
  std::vector<std::string> children;
  if (io.ok()) {
    io = fs->GetChildren(snapshot, IOOptions(), &children, nullptr);
  }
  for (size_t i = 0; io.ok() && i < children.size(); ++i) {
    const std::string& name = children[i];
    if (Skipped(name)) {
      continue;
    }
    const std::string source = snapshot + "/" + name;
    const std::string target = dir + "/" + name;
    if (Linked(name)) {
      io = fs->LinkFile(source, target, IOOptions(), nullptr);
      if (!io.IsNotSupported()) {
        continue;
      }
    }
    io = CopyFile(fs, source, Temperature::kUnknown, target,
                  Temperature::kUnknown, 0, false, nullptr, kCopyBufferBytes);
  }
  return io;
}

Status TrialOptions(DB* live, Options* options) {
  *options = live->GetOptions(live->DefaultColumnFamily());
  Options& o = *options;
  const BlockBasedTableOptions* table =
      o.table_factory == nullptr
          ? nullptr
          : o.table_factory->GetOptions<BlockBasedTableOptions>();
  if (table == nullptr) {
    return Status::NotSupported("trials need the block-based table format");
  }
  if (table->persistent_cache != nullptr) {
    return Status::NotSupported("trials cannot copy a persistent cache");
  }
  BlockBasedTableOptions copy = *table;
  Status s = CopyCache(table->block_cache, &copy.block_cache);
  if (s.ok()) {
    o.table_factory.reset(NewBlockBasedTableFactory(copy));
    s = CopyCache(o.row_cache, &o.row_cache);
  }
  if (s.ok()) {
    s = CopyCache(o.blob_cache, &o.blob_cache);
  }
  if (!s.ok()) {
    return s;
  }
  if (o.rate_limiter != nullptr) {
    o.rate_limiter.reset(NewGenericRateLimiter(
        o.rate_limiter->GetBytesPerSecond(), 100 * 1000, 10,
        ModeOf(o.rate_limiter.get())));
  }
  if (o.write_buffer_manager != nullptr) {
    // Without the live one's cache charging or stalling, which cannot be
    // read back.
    o.write_buffer_manager = std::make_shared<WriteBufferManager>(
        o.write_buffer_manager->buffer_size());
  }
  o.statistics = CreateDBStatistics();
  o.listeners.clear();
  o.sst_file_manager.reset();
  o.info_log.reset();
  o.wal_filter = nullptr;
  o.db_log_dir.clear();
  o.wal_dir.clear();
  o.db_paths.clear();
  o.cf_paths.clear();
  o.create_if_missing = false;
  o.create_missing_column_families = false;
  o.error_if_exists = false;
  o.avoid_flush_during_recovery = true;
  return Status::OK();
}

Status NewSnapshotTrialRunner(const TrialSetup& setup,
                              std::unique_ptr<TrialRunner>* runner) {
  runner->reset();
  if (setup.live == nullptr || setup.fs == nullptr || setup.dir.empty()) {
    return Status::InvalidArgument("trials need a database and a directory");
  }
  if (setup.time_cap < 1.0) {
    return Status::InvalidArgument("the trial time cap must be at least 1");
  }
  DBOptions db_options;
  db_options.env = setup.live->GetEnv();
  std::vector<std::string> families;
  Status s = DB::ListColumnFamilies(db_options, setup.snapshot, &families);
  if (s.ok() && families.size() != 1) {
    s = Status::NotSupported(
        "trials support only a database with the default column family alone");
  }
  Options probe;
  if (s.ok()) {
    s = TrialOptions(setup.live, &probe);
  }
  Settings current;
  if (s.ok()) {
    s = ReadSettings(setup.live, setup.live->DefaultColumnFamily(), &current);
  }
  if (!s.ok()) {
    return s;
  }
  runner->reset(new SnapshotTrialRunner(setup, std::move(current)));
  return Status::OK();
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
