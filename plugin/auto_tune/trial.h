#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/memory.h"
#include "plugin/auto_tune/replay.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/file_system.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class DB;

namespace auto_tune {

class JsonWriter;

// One trial: the window's recording replayed on a branch of its snapshot,
// under the live database's options with a change on top.
struct TrialResult {
  enum class Outcome : uint8_t {
    // Replayed to the end.
    kMeasured,
    // Stopped at the time cap: slower than the baseline by more than the cap.
    kCapped,
    // Validation refused the change; nothing ran.
    kInvalid,
    // RocksDB refused a call of the change.
    kRejected,
    // RocksDB holds another value than the change asked for.
    kRewritten,
    // Reads found or missed other keys than the application's did.
    kWrongResults,
    // Stopped because the process came near its memory limit.
    kMemory,
    kFailed,
    kCancelled,
  };

  uint64_t id = 0;
  // A repeat of an earlier trial of the same change (TrialRunner::Repeat).
  bool repeat = false;
  Settings change;
  Outcome outcome = Outcome::kFailed;
  std::string error;
  std::vector<Issue> issues;
  ApplyResult apply;
  ReplayResult replay;
  uint64_t stall_micros = 0;
  uint64_t compaction_read_bytes = 0;
  uint64_t compaction_write_bytes = 0;
  uint64_t flush_write_bytes = 0;
  // Branching the snapshot and opening it, before the change.
  uint64_t open_nanos = 0;
  // The memory the process held before the replay and the most it held
  // during it (zero where unknown).
  uint64_t resident_bytes = 0;
  uint64_t peak_resident_bytes = 0;
  // The process's memory before the branch opened and after its database,
  // caches and options were released and free memory was returned
  // (ReleaseFreeMemory).
  ProcessMemory process_before;
  ProcessMemory process_after;
  // The branch's compaction debt (DebtBytes) when it opened, before the
  // change, and when the replay ended, both under the live database's
  // options: after the replay the change is put back first, so a change of
  // the level targets cannot redefine the debt. `debt_end_own_options` says
  // the change could not be put back and the end was measured under it.
  uint64_t debt_start_bytes = 0;
  uint64_t debt_end_bytes = 0;
  bool debt_end_own_options = false;
  // What the cost signals read (MeasureCosts), from the trial's statistics.
  struct Counters {
    // Blocks reads and iterators read from files, and the time it took.
    uint64_t block_reads = 0;
    uint64_t block_read_micros = 0;
    uint64_t data_block_hits = 0;
    uint64_t index_filter_misses = 0;
    uint64_t bloom_useful = 0;
    uint64_t bloom_positive = 0;
    uint64_t bloom_true_positive = 0;
    // Gets answered by the memtables, and by a file.
    uint64_t memtable_hits = 0;
    uint64_t file_hits = 0;
    uint64_t compaction_micros = 0;
    uint64_t compaction_cpu_micros = 0;
    uint64_t flush_micros = 0;
    // Time RocksDB held a write stall condition, by what caused it: too many
    // L0 files or pending compaction bytes, or full memtables.
    uint64_t l0_stall_nanos = 0;
    uint64_t memtable_stall_nanos = 0;
  } counters;
  // Write stall conditions RocksDB entered during the trial, by cause.
  uint64_t memtable_stalls = 0;
  uint64_t l0_stalls = 0;
  uint64_t pending_stalls = 0;

  bool measured() const {
    return outcome == Outcome::kMeasured || outcome == Outcome::kCapped;
  }
  // Operations per second of the replay; zero unless measured.
  double throughput() const;
  // Share of the replay's time the database stalled writes.
  double stall_share() const;
  void WriteJson(JsonWriter* json) const;
};

const char* OutcomeName(TrialResult::Outcome outcome);

// Writes a change as a JSON object of knob names to values.
void WriteChange(const Settings& change, JsonWriter* json);

// The text a change is remembered by: its knobs and values in order.
std::string ChangeKey(const Settings& change);

// Runs the trials of one tuning. A change is run once; asking for it again
// returns what it measured. The first trial is the baseline, the empty
// change; it sets the time cap of the others.
class TrialRunner {
 public:
  virtual ~TrialRunner() = default;

  // The knobs the live database holds; every change is on top of them.
  virtual const Settings& current() const = 0;

  // Runs `change` (with what RocksDB changes along with it, CompleteChange),
  // or finds it run, and points *result at what it measured. A change that
  // cannot run is a result with its outcome, not an error.
  // Returns Incomplete once the budget is spent and Aborted when cancelled;
  // *result is then nullptr.
  virtual Status Run(const Settings& change, const TrialResult** result) = 0;

  // Runs a change that ran before once more, as a trial of its own (to tell
  // a real gain from noise). Run still returns the first result. A change
  // that never ran, or did not replay, is Run instead.
  virtual Status Repeat(const Settings& change, const TrialResult** result) = 0;

  // Trials that may still replay.
  virtual uint64_t remaining() const = 0;

  // Every trial, in the order they ran.
  virtual std::vector<const TrialResult*> results() const = 0;
};

struct TrialSetup {
  // The live database: the options trials start from.
  DB* live = nullptr;
  std::shared_ptr<FileSystem> fs;
  // A checkpoint of the live database and the requests recorded after it.
  std::string snapshot;
  std::string recording;
  // Where the branches are made; deleted before each trial and after the
  // last.
  std::string dir;
  Machine machine{};
  ValidationPolicy policy{};
  // A trial stops once it has run this multiple of the baseline's time.
  // Writes stalled past it are woken by shutting the trial's database down.
  double time_cap = 1.25;
  // A trial stops once the process holds this much memory. Zero means no
  // limit.
  uint64_t memory_ceiling = 0;
  // No trial runs once, after a trial closed, the process holds more than
  // this above what it held before the first: memory a trial leaves behind
  // is the live database's loss. Run and Repeat then return Incomplete.
  // Zero means no limit.
  uint64_t kept_limit = 0;
  // Trials that replay, the baseline included. Changes refused before the
  // replay cost nothing.
  uint64_t budget = 0;
  const std::atomic<bool>* cancel = nullptr;
  // Called before each replay (e.g. to drop the page cache).
  std::function<void()> before_trial;
  // Called before each replay with the trial's id, change and repeat.
  std::function<void(const TrialResult&)> on_start;
  // Called with each new result.
  std::function<void(const TrialResult&)> on_trial;
};

// Trials on branches of a snapshot: SST and blob files hard-linked, the
// others copied. Each branch opens with the live database's options but its
// own block cache, row cache, rate limiter, write buffer manager and
// statistics, without the live database's listeners, SST file manager or
// paths. Only a database with the default column family alone is supported.
Status NewSnapshotTrialRunner(const TrialSetup& setup,
                              std::unique_ptr<TrialRunner>* runner);

// Makes `dir`, which must not exist, a branch of the checkpoint `snapshot`.
IOStatus BranchSnapshot(FileSystem* fs, const std::string& snapshot,
                        const std::string& dir);

// The work `db` has left on what was written to it: RocksDB's estimate of the
// bytes compactions still need to read, plus the unflushed memtables. With
// level compaction, L0 and the level below it are added when L0 holds at
// least `trigger` files and only a higher L0 compaction trigger keeps them out
// of RocksDB's estimate, so raising the trigger does not hide debt.
uint64_t DebtBytes(DB* db, int trigger);

// The options a trial opens with: the live database's, with objects of its
// own (see NewSnapshotTrialRunner).
Status TrialOptions(DB* live, Options* options);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
