#pragma once

#include <map>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "plugin/auto_tune/knobs.h"
#include "plugin/auto_tune/settings.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyHandle;
class DB;

namespace auto_tune {

class JsonWriter;

// The calls that move an open database from its knobs to the knobs with a
// change on top.
struct Change {
  // SetDBOptions.
  std::map<std::string, std::string> db_options;
  // SetOptions; struct fields as "{field=value;...}".
  std::map<std::string, std::string> cf_options;
  // SetOptions, packed into block_based_table_factory.
  std::map<std::string, std::string> table_options;
  // The block cache's own API. A tiered cache's capacity goes through
  // UpdateTieredCache.
  std::optional<uint64_t> block_cache_capacity;
  std::optional<uint64_t> block_cache_total_capacity;
  std::optional<bool> block_cache_strict_capacity_limit;
  std::optional<uint64_t> row_cache_capacity;
  std::optional<bool> row_cache_strict_capacity_limit;
  std::optional<int64_t> rate_bytes_per_sec;
  // Every knob the change moves, and the call that moves it.
  std::map<std::string, ApplyCall> knobs;

  bool empty() const { return knobs.empty(); }
  // The map SetOptions takes: cf_options with the table options packed in.
  std::unordered_map<std::string, std::string> SetOptionsMap() const;
  void WriteJson(JsonWriter* json) const;
};

// The calls for `change` on a database whose knobs hold `current`. Knobs whose
// value in `change` equals `current` are left out. Fails on a knob that is not
// live and on an object (filter policy, prefix extractor) whose parameters
// are not known.
Status RenderChange(const Settings& current, const Settings& change,
                    Change* rendered);

// The change as RocksDB will make it: `change` and what RocksDB changes with
// it. Every SetDBOptions call turns bytes_per_sync 0 into 1 MiB
// (db/db_impl/db_impl.cc:1824), so a change that makes that call while
// bytes_per_sync is 0 also sets it to 1 MiB.
Settings CompleteChange(const Settings& current, const Settings& change);

// The id SetOptions takes for the filter policy or prefix extractor
// ("filter_policy" or "prefix_extractor") that `settings` describe:
// RocksDB's own GetId() of the object built from them, or "nullptr".
Status ObjectId(const std::string& option, const Settings& settings,
                std::string* id);

struct ReadBack {
  enum class Verdict : uint8_t {
    // RocksDB holds the requested value.
    kHeld,
    // A special value was requested and RocksDB shows what it resolved to.
    kResolved,
    // RocksDB holds another value.
    kRewritten,
    // The value cannot be read back.
    kMissing,
  };
  std::string knob;
  std::string requested;
  std::string held;
  Verdict verdict;
};

struct ApplyResult {
  struct Call {
    std::string name;
    std::string arguments;
    Status status;
    uint64_t nanos;
    ~Call() { status.PermitUncheckedError(); }
  };
  std::vector<Call> calls;
  std::vector<ReadBack> knobs;
  // Knobs outside the change that RocksDB holds at another value than before
  // the calls; `requested` is the value before.
  std::vector<ReadBack> side_effects;
  uint64_t nanos = 0;

  // No knob was rewritten or lost, and no other knob moved.
  bool AllHeld() const;
  void WriteJson(JsonWriter* json) const;
};

// Makes the calls of `rendered` on the open database, then reads every knob of
// `change` back, and every other knob to find side effects. Returns the first failed call's status; a knob RocksDB holds
// at another value is reported in `result`, not as an error.
Status ApplyChange(DB* db, ColumnFamilyHandle* column_family,
                   const Settings& change, const Change& rendered,
                   ApplyResult* result);

const char* VerdictName(ReadBack::Verdict verdict);

// Applies `change` (completed, CompleteChange) to the live database, whose
// knobs hold `current`, and reads it back. If RocksDB refuses a call or holds
// another value, puts back what the change moved and fails. Writes "apply",
// "applied" and, after a failure, "revert", "revert_status" and
// "not_restored" (bytes_per_sync cannot return to 0 once SetDBOptions ran)
// into the open JSON object.
Status ApplyToLive(DB* live, const Settings& current, const Settings& change,
                   JsonWriter* json);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
