#pragma once

#include <memory>

#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/auto_tune_db_impl.h"
#include "plugin/auto_tune/settings.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

class JsonWriter;

// The tuning AutoTuneDB::Open runs on each window: a baseline trial of the
// current options, pruning, the selector, the tuner, and the best trial
// applied to the live database when it beats the baseline. Fails on options
// out of range and on an unknown selector or tuner.
Status NewChainTuning(const AutoTuneOptions& options,
                      std::unique_ptr<Tuning>* tuning);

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
