#pragma once

#include <memory>

#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/auto_tune_db_impl.h"
#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/settings.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// The tuning AutoTuneDB::Open runs on each window: a baseline trial of the
// current options, pruning, the selector, the tuner, and the best trial
// applied to the live database when it beats the baseline. Fails on options
// out of range and on an unknown selector or tuner.
Status NewChainTuning(const AutoTuneOptions& options,
                      std::unique_ptr<Tuning>* tuning);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
