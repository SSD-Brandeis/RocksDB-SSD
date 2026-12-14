#pragma once

#include <map>
#include <string>

#include "plugin/auto_tune/knobs.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyHandle;
class DB;

namespace auto_tune {

// Knob values by the catalog's name, as text in RocksDB's option-string form.
// A factory is named by the catalog's choice (NewBloomFilterPolicy,
// HyperClockCacheOptions, nullptr) and its parameters are knobs of their own.
using Settings = std::map<std::string, std::string>;

// Reads every knob of KnobTable() that the column family holds now. Knobs the
// database cannot show (the parameters of a factory it does not use, the table
// options of a table factory that is not block-based) are left out.
Status ReadSettings(DB* db, ColumnFamilyHandle* column_family,
                    Settings* settings);

// Whether `settings` meet the condition; a knob missing from them meets none.
bool Holds(const KnobCondition& condition, const Settings& settings);
std::string Describe(const KnobCondition& condition);

// `current` with `change` on top.
Settings Merge(const Settings& current, const Settings& change);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
