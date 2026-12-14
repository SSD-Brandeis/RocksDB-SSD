#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "plugin/auto_tune/knobs.h"
#include "plugin/auto_tune/settings.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

class JsonWriter;

enum class Severity : uint8_t { kWarning, kError };

struct Issue {
  std::string code;
  Severity severity;
  Provenance provenance;
  std::vector<std::string> knobs;
  std::string message;
  // The RocksDB source or header line the rule comes from.
  std::string ref;
};

// The machine the database runs on. Zero cores or memory and a negative
// open-file limit or huge-page count mean unknown; rules on an unknown
// quantity are skipped.
struct Machine {
  uint32_t cores;
  uint64_t memory_bytes;
  int64_t open_files_limit;
  int64_t huge_pages;

  // Cores, physical memory, the open-file limit and (on Linux) the reserved
  // huge pages of this machine.
  static Machine Detect();
};

struct ValidationPolicy {
  // Rules and bounds stated only in RocksDB's documentation warn instead of
  // failing (the documentation can be out of date).
  bool relax_doc;
};

// Checks a change to a database whose knobs hold `current` (ReadSettings):
// that every changed knob is live and its value valid, that RocksDB will
// neither refuse nor rewrite the result, that the result fits the machine,
// and the tuner's own policy (the filter is never removed). A rule is checked
// only when the change touches one of its knobs: the current configuration is
// the application's.
std::vector<Issue> Validate(const Settings& current, const Settings& change,
                            const Machine& machine,
                            const ValidationPolicy& policy);

// What the memory-exceeds-budget rule counts for a database holding
// `settings`: write_buffer_size * max_write_buffer_number plus the block and
// row cache capacities. Zero if one of them cannot be read.
uint64_t MemoryBudget(const Settings& settings);

// No issue is an error.
bool Runnable(const std::vector<Issue>& issues);

void WriteIssuesJson(const std::vector<Issue>& issues, JsonWriter* json);

// The codes of every rule Validate() applies, besides the catalog checks.
std::vector<std::string> RuleCodes();

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
