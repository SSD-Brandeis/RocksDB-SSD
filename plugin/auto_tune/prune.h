#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "plugin/auto_tune/knobs.h"
#include "plugin/auto_tune/profile.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/validate.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

class JsonWriter;

// What the pruner reads about a window.
struct WindowShape {
  // The window's operations by kind, write batches counted per operation.
  std::array<uint64_t, Profile::kKinds> counts{};
  // Iterators whose results could change with the prefix extractor.
  uint64_t prefix_iterators = 0;
  // Time the baseline trial spent in point reads, iterator calls and writes.
  uint64_t read_nanos = 0;
  uint64_t scan_nanos = 0;
  uint64_t write_nanos = 0;
  // The snapshot's compaction debt.
  uint64_t pending_compaction_bytes = 0;
};

struct Pruning {
  std::vector<const KnobInfo*> kept;
  // Knobs dropped, and why.
  std::vector<std::pair<std::string, std::string>> dropped;
  // The knob tree's branches, and whether each is active.
  std::map<std::string, bool> branches;

  void WriteJson(JsonWriter* json) const;
};

// The live knobs that can act on the window (plans/knob-tree.txt): their
// branch of the knob tree is active (reads by their share of the time,
// writes by their share of the operations, at least `share`), their group's
// condition holds, and the choice they need or that opens them holds now or
// is a kept knob. Two of the tuner's own rules apply: the filter policy is
// never replaced (only its bits per key change), and the prefix extractor is
// left alone when an iterator of the window reads in prefix mode.
Pruning Prune(const Settings& current, const WindowShape& shape,
              const Machine& machine, double share);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
