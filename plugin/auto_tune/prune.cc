#include "plugin/auto_tune/prune.h"

#include <set>

#include "plugin/auto_tune/json.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr char kFilterPolicy[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.filter_policy";
constexpr char kPrefixExtractor[] = "ColumnFamilyOptions.prefix_extractor";
constexpr char kCompactionStyle[] =
    "AdvancedColumnFamilyOptions.compaction_style";

double Share(uint64_t part, uint64_t whole) {
  return whole == 0 ? 0.0
                    : static_cast<double>(part) / static_cast<double>(whole);
}

class Tree {
 public:
  Tree(const Settings& current, const WindowShape& shape,
       const Machine& machine, double share)
      : current_(current), shape_(shape), machine_(machine), share_(share) {
    const std::array<uint64_t, Profile::kKinds>& c = shape.counts;
    for (uint64_t count : c) {
      operations_ += count;
    }
    writes_ = c[Profile::kPut] + c[Profile::kDelete] +
              c[Profile::kSingleDelete] + c[Profile::kMerge] +
              c[Profile::kDeleteRange];
    nanos_ = shape.read_nanos + shape.scan_nanos + shape.write_nanos;
  }

  bool Writes() const { return Share(writes_, operations_) >= share_; }

  bool Debt() const { return shape_.pending_compaction_bytes > 0; }

  // Empty when the branch is active, else why not.
  std::string Branch(const std::string& branch) const {
    const std::array<uint64_t, Profile::kKinds>& c = shape_.counts;
    if (branch == "point-lookups") {
      return Time(shape_.read_nanos, "point lookups");
    }
    if (branch == "scans") {
      return Time(shape_.scan_nanos, "iterators");
    }
    if (branch == "all-reads") {
      return Time(shape_.read_nanos + shape_.scan_nanos, "reads");
    }
    if (branch == "writes") {
      return Ops(writes_, "writes");
    }
    if (branch == "updates") {
      return Ops(c[Profile::kPut], "puts");
    }
    if (branch == "deletes") {
      return Ops(c[Profile::kDelete] + c[Profile::kSingleDelete] +
                     c[Profile::kDeleteRange],
                 "deletes");
    }
    if (branch == "merges") {
      return Ops(c[Profile::kMerge], "merges");
    }
    if (branch == "compaction" || branch == "compression") {
      return Writes() || Debt() ? ""
                                : "the window neither writes nor starts with "
                                  "compaction debt";
    }
    if (branch == "conditional" || branch.empty()) {
      return "";
    }
    if (branch == "no-runtime-effect") {
      return "no effect while the database runs";
    }
    return "unknown branch " + branch;
  }

  // Empty when the group's own condition holds, else why not.
  std::string Group(const std::string& branch, const std::string& group) const {
    if (group == "memtable-filters" || group == "memtable-scan-flush") {
      return Writes() ? "" : Ops(writes_, "writes");
    }
    if (group == "range-deletes") {
      return Ops(shape_.counts[Profile::kDeleteRange], "range deletes");
    }
    if (branch != "conditional") {
      return "";
    }
    if (group == "huge-pages") {
      return machine_.huge_pages > 0 ? "" : "no huge pages are reserved";
    }
    if (group == "fifo") {
      const Settings::const_iterator style = current_.find(kCompactionStyle);
      return style != current_.end() &&
                     style->second == "kCompactionStyleFIFO"
                 ? ""
                 : "FIFO compaction is not in use";
    }
    if (group == "long-phase") {
      return "acts over hours, which a window cannot show";
    }
    if (group == "off-peak") {
      return "acts only in an off-peak window, which a window cannot show";
    }
    if (group == "client-contention") {
      return "a trial replays on one thread, so it cannot show contention";
    }
    if (group == "tiering") {
      return "trials do not model tiered storage";
    }
    return "the condition of group " + group + " is not checked";
  }

 private:
  std::string Time(uint64_t nanos, const char* what) const {
    return Share(nanos, nanos_) >= share_
               ? ""
               : std::string(what) + " take less than the prune share of the "
                                     "baseline's time";
  }

  std::string Ops(uint64_t count, const char* what) const {
    return Share(count, operations_) >= share_
               ? ""
               : std::string(what) + " are less than the prune share of the "
                                     "window's operations";
  }

  const Settings& current_;
  const WindowShape& shape_;
  const Machine& machine_;
  const double share_;
  uint64_t operations_ = 0;
  uint64_t writes_ = 0;
  uint64_t nanos_ = 0;
};

}  // namespace

void Pruning::WriteJson(JsonWriter* json) const {
  json->BeginObject();
  json->Key("kept").Uint(kept.size());
  json->Key("branches").BeginObject();
  for (const std::pair<const std::string, bool>& branch : branches) {
    json->Key(branch.first.empty() ? "none" : branch.first).Bool(branch.second);
  }
  json->EndObject();
  json->Key("dropped").BeginArray();
  for (const std::pair<std::string, std::string>& entry : dropped) {
    json->BeginObject()
        .Key("knob")
        .String(entry.first)
        .Key("why")
        .String(entry.second)
        .EndObject();
  }
  json->EndArray();
  json->EndObject();
}

Pruning Prune(const Settings& current, const WindowShape& shape,
              const Machine& machine, double share) {
  const Tree tree(current, shape, machine, share);
  Pruning pruning;
  std::vector<const KnobInfo*> candidates;
  std::set<std::string> kept;
  for (const KnobInfo& knob : KnobTable()) {
    if (!knob.live()) {
      continue;
    }
    std::string why = tree.Branch(knob.branch);
    pruning.branches[knob.branch] = why.empty();
    if (why.empty()) {
      why = tree.Group(knob.branch, knob.group);
    }
    if (why.empty() && knob.name == kFilterPolicy) {
      why = "the filter is never removed or replaced; its bits per key are "
            "tuned";
    }
    if (why.empty() && knob.name.rfind(kPrefixExtractor, 0) == 0 &&
        shape.prefix_iterators > 0) {
      why = "iterators of the window read in prefix mode, so another prefix "
            "extractor could change what they return";
    }
    if (why.empty()) {
      candidates.push_back(&knob);
      kept.insert(knob.name);
    } else {
      pruning.dropped.emplace_back(knob.name, why);
    }
  }
  for (const KnobInfo* knob : candidates) {
    std::string why;
    for (const std::vector<KnobCondition>* conditions :
         {&knob->needs, &knob->opened_by}) {
      for (const KnobCondition& condition : *conditions) {
        if (why.empty() && !Holds(condition, current) &&
            kept.count(condition.knob) == 0) {
          why = "needs " + Describe(condition);
        }
      }
    }
    if (why.empty()) {
      pruning.kept.push_back(knob);
    } else {
      pruning.dropped.emplace_back(knob->name, why);
    }
  }
  return pruning;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
