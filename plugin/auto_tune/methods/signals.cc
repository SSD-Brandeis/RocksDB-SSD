#include <algorithm>

#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

struct Times {
  double point_reads = 0.0;
  double scans = 0.0;
  // Writes, without the stalls compaction caused.
  double writes = 0.0;
  // Stalls compaction caused, and the time to repay the debt added.
  double lag = 0.0;
  double whole = 0.0;
};

Times Split(const TrialResult& baseline, const Objective& objective) {
  const ReplayResult& replay = baseline.replay;
  const double write = static_cast<double>(replay.write_nanos);
  const double stall =
      std::min(static_cast<double>(baseline.stall_micros) * 1000.0, write);
  const double by_compaction =
      static_cast<double>(baseline.l0_stalls + baseline.pending_stalls);
  const double stalls =
      by_compaction + static_cast<double>(baseline.memtable_stalls);
  const double compaction_stall =
      stalls > 0.0 ? stall * by_compaction / stalls : 0.0;
  const double repay = std::max(objective.RepayNanos(baseline), 0.0);
  Times times;
  times.point_reads = static_cast<double>(replay.read_nanos);
  times.scans = static_cast<double>(replay.scan_nanos);
  times.writes = write - compaction_stall;
  times.lag = compaction_stall + repay;
  times.whole = static_cast<double>(replay.nanos) + repay;
  return times;
}

double Time(const Times& times, const KnobInfo& knob) {
  const std::string& branch = knob.branch;
  if (branch == "point-lookups") {
    return times.point_reads;
  }
  if (branch == "scans") {
    return times.scans;
  }
  if (branch == "all-reads") {
    return times.point_reads + times.scans;
  }
  if (branch == "compaction" || branch == "compression" ||
      knob.group == "write-stalls") {
    return times.lag;
  }
  if (branch == "writes" || branch == "updates" || branch == "deletes" ||
      branch == "merges") {
    return times.writes;
  }
  return 0.0;
}

}  // namespace

std::string ScreeningGroup(const KnobInfo& knob) {
  return knob.group.empty() ? knob.name : knob.group;
}

std::map<std::string, double> GroupRelevance(const Space& space,
                                             const TrialResult& baseline,
                                             const Objective& objective) {
  const Times times = Split(baseline, objective);
  std::map<std::string, double> relevance;
  for (const Dimension& dimension : space.dimensions) {
    const KnobInfo& knob = *dimension.knob;
    const double share =
        times.whole > 0.0 ? Time(times, knob) / times.whole : 0.0;
    double& group = relevance[ScreeningGroup(knob)];
    group = std::max(group, share);
  }
  return relevance;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
