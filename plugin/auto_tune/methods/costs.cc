#include <algorithm>
#include <functional>
#include <list>
#include <string_view>
#include <unordered_map>

#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

using C = Cost;

// The costs each group of the knob tree can act on. A group missing here
// acts on none the baseline measures; it is screened after the tagged ones.
const std::map<std::string, std::vector<Cost>>& Tags() {
  static const std::map<std::string, std::vector<Cost>> tags = {
      {"filters", {C::kWastedProbes}},
      {"read-triggered-compaction", {C::kWastedProbes}},
      {"data-block-hash-index", {C::kReadCpu}},
      {"row-cache", {C::kRowRereads}},
      {"block-cache", {C::kBlockRereads}},
      {"data-block-format", {C::kReadCpu, C::kScanReads}},
      {"index-format", {C::kReadCpu}},
      {"metadata-pinning", {C::kMetadataMisses}},
      {"partitioned-metadata", {C::kMetadataMisses}},
      {"readahead", {C::kScanReads}},
      {"compaction-threads", {C::kL0Stalls, C::kMemtableStalls, C::kDebt}},
      {"compaction-triggers", {C::kL0Stalls, C::kWastedProbes, C::kDebt}},
      {"level-shape", {C::kWastedProbes, C::kL0Stalls, C::kDebt}},
      {"compaction-style", {C::kWastedProbes, C::kL0Stalls, C::kDebt}},
      {"universal", {C::kWastedProbes, C::kL0Stalls, C::kDebt}},
      {"background-write-io", {C::kDebt}},
      {"compression",
       {C::kReadCpu, C::kL0Stalls, C::kMemtableStalls, C::kDebt}},
      {"memtable-size", {C::kMemtableStalls}},
      {"write-stalls", {C::kL0Stalls, C::kMemtableStalls, C::kDebt}},
      {"wal", {C::kWrites}},
      {"memtable-type", {C::kWrites}},
      {"in-place-updates", {C::kWrites}},
  };
  return tags;
}

bool IsStall(Cost cost) {
  return cost == C::kL0Stalls || cost == C::kMemtableStalls;
}

// The part of a stall or debt cost a group acts on. Stalls: compaction
// threads the L0 stalls by how busy the compaction slots were and the
// memtable stalls by how busy the flush slots were; compression the
// compaction CPU share of both; the memtable size the memtable stalls; every
// other group the L0 stalls. Debt: compression its compaction CPU share;
// every other group all of it, since with debt pending compactions can fill
// every slot, and the shape and trigger groups change how much there is.
double Weighted(const std::string& group, Cost cost, const Costs& costs) {
  const double nanos = costs.nanos[static_cast<size_t>(cost)];
  if (cost == C::kDebt) {
    return group == "compression" ? nanos * costs.compaction_cpu : nanos;
  }
  if (!IsStall(cost)) {
    return nanos;
  }
  const bool l0 = cost == C::kL0Stalls;
  if (group == "compaction-threads") {
    return nanos * (l0 ? costs.compaction_busy : costs.flush_busy);
  }
  if (group == "compression") {
    return nanos * costs.compaction_cpu;
  }
  if (group == "memtable-size") {
    return l0 ? 0.0 : nanos;
  }
  return l0 ? nanos : 0.0;
}

// Misses per access of an LRU cache of `slots` keys over `keys`.
double MissShare(const std::vector<std::string>& keys, uint64_t slots) {
  if (keys.empty()) {
    return 0.0;
  }
  if (slots == 0) {
    return 1.0;
  }
  using Order = std::list<std::string_view>;
  Order order;
  std::unordered_map<std::string_view, Order::iterator> where;
  where.reserve(std::min<uint64_t>(slots, keys.size()) + 1);
  uint64_t misses = 0;
  for (const std::string& key : keys) {
    const std::string_view view(key);
    const std::unordered_map<std::string_view, Order::iterator>::iterator
        found = where.find(view);
    if (found != where.end()) {
      order.splice(order.begin(), order, found->second);
      continue;
    }
    ++misses;
    order.push_front(view);
    where.emplace(view, order.begin());
    if (where.size() > slots) {
      where.erase(order.back());
      order.pop_back();
    }
  }
  return static_cast<double>(misses) / static_cast<double>(keys.size());
}

}  // namespace

const char* CostName(Cost cost) {
  switch (cost) {
    case C::kWastedProbes:
      return "wasted_probes";
    case C::kBlockRereads:
      return "block_rereads";
    case C::kRowRereads:
      return "row_rereads";
    case C::kScanReads:
      return "scan_reads";
    case C::kReadCpu:
      return "read_cpu";
    case C::kMetadataMisses:
      return "metadata_misses";
    case C::kL0Stalls:
      return "l0_stalls";
    case C::kMemtableStalls:
      return "memtable_stalls";
    case C::kWrites:
      return "writes";
    case C::kDebt:
      return "debt";
  }
  return "unknown";
}

CacheGain MeasureCacheGain(const std::vector<std::string>& keys,
                           uint64_t block_slots, uint64_t row_slots,
                           double grown) {
  CacheGain gain;
  gain.grown = grown;
  const double now = MissShare(keys, block_slots);
  if (now <= 0.0) {
    return gain;
  }
  const double block = MissShare(
      keys, static_cast<uint64_t>(static_cast<double>(block_slots) * grown));
  gain.block = std::max(0.0, (now - block) / now);
  if (row_slots > 0) {
    const double row = MissShare(
        keys, static_cast<uint64_t>(static_cast<double>(row_slots) * grown));
    gain.row = std::max(0.0, (now - row) / now);
  }
  return gain;
}

Costs MeasureCosts(const TrialResult& baseline, const CacheGain& gain,
                   double repay_nanos, int compaction_slots, int flush_slots) {
  Costs costs;
  const TrialResult::Counters& c = baseline.counters;
  const ReplayResult& replay = baseline.replay;
  const double replayed = static_cast<double>(replay.nanos);
  if (replayed <= 0.0) {
    return costs;
  }
  const double repay = std::max(0.0, repay_nanos);
  costs.whole = replayed + repay;
  const double get = static_cast<double>(replay.read_nanos);
  const double seek = static_cast<double>(replay.scan_nanos);
  const double write = static_cast<double>(replay.write_nanos);
  const double reads = static_cast<double>(c.block_reads);
  const double read_nanos = static_cast<double>(c.block_read_micros) * 1e3;
  const double per_read = reads > 0.0 ? read_nanos / reads : 0.0;
  const double point = get + seek > 0.0 ? get / (get + seek) : 0.0;
  const double point_reads = reads * point;
  const double accesses =
      static_cast<double>(c.data_block_hits) * point + point_reads;
  const double miss = accesses > 0.0 ? point_reads / accesses : 0.0;
  const double cpu = std::max(0.0, get + seek - read_nanos);
  const double cpu_per_access =
      cpu / std::max(1.0, accesses + static_cast<double>(c.memtable_hits));
  const double wasted =
      c.bloom_useful > 0
          ? static_cast<double>(c.bloom_positive) -
                static_cast<double>(c.bloom_true_positive)
          : std::max(0.0, accesses - static_cast<double>(c.file_hits));
  const double stall =
      std::min(static_cast<double>(baseline.stall_micros) * 1e3, write);
  const double timed = static_cast<double>(c.l0_stall_nanos) +
                       static_cast<double>(c.memtable_stall_nanos);
  const double l0_share =
      timed > 0.0 ? static_cast<double>(c.l0_stall_nanos) / timed : 1.0;

  const std::function<void(Cost, double)> set = [&costs](Cost cost,
                                                        double nanos) {
    costs.nanos[static_cast<size_t>(cost)] = std::max(0.0, nanos);
  };
  set(C::kWastedProbes, wasted * (miss * per_read + cpu_per_access));
  set(C::kBlockRereads, point_reads * per_read * gain.block);
  set(C::kRowRereads, point_reads * per_read * gain.row);
  set(C::kScanReads, read_nanos - point_reads * per_read);
  set(C::kReadCpu, cpu);
  set(C::kMetadataMisses,
      static_cast<double>(c.index_filter_misses) * per_read);
  set(C::kL0Stalls, stall * l0_share);
  set(C::kMemtableStalls, stall * (1.0 - l0_share));
  set(C::kWrites, write - stall);
  set(C::kDebt, repay);

  const double compaction = static_cast<double>(c.compaction_micros) * 1e3;
  costs.compaction_busy = std::min(
      1.0, compaction / (replayed * std::max(1, compaction_slots)));
  costs.flush_busy =
      std::min(1.0, static_cast<double>(c.flush_micros) * 1e3 /
                        (replayed * std::max(1, flush_slots)));
  costs.compaction_cpu =
      compaction > 0.0
          ? std::min(1.0,
                     static_cast<double>(c.compaction_cpu_micros) * 1e3 /
                         compaction)
          : 0.0;
  return costs;
}

std::map<std::string, GroupCost> GroupCosts(const Space& space,
                                            const Costs& costs) {
  std::map<std::string, GroupCost> out;
  for (const Dimension& dimension : space.dimensions) {
    const std::string group = ScreeningGroup(*dimension.knob);
    if (out.count(group) > 0) {
      continue;
    }
    GroupCost& cost = out[group];
    const std::map<std::string, std::vector<Cost>>::const_iterator found =
        Tags().find(group);
    if (found == Tags().end() || costs.whole <= 0.0) {
      continue;
    }
    cost.tagged = true;
    double sum = 0.0;
    double top = -1.0;
    for (Cost tag : found->second) {
      sum += costs.nanos[static_cast<size_t>(tag)];
      const double weighted = Weighted(group, tag, costs);
      if (weighted > top) {
        top = weighted;
        cost.primary = tag;
      }
    }
    cost.share = std::min(sum / costs.whole, 0.999);
    cost.cap = 1.0 / (1.0 - cost.share);
    cost.rank = top / costs.whole;
  }
  return out;
}

void WriteCostsJson(const CacheGain& gain, const Costs& costs,
                    const std::map<std::string, GroupCost>& groups,
                    JsonWriter* json) {
  json->BeginObject();
  json->Key("cache_gain")
      .BeginObject()
      .Key("grown")
      .Double(gain.grown)
      .Key("block")
      .Double(gain.block)
      .Key("row")
      .Double(gain.row)
      .EndObject();
  json->Key("shares").BeginObject();
  for (size_t i = 0; i < kCosts; ++i) {
    const Cost cost = static_cast<Cost>(i);
    json->Key(CostName(cost)).Double(costs.share(cost));
  }
  json->EndObject();
  json->Key("compaction_busy").Double(costs.compaction_busy);
  json->Key("flush_busy").Double(costs.flush_busy);
  json->Key("compaction_cpu").Double(costs.compaction_cpu);
  json->Key("groups").BeginObject();
  for (const std::pair<const std::string, GroupCost>& entry : groups) {
    json->Key(entry.first).BeginObject().Key("tagged").Bool(
        entry.second.tagged);
    if (entry.second.tagged) {
      json->Key("share")
          .Double(entry.second.share)
          .Key("cap")
          .Double(entry.second.cap)
          .Key("rank")
          .Double(entry.second.rank)
          .Key("primary")
          .String(CostName(entry.second.primary));
    }
    json->EndObject();
  }
  json->EndObject();
  json->EndObject();
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
