#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Random64;

namespace auto_tune {

class JsonWriter;

// What a tuning optimizes, and what a winner must not break.
struct Objective {
  // A winner's throughput beats the current options' by at least this share.
  double min_improvement = 0.05;
  // A winner's share of time in write stalls exceeds the current options' by
  // at most this.
  double stall_slack = 0.01;
  // The rate, in bytes per second, at which compaction debt is repaid
  // (AutoTuneOptions::count_debt). Zero scores raw throughput.
  double debt_rate = 0.0;

  // Higher is better; zero for a trial that was not measured. The trial's
  // operations over its replay time plus RepayNanos, which counts at most
  // half the replay time in its favour.
  double Score(const TrialResult& trial) const;
  // The time repaying the debt the trial added would take (negative when it
  // repaid debt); zero when debt is not counted.
  double RepayNanos(const TrialResult& trial) const;
  // Whether `trial` may replace the options `baseline` measured.
  bool Beats(const TrialResult& trial, const TrialResult& baseline) const;
  // The same over repeated trials of each: every trial of the candidate
  // replayed to the end, the geometric mean of its scores beats the
  // baseline's by min_improvement, and its mean stall share is within
  // stall_slack of the baseline's.
  bool Beats(const std::vector<const TrialResult*>& trials,
             const std::vector<const TrialResult*>& baselines) const;
};

// The log of a trial's score: what the methods model. NaN when the trial did
// not replay; a capped trial counts with the rate it reached.
double Response(const Objective& objective, const TrialResult& trial);

// Time of the baseline trial that some knob group could remove, by kind.
enum class Cost : uint8_t {
  // Data blocks point reads touched in files that do not hold the key.
  kWastedProbes,
  // Block reads a block cache, or a row cache, `CacheGain::grown` times its
  // size would serve.
  kBlockRereads,
  kRowRereads,
  // Block reads of iterators.
  kScanReads,
  // Searching and decoding blocks: read time outside block reads.
  kReadCpu,
  // Index and filter blocks read because the block cache missed them.
  kMetadataMisses,
  // Write stalls by cause: L0 files or pending compaction bytes, memtables.
  kL0Stalls,
  kMemtableStalls,
  // Write time outside stalls.
  kWrites,
  // The time to repay the compaction debt the baseline trial added, as
  // Objective::RepayNanos counts it.
  kDebt,
};
constexpr size_t kCosts = 10;
const char* CostName(Cost cost);

// What a larger cache would serve, estimated by replaying the keys of the
// window's point reads through LRU caches. A key stands for its own block,
// as it does when the hot keys are spread over the key space; with locality
// the block cache gain is underestimated.
struct CacheGain {
  // How many times larger the caches are taken to grow.
  double grown = 4.0;
  // The share of the current block cache's misses that a block cache, and
  // a row cache, `grown` times the current size would serve. Zero for a row
  // cache that is not open: it cannot be opened live.
  double block = 0.0;
  double row = 0.0;
};

// `keys` in the order the window read them; `block_slots` the blocks the
// block cache holds, `row_slots` the entries the row cache holds (zero:
// none).
CacheGain MeasureCacheGain(const std::vector<std::string>& keys,
                           uint64_t block_slots, uint64_t row_slots,
                           double grown);

struct Costs {
  std::array<double, kCosts> nanos{};
  // The baseline trial's replay time plus the time to repay the debt it
  // added: the time its score counts.
  double whole = 0.0;
  // Shares of the replay the compaction and flush slots were busy, and the
  // CPU share of compaction time.
  double compaction_busy = 0.0;
  double flush_busy = 0.0;
  double compaction_cpu = 0.0;

  double share(Cost cost) const {
    return whole > 0.0 ? nanos[static_cast<size_t>(cost)] / whole : 0.0;
  }
};

// `repay_nanos` is Objective::RepayNanos of the baseline; a baseline that
// repaid debt adds no cost.
Costs MeasureCosts(const TrialResult& baseline, const CacheGain& gain,
                   double repay_nanos, int compaction_slots, int flush_slots);

// A group's bound from the costs it can act on (the knob tree's groups are
// tagged in costs.cc).
struct GroupCost {
  bool tagged = false;
  // The share of the baseline's time in the costs it can act on, and
  // Amdahl's bound on its speed-up, 1 / (1 - share).
  double share = 0.0;
  double cap = 1.0;
  // Its largest single cost, stall and debt costs weighted by how much of
  // the resource behind them the group acts on: the order of screening.
  double rank = 0.0;
  // The cost its rank comes from.
  Cost primary = Cost::kWrites;
};

// By group (ScreeningGroup) of `space`.
std::map<std::string, GroupCost> GroupCosts(const Space& space,
                                            const Costs& costs);

void WriteCostsJson(const CacheGain& gain, const Costs& costs,
                    const std::map<std::string, GroupCost>& groups,
                    JsonWriter* json);

struct MethodContext {
  // The candidate knobs, as dimensions.
  const Space* space = nullptr;
  TrialRunner* trials = nullptr;
  const Objective* objective = nullptr;
  Machine machine{};
  ValidationPolicy policy{};
  // Trials the method may run; the runner's own budget also stops it.
  uint64_t budget = 0;
  uint64_t seed = 0;
  // The trial of the current options, run before any method.
  const TrialResult* baseline = nullptr;
  // JSON of the window's profile and of the tree its snapshot holds, for
  // methods that describe the window to someone (the "callback" selector).
  std::string profile;
  std::string tree;
  AutoTuneKnobRanker* ranker = nullptr;
  // GroupRelevance of the space; group_screening screens the groups in its
  // order when it is set, else in a random order.
  const std::map<std::string, double>* relevance = nullptr;
  // GroupCosts of the space. When set, group_screening screens the tagged
  // groups by rank, halving the rank of the groups whose primary cost
  // belongs to a group already screened without a gain of min_improvement;
  // it skips those whose cap is below 1 + min_improvement and screens the
  // untagged ones last. It stops once the best move's gain reaches the cap
  // of every tagged group left, and before the untagged ones once any move
  // gained.
  const std::map<std::string, GroupCost>* costs = nullptr;
};

// Runs a method's trials and stops it at its budget.
class MethodTrials {
 public:
  explicit MethodTrials(const MethodContext& context) : context_(context) {}

  // Runs `change` (see TrialRunner::Run). An empty change is the baseline.
  // Incomplete once the method's budget or the runner's is spent.
  Status Run(const Settings& change, const TrialResult** result);
  // Trials of this method that replayed.
  uint64_t used() const { return used_; }
  bool spent() const {
    return used_ >= context_.budget || context_.trials->remaining() == 0;
  }

 private:
  const MethodContext& context_;
  uint64_t used_ = 0;
};

struct RankedKnob {
  std::string knob;
  double importance = 0.0;
  // +1 when raising the knob helps, -1 when lowering it does, 0 unknown.
  int direction = 0;
};

// Ranks the candidate knobs by how much they matter for the window, running
// trials if it needs them.
class KnobSelector {
 public:
  virtual ~KnobSelector() = default;
  virtual const char* Name() const = 0;
  virtual Status Select(const MethodContext& context,
                        std::vector<RankedKnob>* ranked) = 0;
  // Whether its order says which knobs matter, so the tuner gets only the
  // first AutoTuneOptions::top_knobs.
  virtual bool Ranks() const { return true; }
};

// Searches the selected knobs for better options by running trials. The
// trials it and the selector ran are in context.trials->results().
class Tuner {
 public:
  virtual ~Tuner() = default;
  virtual const char* Name() const = 0;
  virtual Status Tune(const MethodContext& context) = 0;
};

// Built in:
//   all                       every candidate, in the space's order; no trials
//   random                    the candidates in a random order; no trials
//   group_screening           each knob group moved up, then down; the groups
//                             that change the score split knob by knob, both
//                             directions
//   plackett_burman           a Plackett-Burman design of each knob at its
//                             current value and one move; knobs share columns
//                             when the budget has fewer runs than knobs
//   plackett_burman_foldover  the same with its foldover (twice the runs)
//   lasso                     a Latin hypercube sample, ranked by the lasso's
//                             coefficients (lambda by cross-validation)
//   morris                    Morris elementary effects on spread-out
//                             trajectories; knobs share factors by group
//                             when the budget is short
//   sequential_bifurcation    groups of knobs moved together, split in half
//                             while their summed effect matters
//   random_forest             a Latin hypercube sample, ranked by a random
//                             forest's permutation importance
//   fanova                    a Latin hypercube sample, ranked by the main
//                             effects of a random forest fitted to it
//   callback                  AutoTuneOptions::knob_ranker ranks them
Status NewKnobSelector(const std::string& name,
                       std::unique_ptr<KnobSelector>* selector);
// Built in: "random" (random search), "gp_bo" (Bayesian optimization with a
// Gaussian process and expected improvement).
Status NewTuner(const std::string& name, std::unique_ptr<Tuner>* tuner);

// One file each under selectors/ and tuners/; registry.cc maps the names.
std::unique_ptr<KnobSelector> NewAllSelector();
std::unique_ptr<KnobSelector> NewGroupScreening();
std::unique_ptr<KnobSelector> NewPlackettBurman(bool foldover);
std::unique_ptr<KnobSelector> NewLassoSelector();
std::unique_ptr<KnobSelector> NewMorrisSelector();
std::unique_ptr<KnobSelector> NewSequentialBifurcation();
std::unique_ptr<KnobSelector> NewRandomForestSelector();
std::unique_ptr<KnobSelector> NewFanovaSelector();
std::unique_ptr<KnobSelector> NewRandomSelector();
std::unique_ptr<KnobSelector> NewCallbackSelector();
// Screens the knobs with `screen` on half the budget, then has `ranker` rank,
// on the rest, only the knobs the screen found to matter (importance above
// zero), or all of them when it found none (AutoTuneOptions::screen).
std::unique_ptr<KnobSelector> NewScreenedSelector(
    std::unique_ptr<KnobSelector> screen, std::unique_ptr<KnobSelector> ranker);
std::unique_ptr<Tuner> NewRandomTuner();
std::unique_ptr<Tuner> NewGpBoTuner();

// The share of the baseline's time, its replay plus Objective::RepayNanos,
// each knob group of `space` can act on, by group (a knob without a group is
// its own). Point-lookup, scan and read groups get the time of those
// requests. Write groups get the write time not stalled by L0 or pending
// compaction bytes. Compaction and compression groups, and the write-stall
// limits, get only what compaction lags by: the stalls it caused and the time
// to repay the debt the window added. Other groups get zero. Stall time is
// split by the causes' stall counts.
std::map<std::string, double> GroupRelevance(const Space& space,
                                             const TrialResult& baseline,
                                             const Objective& objective);

// The group a knob is screened in: its knob tree group, or itself.
std::string ScreeningGroup(const KnobInfo& knob);

// Runs the change that sets the knobs in `values` (MoveChange). When
// validation refuses it, the knobs its errors name stay at their current
// values and it runs again. *kept is what ran; *result is nullptr when nothing
// was left to change.
Status RunMoves(const MethodContext& context, MethodTrials* trials,
                Settings values, const TrialResult** result, Settings* kept);

// The change at `u` (ChangeAt), the knobs its validation errors name drawn
// again until validation accepts it; empty when that fails 100 times or the
// change is empty.
Settings RepairedChange(const MethodContext& context, std::vector<double> u,
                        Random64* random);

// The direction that helps a number or a boolean from the effects (log
// scores against the baseline, NaN when unknown) of its up and down moves;
// 0 when neither is known or they are equal.
int Direction(double up, double down);

// Every dimension of `space` as a knob of importance zero, in its order.
std::vector<RankedKnob> Unranked(const Space& space);
// Most important first; equal ones keep their order.
void SortRanked(std::vector<RankedKnob>* ranked);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
