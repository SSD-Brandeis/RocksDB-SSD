#include <algorithm>
#include <chrono>
#include <cmath>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "plugin/auto_tune/auto_tune_test_util.h"
#include "plugin/auto_tune/chain.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/methods/math/design.h"
#include "plugin/auto_tune/methods/math/forest.h"
#include "plugin/auto_tune/methods/math/gp.h"
#include "plugin/auto_tune/methods/math/lasso.h"
#include "plugin/auto_tune/methods/methods.h"
#include "port/stack_trace.h"
#include "test_util/testharness.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

using test_util::Defaults;
using test_util::kBackgroundJobs;
using test_util::kBlockSize;
using test_util::kDelayedWriteRate;
using test_util::kBloomBits;
using test_util::kL0Trigger;
using test_util::kMaxBytesForLevelBase;
using test_util::kCacheIndexAndFilterBlocks;
using test_util::kPrefixExtractor;
using test_util::kPrepopulate;
using test_util::kPrefixLength;
using test_util::Knobs;
using test_util::kTargetFileSize;
using test_util::kWriteBufferSize;
using test_util::LiveKnobs;
using test_util::Measured;
using test_util::Number;
using test_util::SurfaceRunner;
using test_util::UnknownMachine;

namespace {

constexpr char kWriteBufferNumber[] =
    "AdvancedColumnFamilyOptions.max_write_buffer_number";
constexpr char kSubcompactions[] = "DBOptions.max_subcompactions";

uint64_t TimeSeed() {
  return static_cast<uint64_t>(
      std::chrono::steady_clock::now().time_since_epoch().count());
}

// Throughput that a larger Bloom filter raises and a larger data block
// lowers; nothing else matters.
double Planted(const Settings& settings) {
  return 1e5 * std::exp(0.25 * std::log2(Number(settings, kBloomBits) / 10.0) -
                        0.2 * std::log2(Number(settings, kBlockSize) / 4096.0));
}

std::vector<std::string> ScreenedKnobs() {
  return {kWriteBufferSize, kWriteBufferNumber, kBackgroundJobs,
          kSubcompactions,  kBloomBits,         kBlockSize,
          kL0Trigger,       kMaxBytesForLevelBase, kCacheIndexAndFilterBlocks,
          kPrepopulate,     kTargetFileSize};
}

// A method's context on `space` over `trials`, after the baseline trial.
struct Harness {
  Harness(const Space& space_in, SurfaceRunner* runner, uint64_t budget,
          uint64_t seed) {
    EXPECT_OK(runner->Run(Settings(), &baseline));
    context.space = &space_in;
    context.trials = runner;
    context.objective = &objective;
    context.machine = UnknownMachine();
    context.policy = ValidationPolicy{false};
    context.budget = budget;
    context.seed = seed;
    context.baseline = baseline;
  }

  Objective objective;
  const TrialResult* baseline = nullptr;
  MethodContext context;
};

const RankedKnob* Find(const std::vector<RankedKnob>& ranked,
                       const std::string& knob) {
  for (const RankedKnob& entry : ranked) {
    if (entry.knob == knob) {
      return &entry;
    }
  }
  return nullptr;
}

class FixedRanker : public AutoTuneKnobRanker {
 public:
  explicit FixedRanker(Status status) : status_(std::move(status)) {
    status_.PermitUncheckedError();
  }

  Status Rank(const std::string& request,
              std::vector<AutoTuneKnobRank>* ranked) override {
    request_ = request;
    *ranked = {{"DBOptions.no_such_knob", 9.0, 1},
               {kBlockSize, 0.8, -1},
               {kBloomBits, 0.5, 1},
               {kBlockSize, 0.1, 1}};
    return status_;
  }

  std::string request_;

 private:
  Status status_;
};

}  // namespace

TEST(DesignTest, PlackettBurmanColumnsAreBalancedAndOrthogonal) {
  const std::vector<size_t>& sizes = PlackettBurmanSizes();
  EXPECT_EQ(sizes, (std::vector<size_t>{4, 8, 12, 20, 24, 32, 44, 48, 60, 68,
                                        72, 80, 84}));
  for (size_t runs : sizes) {
    SCOPED_TRACE("runs=" + std::to_string(runs));
    const std::vector<std::vector<int>> rows = PlackettBurman(runs);
    ASSERT_EQ(rows.size(), runs);
    for (size_t a = 0; a + 1 < runs; ++a) {
      int sum = 0;
      for (const std::vector<int>& row : rows) {
        ASSERT_EQ(row.size(), runs - 1);
        sum += row[a];
      }
      EXPECT_EQ(sum, 0);
      for (size_t b = a + 1; b + 1 < runs; ++b) {
        int dot = 0;
        for (const std::vector<int>& row : rows) {
          dot += row[a] * row[b];
        }
        EXPECT_EQ(dot, 0);
      }
    }
    for (int level : rows.back()) {
      EXPECT_EQ(level, -1);
    }
  }
  const std::vector<int> published12 = {1, 1, -1, 1, 1, 1, -1, -1, -1, 1, -1};
  EXPECT_EQ(PlackettBurman(12)[0], published12);
  const std::vector<int> published24 = {1,  1,  1,  1, 1,  -1, 1, -1,
                                        1,  1,  -1, -1, 1, 1,  -1, -1,
                                        1,  -1, 1,  -1, -1, -1, -1};
  EXPECT_EQ(PlackettBurman(24)[0], published24);
  EXPECT_TRUE(PlackettBurman(16).empty());
}

TEST(DesignTest, LatinHypercubeHasOnePointPerSlice) {
  Random64 random(3);
  const std::vector<std::vector<double>> points = LatinHypercube(10, 4, &random);
  ASSERT_EQ(points.size(), 10u);
  for (size_t d = 0; d < 4; ++d) {
    std::set<int> slices;
    for (const std::vector<double>& point : points) {
      EXPECT_GE(point[d], 0.0);
      EXPECT_LT(point[d], 1.0);
      slices.insert(static_cast<int>(point[d] * 10));
    }
    EXPECT_EQ(slices.size(), 10u);
  }
}

TEST(DesignTest, WilsonLowerBound) {
  EXPECT_EQ(WilsonLowerBound(0, 0, 1.645), 0.0);
  EXPECT_NEAR(WilsonLowerBound(5, 5, 1.645), 0.6488, 1e-4);
  EXPECT_NEAR(WilsonLowerBound(3, 3, 1.645), 0.5257, 1e-4);
  EXPECT_LT(WilsonLowerBound(2, 3, 1.645), 0.5);
  EXPECT_EQ(WilsonLowerBound(0, 4, 1.645), 0.0);
}

TEST(GaussianProcessTest, GradientMatchesFiniteDifferences) {
  Random64 random(11);
  const std::vector<std::vector<double>> x = LatinHypercube(12, 3, &random);
  std::vector<double> y;
  for (const std::vector<double>& point : x) {
    y.push_back(std::sin(4.0 * point[0]) + point[1] * point[1]);
  }
  GaussianProcess model;
  ASSERT_OK(model.Fit(x, y, 1));
  const std::vector<double> theta = {0.3, std::log(0.4), std::log(0.7),
                                     std::log(1.5), std::log(0.01)};
  std::vector<double> gradient;
  const double value = model.LogLikelihood(theta, &gradient);
  ASSERT_TRUE(std::isfinite(value));
  ASSERT_EQ(gradient.size(), theta.size());
  for (size_t i = 0; i < theta.size(); ++i) {
    std::vector<double> up = theta;
    std::vector<double> down = theta;
    up[i] += 1e-5;
    down[i] -= 1e-5;
    const double numeric = (model.LogLikelihood(up, nullptr) -
                            model.LogLikelihood(down, nullptr)) /
                           2e-5;
    EXPECT_NEAR(gradient[i], numeric, 1e-4 * std::max(1.0, std::abs(numeric)))
        << "parameter " << i;
  }
}

TEST(GaussianProcessTest, FitsASmoothFunctionAndIgnoresAFlatAxis) {
  Random64 random(5);
  const std::vector<std::vector<double>> x = LatinHypercube(24, 2, &random);
  std::vector<double> y;
  for (const std::vector<double>& point : x) {
    y.push_back(std::sin(3.0 * point[0]));
  }
  GaussianProcess model;
  ASSERT_OK(model.Fit(x, y, 2));
  double squared = 0.0;
  for (int i = 0; i < 50; ++i) {
    const std::vector<double> point = {Unit(&random), Unit(&random)};
    double mean = 0.0;
    double sd = 0.0;
    model.Predict(point, &mean, &sd);
    squared += std::pow(mean - std::sin(3.0 * point[0]), 2);
    EXPECT_GE(sd, 0.0);
  }
  EXPECT_LT(std::sqrt(squared / 50.0), 0.05);
  EXPECT_GT(model.length_scales()[1], 3.0 * model.length_scales()[0]);
  double mean = 0.0;
  double sd = 0.0;
  model.Predict(x[0], &mean, &sd);
  EXPECT_NEAR(mean, y[0], 0.05);
  EXPECT_FALSE(model.Fit({}, {}, 1).ok());
}

TEST(GaussianProcessTest, ExpectedImprovement) {
  EXPECT_EQ(ExpectedImprovement(1.0, 0.0, 0.5, 0.0), 0.5);
  EXPECT_EQ(ExpectedImprovement(0.0, 0.0, 0.5, 0.0), 0.0);
  EXPECT_NEAR(ExpectedImprovement(0.0, 1.0, 0.0, 0.0), 0.398942, 1e-6);
  EXPECT_GT(ExpectedImprovement(0.0, 2.0, 0.0, 0.0),
            ExpectedImprovement(0.0, 1.0, 0.0, 0.0));
}

TEST(LassoTest, KeepsTheFeaturesThatMatter) {
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random64 random(seed);
  std::vector<std::vector<double>> x;
  std::vector<double> y;
  for (int i = 0; i < 60; ++i) {
    std::vector<double> row(8);
    for (double& v : row) {
      v = Unit(&random);
    }
    y.push_back(2.0 * row[0] - 1.0 * row[3] + 0.02 * Normal(&random));
    x.push_back(std::move(row));
  }
  const LassoFit fit = FitLasso(x, y, 5, seed);
  ASSERT_EQ(fit.coefficients.size(), 8u);
  EXPECT_GT(fit.coefficients[0], 0.4);
  EXPECT_LT(fit.coefficients[3], -0.2);
  for (size_t j : {1, 2, 4, 5, 6, 7}) {
    EXPECT_LT(std::abs(fit.coefficients[j]), 0.05) << j;
  }
  EXPECT_GT(fit.lambda, 0.0);
  const LassoFit flat = FitLasso(x, std::vector<double>(60, 1.0), 5, seed);
  for (double beta : flat.coefficients) {
    EXPECT_EQ(beta, 0.0);
  }
}

TEST(ForestTest, FitsAStepAndRanksItsColumn) {
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random64 random(seed);
  std::vector<std::vector<double>> x;
  std::vector<double> y;
  for (int i = 0; i < 60; ++i) {
    std::vector<double> row = {Unit(&random), Unit(&random), Unit(&random)};
    y.push_back((row[0] > 0.5 ? 1.0 : 0.0) + 0.01 * Normal(&random));
    x.push_back(std::move(row));
  }
  RandomForest forest;
  forest.Fit(x, y, ForestOptions(), seed);
  EXPECT_NEAR(forest.Predict({0.2, 0.5, 0.5}), 0.0, 0.25);
  EXPECT_NEAR(forest.Predict({0.8, 0.5, 0.5}), 1.0, 0.25);
  const std::vector<double> importance =
      PermutationImportance(x, y, ForestOptions(), 5, 3, seed);
  ASSERT_EQ(importance.size(), 3u);
  EXPECT_GT(importance[0], 0.5);
  EXPECT_LT(std::abs(importance[1]), 0.15);
  EXPECT_LT(std::abs(importance[2]), 0.15);
  const std::vector<std::vector<double>> background = {
      {0.5, 0.1, 0.9}, {0.5, 0.6, 0.3}, {0.5, 0.9, 0.5}};
  const std::vector<double> curve =
      PartialDependence(forest, background, 0, {0.1, 0.9});
  EXPECT_NEAR(curve[0], 0.0, 0.25);
  EXPECT_NEAR(curve[1], 1.0, 0.25);
  EXPECT_EQ(PermutationImportance(x, {}, ForestOptions(), 5, 3, seed),
            std::vector<double>(3, 0.0));
}

TEST(SpaceMovesTest, NumbersMoveFourfoldWithinTheirRange) {
  const Settings current = Defaults();
  const Space space =
      BuildSpace(Knobs({kWriteBufferSize, kBackgroundJobs, kBloomBits,
                        kCacheIndexAndFilterBlocks, kPrepopulate, kL0Trigger}),
                 current, UnknownMachine(), ValidationPolicy{false});
  std::map<std::string, std::vector<Move>> moves;
  for (const Dimension& dimension : space.dimensions) {
    moves[dimension.knob->name] = Moves(dimension, current);
  }
  ASSERT_EQ(moves[kWriteBufferSize].size(), 2u);
  EXPECT_EQ(moves[kWriteBufferSize][0].value, "268435456");
  EXPECT_EQ(moves[kWriteBufferSize][0].sign, 1);
  EXPECT_EQ(moves[kWriteBufferSize][1].value, "16777216");
  EXPECT_EQ(moves[kWriteBufferSize][1].sign, -1);
  ASSERT_EQ(moves[kBloomBits].size(), 2u);
  EXPECT_EQ(moves[kBloomBits][0].value, "40");
  EXPECT_EQ(moves[kBloomBits][1].value, "2.5");
  ASSERT_EQ(moves[kCacheIndexAndFilterBlocks].size(), 1u);
  EXPECT_EQ(moves[kCacheIndexAndFilterBlocks][0].value, "true");
  EXPECT_EQ(moves[kCacheIndexAndFilterBlocks][0].sign, 1);
  ASSERT_EQ(moves[kPrepopulate].size(), 2u);
  EXPECT_EQ(moves[kPrepopulate][0].value, "kFlushOnly");
  EXPECT_EQ(moves[kPrepopulate][0].sign, 0);
  EXPECT_EQ(moves[kPrepopulate][1].value, "kFlushAndCompaction");

  Settings top = current;
  top[kWriteBufferSize] = "1073741824";
  for (const Dimension& dimension : space.dimensions) {
    if (dimension.knob->name == kWriteBufferSize) {
      const std::vector<Move> at_top = Moves(dimension, top);
      ASSERT_EQ(at_top.size(), 1u);
      EXPECT_EQ(at_top[0].sign, -1);
    }
  }
}

TEST(SpaceMovesTest, PositionsAreWhereValuesComeFrom) {
  const Settings current = Defaults();
  const Space space = BuildSpace(LiveKnobs(), current, UnknownMachine(),
                                 ValidationPolicy{false});
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random64 random(seed);
  for (const Dimension& dimension : space.dimensions) {
    for (int i = 0; i < 5; ++i) {
      const std::string value = dimension.Value(Unit(&random));
      double u = -1.0;
      ASSERT_TRUE(dimension.Position(value, &u))
          << dimension.knob->name << "=" << value;
      EXPECT_GE(u, 0.0);
      EXPECT_LT(u, 1.0);
      EXPECT_TRUE(SameValue(*dimension.knob, dimension.Value(u), value))
          << dimension.knob->name << ": " << value << " -> " << u << " -> "
          << dimension.Value(u);
    }
  }
}

TEST(SpaceMovesTest, MoveChangeOpensFactoryParameters) {
  const Settings current = Defaults();
  const Space space =
      BuildSpace(Knobs({kPrefixExtractor, kPrefixLength, kWriteBufferSize}),
                 current, UnknownMachine(), ValidationPolicy{false});
  Settings change = MoveChange(
      space, current, Settings{{kPrefixExtractor, "NewFixedPrefixTransform"}});
  EXPECT_EQ(change.at(kPrefixExtractor), "NewFixedPrefixTransform");
  ASSERT_EQ(change.count(kPrefixLength), 1u);
  EXPECT_TRUE(Runnable(Validate(current, change, UnknownMachine(),
                                ValidationPolicy{false})));
  change = MoveChange(space, current,
                      Settings{{kPrefixLength, "8"}, {kWriteBufferSize, "67108864"}});
  EXPECT_TRUE(change.empty());
}

TEST(ObjectiveTest, AWinnerIsFasterAndStallsNoMore) {
  const Objective objective{0.05, 0.01};
  const TrialResult baseline = Measured(1e6, 0.0);
  EXPECT_TRUE(objective.Beats(Measured(1.06e6, 0.0), baseline));
  EXPECT_FALSE(objective.Beats(Measured(1.04e6, 0.0), baseline));
  EXPECT_TRUE(objective.Beats(Measured(1.06e6, 0.009), baseline));
  EXPECT_FALSE(objective.Beats(Measured(1.06e6, 0.02), baseline));
  TrialResult capped = Measured(2e6, 0.0);
  capped.outcome = TrialResult::Outcome::kCapped;
  EXPECT_FALSE(objective.Beats(capped, baseline));
  EXPECT_EQ(objective.Score(capped), 2e6);
  EXPECT_NEAR(Response(objective, capped), std::log(2e6), 1e-9);
  TrialResult failed;
  EXPECT_TRUE(std::isnan(Response(objective, failed)));
}

TEST(ObjectiveTest, RepeatedTrialsAreJudgedOnTheirGeometricMeans) {
  const Objective objective{0.05, 0.01};
  const TrialResult b1 = Measured(1.0e6, 0.0);
  const TrialResult b2 = Measured(1.1e6, 0.0);
  const TrialResult w1 = Measured(1.3e6, 0.0);
  const TrialResult w2 = Measured(1.0e6, 0.0);
  const TrialResult w3 = Measured(0.9e6, 0.0);
  EXPECT_TRUE(objective.Beats({&w1, &w2}, {&b1, &b2}));
  EXPECT_FALSE(objective.Beats({&w1, &w2, &w3}, {&b1, &b2}));
  TrialResult capped = Measured(2e6, 0.0);
  capped.outcome = TrialResult::Outcome::kCapped;
  EXPECT_FALSE(objective.Beats({&w1, &capped}, {&b1}));
  const TrialResult stalled = Measured(1.3e6, 0.05);
  EXPECT_FALSE(objective.Beats({&w1, &stalled}, {&b1}));
  EXPECT_FALSE(objective.Beats({}, {&b1}));
}

TEST(ObjectiveTest, DebtCountsAsTheTimeToRepayIt) {
  Objective objective{0.05, 0.01};
  TrialResult indebted = Measured(1e6, 0.0);
  indebted.debt_start_bytes = 1000;
  indebted.debt_end_bytes = 1000 + 100000000;
  EXPECT_EQ(objective.Score(indebted), 1e6);
  EXPECT_EQ(objective.RepayNanos(indebted), 0.0);

  objective.debt_rate = 1e8;
  EXPECT_NEAR(objective.RepayNanos(indebted), 1e9, 1.0);
  EXPECT_NEAR(objective.Score(indebted), 0.5e6, 1e-3);
  EXPECT_TRUE(objective.Beats(Measured(0.6e6, 0.0), indebted));
  EXPECT_FALSE(objective.Beats(indebted, Measured(0.6e6, 0.0)));

  TrialResult repaying = Measured(1e6, 0.0);
  repaying.debt_start_bytes = 100000000;
  repaying.debt_end_bytes = 80000000;
  EXPECT_NEAR(objective.Score(repaying), 1.25e6, 1e-3);
  repaying.debt_end_bytes = 0;
  EXPECT_NEAR(objective.Score(repaying), 2e6, 1e-3);

  TrialResult capped = indebted;
  capped.outcome = TrialResult::Outcome::kCapped;
  EXPECT_NEAR(Response(objective, capped), std::log(0.5e6), 1e-9);
  EXPECT_EQ(objective.Score(TrialResult()), 0.0);
}

TEST(SignalsTest, GroupsGetTheTimeTheyCanActOn) {
  const Space space = BuildSpace(
      Knobs({kBloomBits, kBlockSize, kWriteBufferSize, kBackgroundJobs,
             kL0Trigger, kDelayedWriteRate}),
      Defaults(), UnknownMachine(), ValidationPolicy{false});
  TrialResult baseline = Measured(1e6, 0.0);
  baseline.replay.read_nanos = 600000000;
  baseline.replay.write_nanos = 300000000;
  Objective objective{0.05, 0.01};
  std::map<std::string, double> relevance =
      GroupRelevance(space, baseline, objective);
  EXPECT_EQ(relevance.size(), 6u);
  EXPECT_NEAR(relevance["filters"], 0.6, 1e-9);
  EXPECT_NEAR(relevance["data-block-format"], 0.6, 1e-9);
  EXPECT_NEAR(relevance["memtable-size"], 0.3, 1e-9);
  EXPECT_EQ(relevance["compaction-threads"], 0.0);
  EXPECT_EQ(relevance["compaction-triggers"], 0.0);
  EXPECT_EQ(relevance["write-stalls"], 0.0);

  // L0 stalls three times as often as the memtables do, and the window adds
  // a second's worth of debt.
  baseline.stall_micros = 200000;
  baseline.l0_stalls = 3;
  baseline.memtable_stalls = 1;
  baseline.debt_end_bytes = 100000000;
  objective.debt_rate = 1e8;
  relevance = GroupRelevance(space, baseline, objective);
  EXPECT_NEAR(relevance["compaction-threads"], (0.15 + 1.0) / 2.0, 1e-9);
  EXPECT_NEAR(relevance["compaction-triggers"], (0.15 + 1.0) / 2.0, 1e-9);
  EXPECT_NEAR(relevance["write-stalls"], (0.15 + 1.0) / 2.0, 1e-9);
  EXPECT_NEAR(relevance["memtable-size"], (0.3 - 0.15) / 2.0, 1e-9);
  EXPECT_NEAR(relevance["filters"], 0.6 / 2.0, 1e-9);
}

namespace {

// A one-second baseline: 0.6 s of point reads (0.2 s of them reading 1000
// blocks, 3000 data blocks found in the cache, 800 of the 4000 accesses in
// files without the key) and 0.3 s of writes, 0.2 s of them stalled, 90% on
// L0. Compactions kept two slots a quarter busy, half of it on the CPU.
TrialResult CostBaseline() {
  TrialResult baseline = Measured(1e6, 0.2);
  baseline.replay.read_nanos = 600000000;
  baseline.replay.write_nanos = 300000000;
  TrialResult::Counters& c = baseline.counters;
  c.block_reads = 1000;
  c.block_read_micros = 200000;
  c.data_block_hits = 3000;
  c.file_hits = 3200;
  c.l0_stall_nanos = 90000000;
  c.memtable_stall_nanos = 10000000;
  c.compaction_micros = 500000;
  c.compaction_cpu_micros = 250000;
  c.flush_micros = 100000;
  return baseline;
}

Space CostSpace() {
  return BuildSpace(Knobs({kBloomBits, kBlockSize, kWriteBufferSize,
                           kBackgroundJobs, kL0Trigger}),
                    Defaults(), UnknownMachine(), ValidationPolicy{false});
}

}  // namespace

TEST(CostsTest, AGhostCacheTellsWhatALargerCacheWouldServe) {
  std::vector<std::string> keys;
  for (int round = 0; round < 10; ++round) {
    for (int key = 0; key < 8; ++key) {
      keys.push_back("k" + std::to_string(key));
    }
  }
  // Eight keys in a loop: four slots miss every time, sixteen only the
  // first round; a row cache of one slot grown to four still misses.
  CacheGain gain = MeasureCacheGain(keys, 4, 1, 4.0);
  EXPECT_EQ(gain.grown, 4.0);
  EXPECT_NEAR(gain.block, 0.9, 1e-9);
  EXPECT_NEAR(gain.row, 0.0, 1e-9);
  gain = MeasureCacheGain(keys, 4, 2, 4.0);
  EXPECT_NEAR(gain.row, 0.9, 1e-9);
  gain = MeasureCacheGain(keys, 4, 0, 4.0);
  EXPECT_EQ(gain.row, 0.0);
  // A cache that already holds every key gains nothing.
  gain = MeasureCacheGain(keys, 8, 8, 4.0);
  EXPECT_NEAR(gain.block, 0.0, 1e-9);
  EXPECT_NEAR(gain.row, 0.0, 1e-9);
  gain = MeasureCacheGain({}, 4, 4, 4.0);
  EXPECT_EQ(gain.block, 0.0);
}

TEST(CostsTest, TheBaselineSplitsIntoCostsGroupsCanActOn) {
  CacheGain gain;
  gain.block = 0.5;
  const Costs costs = MeasureCosts(CostBaseline(), gain, 0.0, 2, 1);
  EXPECT_NEAR(costs.whole, 1e9, 1.0);
  // 800 wasted probes, each a quarter of a 200 us read plus 100 us of CPU.
  EXPECT_NEAR(costs.share(Cost::kWastedProbes), 0.12, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kBlockRereads), 0.1, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kRowRereads), 0.0, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kScanReads), 0.0, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kReadCpu), 0.4, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kMetadataMisses), 0.0, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kL0Stalls), 0.18, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kMemtableStalls), 0.02, 1e-9);
  EXPECT_NEAR(costs.share(Cost::kWrites), 0.1, 1e-9);
  EXPECT_NEAR(costs.compaction_busy, 0.25, 1e-9);
  EXPECT_NEAR(costs.flush_busy, 0.1, 1e-9);
  EXPECT_NEAR(costs.compaction_cpu, 0.5, 1e-9);

  std::map<std::string, GroupCost> groups = GroupCosts(CostSpace(), costs);
  ASSERT_EQ(groups.size(), 5u);
  EXPECT_NEAR(groups["data-block-format"].share, 0.4, 1e-9);
  EXPECT_NEAR(groups["data-block-format"].rank, 0.4, 1e-9);
  EXPECT_NEAR(groups["compaction-triggers"].share, 0.3, 1e-9);
  EXPECT_NEAR(groups["compaction-triggers"].cap, 1.0 / 0.7, 1e-9);
  EXPECT_NEAR(groups["compaction-triggers"].rank, 0.18, 1e-9);
  EXPECT_NEAR(groups["filters"].rank, 0.12, 1e-9);
  // Compaction threads act on the L0 stalls as far as compactions kept their
  // slots busy.
  EXPECT_NEAR(groups["compaction-threads"].share, 0.2, 1e-9);
  EXPECT_NEAR(groups["compaction-threads"].rank, 0.18 * 0.25, 1e-9);
  EXPECT_NEAR(groups["memtable-size"].cap, 1.0 / 0.98, 1e-9);
  for (const std::pair<const std::string, GroupCost>& group : groups) {
    EXPECT_TRUE(group.second.tagged) << group.first;
  }

  JsonWriter json;
  WriteCostsJson(gain, costs, groups, &json);
  EXPECT_NE(json.str().find("\"read_cpu\":0.4"), std::string::npos)
      << json.str();
  EXPECT_NE(json.str().find("\"filters\":{\"tagged\":true"),
            std::string::npos)
      << json.str();

  EXPECT_NEAR(costs.share(Cost::kDebt), 0.0, 1e-9);
  EXPECT_EQ(groups["compaction-triggers"].primary, Cost::kL0Stalls);

  // Repaying the debt the baseline added would take another second: the
  // score counts two, and the groups that act on debt rank first.
  const Costs indebted = MeasureCosts(CostBaseline(), gain, 1e9, 2, 1);
  EXPECT_NEAR(indebted.whole, 2e9, 1.0);
  EXPECT_NEAR(indebted.share(Cost::kDebt), 0.5, 1e-9);
  EXPECT_NEAR(indebted.share(Cost::kReadCpu), 0.2, 1e-9);
  EXPECT_NEAR(indebted.compaction_busy, 0.25, 1e-9);
  groups = GroupCosts(CostSpace(), indebted);
  EXPECT_NEAR(groups["compaction-triggers"].rank, 0.5, 1e-9);
  EXPECT_EQ(groups["compaction-triggers"].primary, Cost::kDebt);
  EXPECT_NEAR(groups["compaction-threads"].rank, 0.5, 1e-9);
  EXPECT_NEAR(groups["compaction-threads"].share, 0.6, 1e-9);
  EXPECT_NEAR(groups["filters"].rank, 0.06, 1e-9);
  EXPECT_EQ(groups["filters"].primary, Cost::kWastedProbes);
  // A baseline that repaid debt adds none.
  EXPECT_EQ(MeasureCosts(CostBaseline(), gain, -1e9, 2, 1).whole, 1e9);

  // Without a replay there is nothing to split.
  const Costs none = MeasureCosts(TrialResult(), gain, 0.0, 2, 1);
  EXPECT_EQ(none.whole, 0.0);
  groups = GroupCosts(CostSpace(), none);
  EXPECT_FALSE(groups["filters"].tagged);
  EXPECT_EQ(groups["filters"].cap, 1.0);
}

TEST(SelectorTest, GroupScreeningFollowsTheCosts) {
  CacheGain gain;
  gain.block = 0.5;
  const Space space = CostSpace();
  const std::map<std::string, GroupCost> costs =
      GroupCosts(space, MeasureCosts(CostBaseline(), gain, 0.0, 2, 1));
  const std::map<std::string, GroupCost>* costs_in_use = &costs;
  const std::function<std::vector<Settings>(
      const std::function<double(const Settings&)>&)>
      screen = [&](const std::function<double(const Settings&)>& surface) {
        const uint64_t seed = TimeSeed();
        SCOPED_TRACE("seed=" + std::to_string(seed));
        SurfaceRunner trials(Defaults(), 20, surface, 0.0, seed);
        Harness harness(space, &trials, 19, seed);
        harness.context.costs = costs_in_use;
        std::unique_ptr<KnobSelector> selector;
        EXPECT_OK(NewKnobSelector("group_screening", &selector));
        std::vector<RankedKnob> ranked;
        EXPECT_OK(selector->Select(harness.context, &ranked));
        std::vector<Settings> screened;
        for (const TrialResult* trial : trials.results()) {
          if (!trial->change.empty() && trial->measured()) {
            screened.push_back(trial->change);
          }
        }
        return screened;
      };

  // Nothing gains: every group whose cap reaches 5% is screened by rank,
  // and the memtable size (cap 1.02) is not.
  std::vector<Settings> screened =
      screen([](const Settings&) { return 1e5; });
  const std::vector<std::string> expected = {kBlockSize, kL0Trigger,
                                             kBloomBits, kBackgroundJobs};
  ASSERT_EQ(screened.size(), 2 * expected.size());
  for (size_t i = 0; i < screened.size(); ++i) {
    EXPECT_EQ(screened[i].count(expected[i / 2]), 1u)
        << "trial " << i << " should move " << expected[i / 2];
    EXPECT_EQ(screened[i].count(kWriteBufferSize), 0u);
  }

  // Debt (0.375 of the time) ranks the trigger and thread groups first; once
  // one fails, debt counts half and the block format (read CPU, 0.25) comes
  // before the second.
  const std::map<std::string, GroupCost> indebted =
      GroupCosts(space, MeasureCosts(CostBaseline(), gain, 6e8, 2, 1));
  costs_in_use = &indebted;
  screened = screen([](const Settings&) { return 1e5; });
  ASSERT_EQ(screened.size(), 8u);
  const std::set<std::string> debt = {kL0Trigger, kBackgroundJobs};
  const std::function<std::string(const Settings&)> moved =
      [&](const Settings& change) {
        for (const std::string& knob :
             {kL0Trigger, kBackgroundJobs, kBlockSize, kBloomBits}) {
          if (change.count(knob) > 0) {
            return knob;
          }
        }
        return std::string();
      };
  EXPECT_EQ(debt.count(moved(screened[0])), 1u);
  EXPECT_EQ(moved(screened[2]), kBlockSize);
  EXPECT_EQ(debt.count(moved(screened[4])), 1u);
  EXPECT_NE(moved(screened[4]), moved(screened[0]));
  EXPECT_EQ(moved(screened[6]), kBloomBits);
  costs_in_use = &costs;

  // Smaller blocks gain more than any group left could: screening stops.
  screened = screen([](const Settings& s) {
    return 1e5 * std::exp(-0.6 * std::log2(Number(s, kBlockSize) / 4096.0));
  });
  ASSERT_EQ(screened.size(), 2u);
  EXPECT_EQ(screened[0].count(kBlockSize), 1u);
}

TEST(MethodsTest, BuiltInMethodsByName) {
  for (const char* name :
       {"all", "random", "group_screening", "plackett_burman",
        "plackett_burman_foldover", "lasso", "morris",
        "sequential_bifurcation", "random_forest", "fanova", "callback"}) {
    std::unique_ptr<KnobSelector> selector;
    ASSERT_OK(NewKnobSelector(name, &selector));
    EXPECT_STREQ(selector->Name(), name);
  }
  for (const char* name : {"random", "gp_bo"}) {
    std::unique_ptr<Tuner> tuner;
    ASSERT_OK(NewTuner(name, &tuner));
    EXPECT_STREQ(tuner->Name(), name);
  }
  std::unique_ptr<KnobSelector> selector;
  EXPECT_TRUE(NewKnobSelector("lasso2", &selector).IsInvalidArgument());
  std::unique_ptr<Tuner> tuner;
  EXPECT_TRUE(NewTuner("annealing", &tuner).IsInvalidArgument());

  std::unique_ptr<Tuning> chain;
  AutoTuneOptions options;
  ASSERT_OK(NewChainTuning(options, &chain));
  options.selector = "callback";
  options.knob_ranker = std::make_shared<FixedRanker>(Status::OK());
  ASSERT_OK(NewChainTuning(options, &chain));
  options.group_order = "costs";
  ASSERT_OK(NewChainTuning(options, &chain));
  const std::vector<std::function<void(AutoTuneOptions*)>> invalid = {
      [](AutoTuneOptions* o) { o->group_order = "rank"; },
      [](AutoTuneOptions* o) { o->trial_budget = 0; },
      [](AutoTuneOptions* o) { o->selection_share = 1.5; },
      [](AutoTuneOptions* o) { o->prune_share = -0.1; },
      [](AutoTuneOptions* o) { o->top_knobs = -1; },
      [](AutoTuneOptions* o) { o->trial_time_cap = 0.9; },
      [](AutoTuneOptions* o) { o->min_improvement = -0.01; },
      [](AutoTuneOptions* o) { o->confirm_trials = 0; },
      [](AutoTuneOptions* o) { o->selector = "none"; },
      [](AutoTuneOptions* o) { o->selector = "callback"; },
      [](AutoTuneOptions* o) { o->tuner = "none"; },
  };
  for (size_t i = 0; i < invalid.size(); ++i) {
    SCOPED_TRACE("case " + std::to_string(i));
    AutoTuneOptions bad;
    invalid[i](&bad);
    EXPECT_TRUE(NewChainTuning(bad, &chain).IsInvalidArgument());
    EXPECT_EQ(chain, nullptr);
  }
}

TEST(SelectorTest, AllAndRandomRankWithoutTrials) {
  const Space space = BuildSpace(Knobs(ScreenedKnobs()), Defaults(),
                                 UnknownMachine(), ValidationPolicy{false});
  SurfaceRunner trials(Defaults(), 5, Planted, 0.0, 1);
  Harness harness(space, &trials, 4, 9);
  std::unique_ptr<KnobSelector> all;
  ASSERT_OK(NewKnobSelector("all", &all));
  std::vector<RankedKnob> ranked;
  ASSERT_OK(all->Select(harness.context, &ranked));
  ASSERT_EQ(ranked.size(), space.dimensions.size());
  for (size_t i = 0; i < ranked.size(); ++i) {
    EXPECT_EQ(ranked[i].knob, space.dimensions[i].knob->name);
  }

  std::unique_ptr<KnobSelector> random;
  ASSERT_OK(NewKnobSelector("random", &random));
  std::vector<RankedKnob> first;
  std::vector<RankedKnob> second;
  ASSERT_OK(random->Select(harness.context, &first));
  ASSERT_OK(random->Select(harness.context, &second));
  ASSERT_EQ(first.size(), ranked.size());
  std::set<std::string> names;
  for (size_t i = 0; i < first.size(); ++i) {
    EXPECT_EQ(first[i].knob, second[i].knob);
    names.insert(first[i].knob);
  }
  EXPECT_EQ(names.size(), ranked.size());
  EXPECT_EQ(trials.replays(), 0u);
}

TEST(SelectorTest, ScreeningSelectorsFindThePlantedKnobs) {
  const Space space = BuildSpace(Knobs(ScreenedKnobs()), Defaults(),
                                 UnknownMachine(), ValidationPolicy{false});
  ASSERT_EQ(space.dimensions.size(), ScreenedKnobs().size());
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  // Sequential bifurcation runs only the points its splits need.
  const std::vector<std::pair<std::string, size_t>> selectors = {
      {"group_screening", 10},        {"plackett_burman", 10},
      {"plackett_burman_foldover", 10}, {"lasso", 10},
      {"morris", 10},                 {"sequential_bifurcation", 4},
      {"random_forest", 10},          {"fanova", 10}};
  for (const std::pair<std::string, size_t>& entry : selectors) {
    const std::string& name = entry.first;
    SCOPED_TRACE(name);
    SurfaceRunner trials(Defaults(), 41, Planted, 0.01, seed);
    Harness harness(space, &trials, 40, seed);
    std::unique_ptr<KnobSelector> selector;
    ASSERT_OK(NewKnobSelector(name, &selector));
    std::vector<RankedKnob> ranked;
    ASSERT_OK(selector->Select(harness.context, &ranked));
    ASSERT_EQ(ranked.size(), space.dimensions.size());
    const std::set<std::string> top = {ranked[0].knob, ranked[1].knob};
    EXPECT_EQ(top, (std::set<std::string>{kBloomBits, kBlockSize}))
        << ranked[0].knob << ", " << ranked[1].knob << ", " << ranked[2].knob;
    EXPECT_EQ(Find(ranked, kBloomBits)->direction, 1);
    EXPECT_EQ(Find(ranked, kBlockSize)->direction, -1);
    EXPECT_GT(Find(ranked, kBloomBits)->importance,
              3.0 * ranked[2].importance);
    size_t measured = 0;
    for (const TrialResult* trial : trials.results()) {
      measured += trial->measured() ? 1 : 0;
    }
    EXPECT_GT(measured, entry.second);
    EXPECT_LE(trials.remaining(), 41u);
  }
}

TEST(SelectorTest, AScreenNarrowsWhatTheRankerSees) {
  const Space space = BuildSpace(Knobs(ScreenedKnobs()), Defaults(),
                                 UnknownMachine(), ValidationPolicy{false});
  SurfaceRunner trials(Defaults(), 41, Planted, 0.0, 1);
  Harness harness(space, &trials, 40, 3);
  std::unique_ptr<KnobSelector> screen;
  std::unique_ptr<KnobSelector> ranker;
  ASSERT_OK(NewKnobSelector("group_screening", &screen));
  ASSERT_OK(NewKnobSelector("plackett_burman", &ranker));
  std::unique_ptr<KnobSelector> selector =
      NewScreenedSelector(std::move(screen), std::move(ranker));
  EXPECT_STREQ(selector->Name(), "group_screening+plackett_burman");
  EXPECT_TRUE(selector->Ranks());
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(harness.context, &ranked));
  ASSERT_GE(ranked.size(), 2u);
  EXPECT_LT(ranked.size(), space.dimensions.size());
  EXPECT_EQ((std::set<std::string>{ranked[0].knob, ranked[1].knob}),
            (std::set<std::string>{kBloomBits, kBlockSize}));
  EXPECT_LE(trials.replays(), 40u);
}

TEST(SelectorTest, PlackettBurmanSharesColumnsOnASmallBudget) {
  const Settings current = Defaults();
  const Space all = BuildSpace(LiveKnobs(), current, UnknownMachine(),
                               ValidationPolicy{false});
  std::vector<std::string> names = {kBloomBits, kBlockSize};
  for (const Dimension& dimension : all.dimensions) {
    if (names.size() < 30 && dimension.knob->name != kBloomBits &&
        dimension.knob->name != kBlockSize) {
      names.push_back(dimension.knob->name);
    }
  }
  const Space space = all.Subspace(names);
  ASSERT_EQ(space.dimensions.size(), 30u);
  SurfaceRunner trials(current, 12, Planted, 0.0, 1);
  Harness harness(space, &trials, 11, 3);
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("plackett_burman", &selector));
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(harness.context, &ranked));
  EXPECT_LE(trials.replays(), 11u);
  EXPECT_GE(trials.replays(), 8u);
  size_t place = ranked.size();
  for (size_t i = 0; i < ranked.size(); ++i) {
    if (ranked[i].knob == kBloomBits) {
      place = i;
    }
  }
  EXPECT_LT(place, 8u);

  SurfaceRunner small(current, 3, Planted, 0.0, 1);
  Harness tight(space, &small, 2, 3);
  EXPECT_TRUE(selector->Select(tight.context, &ranked).IsIncomplete());
  EXPECT_EQ(small.replays(), 0u);
  EXPECT_EQ(ranked.size(), space.dimensions.size());
}

TEST(SelectorTest, GroupScreeningSplitsTheGroupsThatMatter) {
  const Space space = BuildSpace(
      Knobs({kWriteBufferSize, kWriteBufferNumber, kBackgroundJobs,
             kSubcompactions}),
      Defaults(), UnknownMachine(), ValidationPolicy{false});
  const std::function<double(const Settings&)> surface =
      [](const Settings& s) {
        return 1e5 * std::exp(-0.3 * std::log2(Number(s, kBackgroundJobs) / 2.0));
      };
  SurfaceRunner trials(Defaults(), 21, surface, 0.0, 1);
  Harness harness(space, &trials, 20, 5);
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("group_screening", &selector));
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(harness.context, &ranked));
  EXPECT_EQ(ranked[0].knob, kBackgroundJobs);
  EXPECT_EQ(ranked[0].direction, -1);
  EXPECT_NEAR(Find(ranked, kSubcompactions)->importance, 0.0, 1e-9);
  // Two groups up and down, then compaction-threads split: background jobs up
  // and subcompactions up. Subcompactions is at its minimum, so the group's
  // down move was already background jobs down.
  EXPECT_EQ(trials.replays(), 4u + 2u);
}

TEST(SelectorTest, GroupScreeningFollowsTheSignals) {
  const Space space = BuildSpace(
      Knobs({kBloomBits, kBlockSize, kWriteBufferSize, kBackgroundJobs,
             kL0Trigger}),
      Defaults(), UnknownMachine(), ValidationPolicy{false});
  const std::map<std::string, double> relevance = {
      {"memtable-size", 0.5},
      {"compaction-triggers", 0.4},
      {"filters", 0.3},
      {"data-block-format", 0.2},
      {"compaction-threads", 0.1}};
  const std::vector<std::string> expected = {kWriteBufferSize, kL0Trigger,
                                             kBloomBits};
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  SurfaceRunner trials(
      Defaults(), 7, [](const Settings&) { return 1e5; }, 0.0, seed);
  Harness harness(space, &trials, 6, seed);
  harness.context.relevance = &relevance;
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("group_screening", &selector));
  std::vector<RankedKnob> ranked;
  const Status s = selector->Select(harness.context, &ranked);
  EXPECT_TRUE(s.ok() || s.IsIncomplete()) << s.ToString();
  std::vector<const TrialResult*> screened;
  for (const TrialResult* trial : trials.results()) {
    if (!trial->change.empty() && trial->measured()) {
      screened.push_back(trial);
    }
  }
  ASSERT_EQ(screened.size(), 2 * expected.size());
  for (size_t i = 0; i < screened.size(); ++i) {
    EXPECT_EQ(screened[i]->change.count(expected[i / 2]), 1u)
        << "trial " << i << " should move " << expected[i / 2];
  }
}

TEST(SelectorTest, MorrisGroupsKnobsOnASmallBudget) {
  const Settings current = Defaults();
  const Space all = BuildSpace(LiveKnobs(), current, UnknownMachine(),
                               ValidationPolicy{false});
  std::vector<std::string> names = {kBloomBits, kBlockSize};
  for (const Dimension& dimension : all.dimensions) {
    if (names.size() < 30 && dimension.knob->name != kBloomBits &&
        dimension.knob->name != kBlockSize) {
      names.push_back(dimension.knob->name);
    }
  }
  const Space space = all.Subspace(names);
  ASSERT_EQ(space.dimensions.size(), 30u);
  SurfaceRunner trials(current, 13, Planted, 0.0, 1);
  Harness harness(space, &trials, 12, 3);
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("morris", &selector));
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(harness.context, &ranked));
  // Two trajectories of 12 / 2 - 1 = 5 factors: at most 12 trials.
  EXPECT_LE(trials.replays(), 12u);
  EXPECT_GE(trials.replays(), 6u);
  std::set<double> shared;
  for (const RankedKnob& knob : ranked) {
    shared.insert(knob.importance);
  }
  EXPECT_LE(shared.size(), 5u + 1u) << "knobs of a factor share its mu*";

  SurfaceRunner small(current, 6, Planted, 0.0, 1);
  Harness tight(space, &small, 5, 3);
  EXPECT_TRUE(selector->Select(tight.context, &ranked).IsIncomplete());
  EXPECT_EQ(small.replays(), 0u);
}

TEST(SelectorTest, SequentialBifurcationSplitsOnlyTheGroupsThatMatter) {
  const Space space = BuildSpace(
      Knobs({kWriteBufferSize, kWriteBufferNumber, kBackgroundJobs,
             kSubcompactions}),
      Defaults(), UnknownMachine(), ValidationPolicy{false});
  ASSERT_EQ(space.dimensions.size(), 4u);
  const std::function<double(const Settings&)> surface =
      [](const Settings& s) {
        return 1e5 *
               std::exp(-0.3 * std::log2(Number(s, kBackgroundJobs) / 2.0));
      };
  SurfaceRunner trials(Defaults(), 21, surface, 0.0, 1);
  Harness harness(space, &trials, 20, 5);
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("sequential_bifurcation", &selector));
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(harness.context, &ranked));
  EXPECT_EQ(ranked[0].knob, kBackgroundJobs);
  EXPECT_EQ(ranked[0].direction, -1);
  EXPECT_NEAR(ranked[0].importance, 0.6, 1e-9);
  EXPECT_NEAR(Find(ranked, kSubcompactions)->importance, 0.0, 1e-9);
  // All four moved, then the halves' midpoint, then the jobs' half split.
  EXPECT_EQ(trials.replays(), 3u);
}

TEST(SelectorTest, ForestSelectorsFindAStepAndItsDirection) {
  const Space space = BuildSpace(Knobs(ScreenedKnobs()), Defaults(),
                                 UnknownMachine(), ValidationPolicy{false});
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  const std::function<double(const Settings&)> step = [](const Settings& s) {
    return Number(s, kBlockSize) > 16384 ? 5e4 : 1e5;
  };
  for (const char* name : {"random_forest", "fanova"}) {
    SCOPED_TRACE(name);
    SurfaceRunner trials(Defaults(), 31, step, 0.01, seed);
    Harness harness(space, &trials, 30, seed);
    std::unique_ptr<KnobSelector> selector;
    ASSERT_OK(NewKnobSelector(name, &selector));
    std::vector<RankedKnob> ranked;
    ASSERT_OK(selector->Select(harness.context, &ranked));
    EXPECT_EQ(ranked[0].knob, kBlockSize);
    EXPECT_EQ(ranked[0].direction, -1);
    EXPECT_GT(ranked[0].importance, 5.0 * std::abs(ranked[1].importance));
  }

  SurfaceRunner few(Defaults(), 3, step, 0.0, 1);
  Harness tight(space, &few, 2, 1);
  std::unique_ptr<KnobSelector> forest;
  ASSERT_OK(NewKnobSelector("random_forest", &forest));
  std::vector<RankedKnob> ranked;
  EXPECT_TRUE(forest->Select(tight.context, &ranked).IsIncomplete());
  EXPECT_EQ(ranked.size(), space.dimensions.size());
}

TEST(SelectorTest, CallbackTakesTheApplicationsRanking) {
  const Space space = BuildSpace(Knobs(ScreenedKnobs()), Defaults(),
                                 UnknownMachine(), ValidationPolicy{false});
  SurfaceRunner trials(Defaults(), 5, Planted, 0.0, 1);
  Harness harness(space, &trials, 4, 9);
  harness.context.profile = "{\"gets\":10}";
  FixedRanker ranker(Status::OK());
  harness.context.ranker = &ranker;
  std::unique_ptr<KnobSelector> selector;
  ASSERT_OK(NewKnobSelector("callback", &selector));
  std::vector<RankedKnob> ranked;
  ASSERT_OK(selector->Select(harness.context, &ranked));
  ASSERT_EQ(ranked.size(), space.dimensions.size());
  EXPECT_EQ(ranked[0].knob, kBlockSize);
  EXPECT_EQ(ranked[0].direction, -1);
  EXPECT_EQ(ranked[1].knob, kBloomBits);
  EXPECT_EQ(ranked[1].importance, 0.5);
  EXPECT_NE(ranker.request_.find("\"profile\":{\"gets\":10}"),
            std::string::npos);
  EXPECT_NE(ranker.request_.find(std::string("\"name\":\"") + kL0Trigger),
            std::string::npos);
  EXPECT_NE(ranker.request_.find("\"group\":\"filters\""), std::string::npos);
  EXPECT_EQ(trials.replays(), 0u);

  FixedRanker failing(Status::IOError("no model"));
  harness.context.ranker = &failing;
  const Status s = selector->Select(harness.context, &ranked);
  EXPECT_TRUE(s.IsIncomplete());
  EXPECT_EQ(ranked[0].knob, space.dimensions[0].knob->name);
  harness.context.ranker = nullptr;
  EXPECT_TRUE(selector->Select(harness.context, &ranked).IsInvalidArgument());
}

TEST(TunerTest, RandomTunerSpendsItsBudgetOnDistinctValidChanges) {
  const Settings current = Defaults();
  const Space space = BuildSpace(
      Knobs({kWriteBufferSize, kBackgroundJobs, kL0Trigger, kBloomBits}),
      current, UnknownMachine(), ValidationPolicy{false});
  SurfaceRunner trials(current, 31, [](const Settings& s) {
    const double distance =
        std::abs(std::log2(Number(s, kWriteBufferSize) / 268435456.0));
    return 1e6 * (1.0 + 1.0 / (1.0 + distance)) *
           (1.0 + Number(s, kBackgroundJobs) / 64.0);
  }, 0.0, 1);
  Harness harness(space, &trials, 30, 42);
  std::unique_ptr<Tuner> tuner;
  ASSERT_OK(NewTuner("random", &tuner));
  ASSERT_OK(tuner->Tune(harness.context));
  const std::vector<const TrialResult*> results = trials.results();
  ASSERT_EQ(results.size(), 31u);
  std::set<std::string> seen;
  double best = 0;
  for (const TrialResult* trial : results) {
    EXPECT_TRUE(seen.insert(ChangeKey(trial->change)).second);
    EXPECT_NE(trial->outcome, TrialResult::Outcome::kInvalid);
    best = std::max(best, trial->throughput());
  }
  EXPECT_GT(best, harness.baseline->throughput() * 1.3);
}

TEST(TunerTest, GpBoClimbsTowardThePlantedOptimum) {
  const Settings current = Defaults();
  const Space space =
      BuildSpace(Knobs({kWriteBufferSize, kBloomBits, kBackgroundJobs}),
                 current, UnknownMachine(), ValidationPolicy{false});
  // Best at write_buffer_size 256 MiB and 16 bits per key.
  const std::function<double(const Settings&)> surface =
      [](const Settings& s) {
        const double buffer = std::log2(Number(s, kWriteBufferSize) / 268435456.0);
        const double bits = std::log2(Number(s, kBloomBits) / 16.0);
        const double jobs = std::min(Number(s, kBackgroundJobs), 8.0) / 8.0;
        return 1e5 * std::exp(-buffer * buffer / 8.0 - bits * bits / 4.0 +
                              0.1 * jobs);
      };
  const uint64_t seed = TimeSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  SurfaceRunner trials(current, 21, surface, 0.0, seed);
  Harness harness(space, &trials, 20, seed);
  std::unique_ptr<Tuner> tuner;
  ASSERT_OK(NewTuner("gp_bo", &tuner));
  ASSERT_OK(tuner->Tune(harness.context));
  const std::vector<const TrialResult*> results = trials.results();
  EXPECT_EQ(results.size(), 21u);
  std::set<std::string> seen;
  double best = 0;
  for (const TrialResult* trial : results) {
    EXPECT_TRUE(seen.insert(ChangeKey(trial->change)).second);
    EXPECT_NE(trial->outcome, TrialResult::Outcome::kInvalid);
    best = std::max(best, trial->throughput());
  }
  const double optimum = 1e5 * std::exp(0.1);
  EXPECT_LT(harness.baseline->throughput(), 0.6 * optimum);
  EXPECT_GT(best, 0.85 * optimum);
}

TEST(TunerTest, GpBoSpendsItsOwnBudgetAfterEarlierTrials) {
  const Settings current = Defaults();
  const Space space = BuildSpace(Knobs({kWriteBufferSize, kBloomBits}), current,
                                 UnknownMachine(), ValidationPolicy{false});
  SurfaceRunner trials(current, 8, Planted, 0.0, 1);
  Harness harness(space, &trials, 3, 4);
  const TrialResult* result = nullptr;
  ASSERT_OK(trials.Run(Settings{{kBloomBits, "40"}}, &result));
  ASSERT_OK(trials.Run(Settings{{kBloomBits, "2.5"}}, &result));
  ASSERT_OK(trials.Run(Settings{{kBlockSize, "1024"}}, &result));
  std::unique_ptr<Tuner> tuner;
  ASSERT_OK(NewTuner("gp_bo", &tuner));
  ASSERT_OK(tuner->Tune(harness.context));
  EXPECT_EQ(trials.results().size(), 7u);
  std::set<std::string> seen;
  for (const TrialResult* trial : trials.results()) {
    EXPECT_TRUE(seen.insert(ChangeKey(trial->change)).second);
  }
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
