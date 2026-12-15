#include <algorithm>

#include "plugin/auto_tune/methods/math/forest.h"
#include "plugin/auto_tune/methods/methods.h"
#include "plugin/auto_tune/methods/sample.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr size_t kFolds = 5;
constexpr size_t kRepeats = 3;
constexpr size_t kBackground = 256;

// A Latin hypercube sample of the space, every point a trial, ranked as the
// LLSM reference ranks knobs (llsm.screening.lhs): the permutation importance
// of a random forest on the log score, from 5-fold cross-validation repeated
// 3 times. A knob's direction is the sign of its main effect in a forest
// fitted on every point (CurveDirection).
class RandomForestSelector : public KnobSelector {
 public:
  const char* Name() const override { return "random_forest"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    const Space& space = *context.space;
    *ranked = Unranked(space);
    if (space.dimensions.empty()) {
      return Status::OK();
    }
    Random64 random(context.seed);
    Sample sample;
    const Status s = RunLatinHypercube(context, &random, &sample);
    const size_t folds = std::min(kFolds, sample.y.size() / 2);
    if (folds < 2) {
      return s.ok() ? Status::Incomplete(
                          "the forest needs at least 4 measured samples")
                    : s;
    }
    const ForestOptions options;
    const std::vector<double> importance = PermutationImportance(
        sample.x, sample.y, options, folds, kRepeats, context.seed);
    RandomForest forest;
    forest.Fit(sample.x, sample.y, options, context.seed);
    const std::vector<std::vector<double>> background =
        Background(kBackground, space.dimensions.size(), &random);
    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      const Dimension& dimension = space.dimensions[i];
      RankedKnob& out = (*ranked)[i];
      out.importance = importance[i];
      if (dimension.levels.empty() ||
          dimension.knob->kind == KnobKind::kBool) {
        out.direction = CurveDirection(
            dimension, PartialDependence(forest, background, i,
                                         EffectPositions(dimension)));
      }
    }
    SortRanked(ranked);
    return s;
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewRandomForestSelector() {
  return std::unique_ptr<KnobSelector>(new RandomForestSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
