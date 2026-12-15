#include "plugin/auto_tune/methods/math/forest.h"
#include "plugin/auto_tune/methods/methods.h"
#include "plugin/auto_tune/methods/sample.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr size_t kMinSamples = 4;
constexpr size_t kBackground = 256;

// A Latin hypercube sample of the space, every point a trial, ranked by
// functional ANOVA main effects (Hutter, Hoos and Leyton-Brown 2014),
// estimated by sampling as llsm.screening.offline does: a random forest on
// the log score; a knob's importance is the variance, over its
// EffectPositions, of the forest's mean prediction with the knob at that
// position and the other knobs drawn from the space, divided by the variance
// of the scores. Its direction comes from the same means (CurveDirection).
class FanovaSelector : public KnobSelector {
 public:
  const char* Name() const override { return "fanova"; }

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
    if (sample.y.size() < kMinSamples) {
      return s.ok() ? Status::Incomplete(
                          "the forest needs at least 4 measured samples")
                    : s;
    }
    const double n = static_cast<double>(sample.y.size());
    double mean = 0.0;
    for (double v : sample.y) {
      mean += v / n;
    }
    double variance = 0.0;
    for (double v : sample.y) {
      variance += (v - mean) * (v - mean) / n;
    }
    if (!(variance > 0.0)) {
      return s;
    }
    RandomForest forest;
    forest.Fit(sample.x, sample.y, ForestOptions(), context.seed);
    const std::vector<std::vector<double>> background =
        Background(kBackground, space.dimensions.size(), &random);
    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      const Dimension& dimension = space.dimensions[i];
      const std::vector<double> means = PartialDependence(
          forest, background, i, EffectPositions(dimension));
      double center = 0.0;
      for (double m : means) {
        center += m / static_cast<double>(means.size());
      }
      double spread = 0.0;
      for (double m : means) {
        spread += (m - center) * (m - center) / static_cast<double>(means.size());
      }
      RankedKnob& out = (*ranked)[i];
      out.importance = spread / variance;
      out.direction = CurveDirection(dimension, means);
    }
    SortRanked(ranked);
    return s;
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewFanovaSelector() {
  return std::unique_ptr<KnobSelector>(new FanovaSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
