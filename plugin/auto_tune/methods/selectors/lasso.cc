#include <algorithm>
#include <cmath>

#include "plugin/auto_tune/methods/math/lasso.h"
#include "plugin/auto_tune/methods/methods.h"
#include "plugin/auto_tune/methods/sample.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr size_t kFolds = 5;

// One column of the regression: a number's place in its range, one of its
// special values, or one level of a choice or boolean (the first level is the
// reference).
struct Feature {
  size_t dimension;
  enum class Kind : uint8_t { kRange, kSpecial, kLevel } kind;
  size_t index = 0;
};

std::vector<Feature> Features(const Space& space) {
  std::vector<Feature> features;
  for (size_t i = 0; i < space.dimensions.size(); ++i) {
    const Dimension& dimension = space.dimensions[i];
    if (!dimension.levels.empty()) {
      for (size_t l = 1; l < dimension.levels.size(); ++l) {
        features.push_back(Feature{i, Feature::Kind::kLevel, l});
      }
      continue;
    }
    features.push_back(Feature{i, Feature::Kind::kRange, 0});
    for (size_t s = 0; s < dimension.specials.size(); ++s) {
      features.push_back(Feature{i, Feature::Kind::kSpecial, s});
    }
  }
  return features;
}

// The features of the options `settings`: a knob without a value or with
// one the space cannot place sits at the middle of its range.
std::vector<double> Row(const Space& space,
                        const std::vector<Feature>& features,
                        const Settings& settings) {
  std::vector<double> row(features.size(), 0.0);
  for (size_t f = 0; f < features.size(); ++f) {
    const Dimension& dimension = space.dimensions[features[f].dimension];
    const Settings::const_iterator value = settings.find(dimension.knob->name);
    double u = 0.0;
    const bool placed = value != settings.end() &&
                        dimension.Position(value->second, &u);
    switch (features[f].kind) {
      case Feature::Kind::kLevel:
        row[f] = placed && static_cast<size_t>(
                               u * static_cast<double>(dimension.levels.size())) ==
                               features[f].index
                     ? 1.0
                     : 0.0;
        break;
      case Feature::Kind::kSpecial: {
        const double share = Dimension::kSpecialShare /
                             static_cast<double>(dimension.specials.size());
        row[f] = placed && u < Dimension::kSpecialShare &&
                         static_cast<size_t>(u / share) == features[f].index
                     ? 1.0
                     : 0.0;
        break;
      }
      case Feature::Kind::kRange: {
        const double low =
            dimension.specials.empty() ? 0.0 : Dimension::kSpecialShare;
        row[f] = placed && u >= low ? (u - low) / (1.0 - low) : 0.5;
        break;
      }
    }
  }
  return row;
}

// A Latin hypercube sample of the space, every point a trial, ranked by the
// lasso's coefficients on the log score (OtterTune's approach): standardized
// features, lambda by cross-validation. A knob's importance is its largest
// coefficient; its direction is the sign of its range's (or its true
// level's) coefficient. Points validation refuses are drawn again in the
// knobs it names.
class LassoSelector : public KnobSelector {
 public:
  const char* Name() const override { return "lasso"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    const Space& space = *context.space;
    *ranked = Unranked(space);
    if (space.dimensions.empty()) {
      return Status::OK();
    }
    if (std::min(context.budget, context.trials->remaining()) < 2) {
      return Status::Incomplete("the lasso needs at least 2 trials");
    }
    Random64 random(context.seed);
    Sample sample;
    const Status s = RunLatinHypercube(context, &random, &sample);
    if (sample.y.size() < 2) {
      return s.ok() ? Status::Incomplete("fewer than 2 measured samples") : s;
    }
    const std::vector<Feature> features = Features(space);
    std::vector<std::vector<double>> x;
    for (const Settings& settings : sample.settings) {
      x.push_back(Row(space, features, settings));
    }
    const std::vector<double>& y = sample.y;
    const LassoFit fit = FitLasso(x, y, kFolds, context.seed);
    for (size_t f = 0; f < features.size(); ++f) {
      const double beta = fit.coefficients[f];
      RankedKnob& out = (*ranked)[features[f].dimension];
      out.importance = std::max(out.importance, std::abs(beta));
      const Dimension& dimension = space.dimensions[features[f].dimension];
      const bool signed_level = dimension.knob->kind == KnobKind::kBool &&
                                features[f].kind == Feature::Kind::kLevel &&
                                dimension.levels[features[f].index] == "true";
      if (features[f].kind == Feature::Kind::kRange || signed_level) {
        out.direction = beta > 0 ? 1 : (beta < 0 ? -1 : 0);
      }
    }
    SortRanked(ranked);
    return s;
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewLassoSelector() {
  return std::unique_ptr<KnobSelector>(new LassoSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
