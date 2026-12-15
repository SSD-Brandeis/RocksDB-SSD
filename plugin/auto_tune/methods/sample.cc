#include "plugin/auto_tune/methods/sample.h"

#include <algorithm>
#include <cmath>
#include <utility>

#include "plugin/auto_tune/methods/math/design.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr size_t kEffectCells = 10;

void Add(const Space& space, Settings settings, double score, Sample* sample) {
  sample->x.push_back(Positions(space, settings));
  sample->settings.push_back(std::move(settings));
  sample->y.push_back(score);
}

}  // namespace

Status RunLatinHypercube(const MethodContext& context, Random64* random,
                         Sample* sample) {
  const Space& space = *context.space;
  const Settings& current = context.trials->current();
  *sample = Sample();
  if (context.baseline != nullptr) {
    const double base = Response(*context.objective, *context.baseline);
    if (!std::isnan(base)) {
      Add(space, current, base, sample);
    }
  }
  const uint64_t n = std::min(context.budget, context.trials->remaining());
  const size_t d = space.dimensions.size();
  if (n == 0 || d == 0) {
    return Status::OK();
  }
  const std::vector<std::vector<double>> points =
      LatinHypercube(static_cast<size_t>(n), d, random);
  MethodTrials trials(context);
  for (size_t p = 0; p < points.size() && !trials.spent(); ++p) {
    const Settings change = RepairedChange(context, points[p], random);
    if (change.empty()) {
      continue;
    }
    const TrialResult* result = nullptr;
    const Status s = trials.Run(change, &result);
    if (!s.ok()) {
      return s;
    }
    const double score = Response(*context.objective, *result);
    if (!std::isnan(score)) {
      Add(space, Merge(current, change), score, sample);
    }
  }
  return Status::OK();
}

std::vector<double> Positions(const Space& space, const Settings& settings) {
  std::vector<double> x(space.dimensions.size(), 0.5);
  for (size_t i = 0; i < space.dimensions.size(); ++i) {
    const Dimension& dimension = space.dimensions[i];
    const Settings::const_iterator value = settings.find(dimension.knob->name);
    double u = 0.0;
    if (value != settings.end() && dimension.Position(value->second, &u)) {
      x[i] = u;
    }
  }
  return x;
}

std::vector<std::vector<double>> Background(size_t count, size_t dimensions,
                                            Random64* random) {
  std::vector<std::vector<double>> points(count,
                                          std::vector<double>(dimensions));
  for (std::vector<double>& point : points) {
    for (double& u : point) {
      u = Unit(random);
    }
  }
  return points;
}

std::vector<double> EffectPositions(const Dimension& dimension) {
  const size_t cells =
      dimension.levels.empty() ? kEffectCells : dimension.levels.size();
  std::vector<double> positions(cells);
  for (size_t c = 0; c < cells; ++c) {
    positions[c] =
        (static_cast<double>(c) + 0.5) / static_cast<double>(cells);
  }
  return positions;
}

int CurveDirection(const Dimension& dimension,
                   const std::vector<double>& means) {
  const std::vector<double> positions = EffectPositions(dimension);
  if (means.size() != positions.size()) {
    return 0;
  }
  double up = 0.0;
  double down = 0.0;
  if (dimension.knob->kind == KnobKind::kBool) {
    bool found = false;
    for (size_t l = 0; l < dimension.levels.size(); ++l) {
      if (dimension.levels[l] == "true") {
        up = means[l];
        found = true;
      } else {
        down = means[l];
      }
    }
    if (!found || dimension.levels.size() != 2) {
      return 0;
    }
  } else if (dimension.levels.empty()) {
    const double low =
        dimension.specials.empty() ? 0.0 : Dimension::kSpecialShare;
    size_t first = 0;
    while (first < positions.size() && positions[first] < low) {
      ++first;
    }
    if (first + 1 >= positions.size()) {
      return 0;
    }
    up = means.back();
    down = means[first];
  } else {
    return 0;
  }
  return up > down ? 1 : (up < down ? -1 : 0);
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
