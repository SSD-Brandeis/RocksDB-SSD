#pragma once

#include <vector>

#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {

class Random64;

namespace auto_tune {

// Trials at a sample of the space, for the selectors that fit a model to them.
struct Sample {
  // The options of each measured trial, the baseline's first when it was
  // measured.
  std::vector<Settings> settings;
  // Their places in the space (Positions).
  std::vector<std::vector<double>> x;
  // Their log scores (Response).
  std::vector<double> y;
};

// Runs a Latin hypercube sample of min(budget, remaining) points of the
// space, each point refused by validation repaired (RepairedChange), and adds
// the baseline. Returns the first error of the trial runner.
Status RunLatinHypercube(const MethodContext& context, Random64* random,
                         Sample* sample);

// Per dimension, the u whose value `settings` holds (Dimension::Position);
// 0.5 for a value the space cannot place.
std::vector<double> Positions(const Space& space, const Settings& settings);

// `count` points drawn evenly from [0, 1)^dimensions: the space as it is
// sampled, for averaging a model over the other knobs.
std::vector<std::vector<double>> Background(size_t count, size_t dimensions,
                                            Random64* random);

// Where a model's main effect of a dimension is read: the middle of each
// level of a choice or boolean, kEffectCells even cells for a number.
std::vector<double> EffectPositions(const Dimension& dimension);

// The direction that helps a number or a boolean from a model's mean log
// score at each of its EffectPositions: a number's highest cell in its range
// against its lowest, a boolean's true against its false. 0 for a choice or
// when they are equal.
int CurveDirection(const Dimension& dimension,
                   const std::vector<double>& means);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
