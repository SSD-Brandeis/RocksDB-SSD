#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// The settings of the LLSM reference forest (llsm.screening.lhs.forest).
struct ForestOptions {
  size_t trees = 300;
  // Fewest rows a leaf holds.
  size_t min_leaf = 2;
  // Share of the columns a split looks at; more when none of them splits.
  double max_features = 0.5;
};

// Regression trees, each on a bootstrap of the rows; a split is the one of a
// random subset of the columns that most lowers the squared error, at the
// midpoint between two values (as scikit-learn's RandomForestRegressor).
class RandomForest {
 public:
  void Fit(const std::vector<std::vector<double>>& x,
           const std::vector<double>& y, const ForestOptions& options,
           uint64_t seed);
  // The mean of the trees' predictions; zero before Fit.
  double Predict(const std::vector<double>& row) const;

 private:
  class Builder;
  struct Node {
    // A leaf when left is negative.
    int32_t left = -1;
    int32_t right = -1;
    size_t column = 0;
    double threshold = 0.0;
    double value = 0.0;
  };

  std::vector<std::vector<Node>> trees_;
};

// Each column's permutation importance, as the LLSM reference ranks knobs
// (llsm.screening.lhs.importance): `repeats` times, the rows are dealt into
// `folds` folds and a forest is fitted on all but each fold; a column's
// importance is the rise of the held-out squared error when its values are
// shuffled among the held-out rows, averaged and divided by Var(y). Zero for
// every column when fewer than 2 rows fall in each fold or y is constant.
std::vector<double> PermutationImportance(
    const std::vector<std::vector<double>>& x, const std::vector<double>& y,
    const ForestOptions& options, size_t folds, size_t repeats, uint64_t seed);

// The forest's mean prediction over the rows of `background` with `column`
// set to each of `positions`.
std::vector<double> PartialDependence(
    const RandomForest& forest,
    const std::vector<std::vector<double>>& background, size_t column,
    const std::vector<double>& positions);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
