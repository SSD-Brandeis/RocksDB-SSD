#pragma once

#include <cstdint>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

struct LassoFit {
  // One coefficient per feature, on standardized features (a constant
  // feature gets zero).
  std::vector<double> coefficients;
  double lambda = 0.0;
  // Cross-validated mean squared error at lambda; zero without
  // cross-validation.
  double error = 0.0;
};

// L1-regularized least squares of y on the rows of x (one row per sample),
// features standardized and y centered, by coordinate descent. Lambda is the
// best of a log-spaced path from the smallest lambda that keeps every
// coefficient at zero down to 1/1000 of it, by `folds`-fold cross-validation
// (folds dealt in a seeded order). With fewer than three samples, lambda is a
// tenth of that largest one and no cross-validation runs.
LassoFit FitLasso(const std::vector<std::vector<double>>& x,
                  const std::vector<double>& y, size_t folds, uint64_t seed);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
