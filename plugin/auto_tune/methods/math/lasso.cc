#include "plugin/auto_tune/methods/math/lasso.h"

#include <algorithm>
#include <cmath>
#include <limits>

#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr size_t kPath = 30;
constexpr double kPathRatio = 1e-3;
constexpr int kSweeps = 1000;
constexpr double kTolerance = 1e-7;

using Matrix = std::vector<std::vector<double>>;

double Shrink(double value, double lambda) {
  if (value > lambda) {
    return value - lambda;
  }
  if (value < -lambda) {
    return value + lambda;
  }
  return 0.0;
}

// The lasso on the rows `rows` of standardized x, centered on those rows;
// `beta` is the warm start and the result.
void Descend(const Matrix& x, const std::vector<double>& y,
             const std::vector<size_t>& rows, double lambda,
             std::vector<double>* beta, std::vector<double>* x_mean,
             double* y_mean) {
  const size_t p = beta->size();
  const double n = static_cast<double>(rows.size());
  x_mean->assign(p, 0.0);
  *y_mean = 0.0;
  for (size_t r : rows) {
    *y_mean += y[r];
    for (size_t j = 0; j < p; ++j) {
      (*x_mean)[j] += x[r][j];
    }
  }
  *y_mean /= n;
  for (double& m : *x_mean) {
    m /= n;
  }
  std::vector<double> norm(p, 0.0);
  std::vector<double> residual(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    double fitted = 0.0;
    for (size_t j = 0; j < p; ++j) {
      const double centered = x[rows[i]][j] - (*x_mean)[j];
      norm[j] += centered * centered / n;
      fitted += (*beta)[j] * centered;
    }
    residual[i] = y[rows[i]] - *y_mean - fitted;
  }
  for (int sweep = 0; sweep < kSweeps; ++sweep) {
    double moved = 0.0;
    for (size_t j = 0; j < p; ++j) {
      if (norm[j] <= 0.0) {
        (*beta)[j] = 0.0;
        continue;
      }
      double rho = 0.0;
      for (size_t i = 0; i < rows.size(); ++i) {
        rho += (x[rows[i]][j] - (*x_mean)[j]) * residual[i];
      }
      rho = rho / n + norm[j] * (*beta)[j];
      const double next = Shrink(rho, lambda) / norm[j];
      const double delta = next - (*beta)[j];
      if (delta != 0.0) {
        for (size_t i = 0; i < rows.size(); ++i) {
          residual[i] -= delta * (x[rows[i]][j] - (*x_mean)[j]);
        }
        (*beta)[j] = next;
        moved = std::max(moved, std::abs(delta));
      }
    }
    if (moved < kTolerance) {
      break;
    }
  }
}

}  // namespace

LassoFit FitLasso(const Matrix& raw, const std::vector<double>& y,
                  size_t folds, uint64_t seed) {
  LassoFit fit;
  const size_t n = raw.size();
  const size_t p = n == 0 ? 0 : raw[0].size();
  fit.coefficients.assign(p, 0.0);
  if (n == 0 || p == 0) {
    return fit;
  }
  Matrix x = raw;
  for (size_t j = 0; j < p; ++j) {
    double mean = 0.0;
    for (size_t i = 0; i < n; ++i) {
      mean += raw[i][j];
    }
    mean /= static_cast<double>(n);
    double var = 0.0;
    for (size_t i = 0; i < n; ++i) {
      var += (raw[i][j] - mean) * (raw[i][j] - mean);
    }
    const double sd = std::sqrt(var / static_cast<double>(n));
    for (size_t i = 0; i < n; ++i) {
      x[i][j] = sd > 0.0 ? (raw[i][j] - mean) / sd : 0.0;
    }
  }
  double y_mean = 0.0;
  for (double v : y) {
    y_mean += v;
  }
  y_mean /= static_cast<double>(n);
  double lambda_max = 0.0;
  for (size_t j = 0; j < p; ++j) {
    double dot = 0.0;
    for (size_t i = 0; i < n; ++i) {
      dot += x[i][j] * (y[i] - y_mean);
    }
    lambda_max = std::max(lambda_max, std::abs(dot) / static_cast<double>(n));
  }
  if (!(lambda_max > 0.0)) {
    return fit;
  }
  std::vector<double> path(kPath);
  for (size_t k = 0; k < kPath; ++k) {
    path[k] = lambda_max * std::pow(kPathRatio, static_cast<double>(k) /
                                                    static_cast<double>(kPath - 1));
  }
  std::vector<size_t> all(n);
  for (size_t i = 0; i < n; ++i) {
    all[i] = i;
  }
  std::vector<double> x_mean;
  double fitted_mean = 0.0;
  if (n < 3) {
    fit.lambda = lambda_max / 10.0;
    Descend(x, y, all, fit.lambda, &fit.coefficients, &x_mean, &fitted_mean);
    return fit;
  }

  const size_t k_folds = std::max<size_t>(2, std::min(folds, n));
  std::vector<size_t> order = all;
  Random64 random(seed);
  for (size_t i = n; i > 1; --i) {
    std::swap(order[i - 1], order[random.Uniform(i)]);
  }
  std::vector<double> error(kPath, 0.0);
  for (size_t f = 0; f < k_folds; ++f) {
    std::vector<size_t> train;
    std::vector<size_t> test;
    for (size_t i = 0; i < n; ++i) {
      (i % k_folds == f ? test : train).push_back(order[i]);
    }
    std::vector<double> beta(p, 0.0);
    for (size_t k = 0; k < kPath; ++k) {
      Descend(x, y, train, path[k], &beta, &x_mean, &fitted_mean);
      for (size_t r : test) {
        double predicted = fitted_mean;
        for (size_t j = 0; j < p; ++j) {
          predicted += beta[j] * (x[r][j] - x_mean[j]);
        }
        error[k] += (y[r] - predicted) * (y[r] - predicted);
      }
    }
  }
  size_t best = 0;
  for (size_t k = 1; k < kPath; ++k) {
    if (error[k] < error[best]) {
      best = k;
    }
  }
  for (size_t k = 0; k <= best; ++k) {
    Descend(x, y, all, path[k], &fit.coefficients, &x_mean, &fitted_mean);
  }
  fit.lambda = path[best];
  fit.error = error[best] / static_cast<double>(n);
  return fit;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
