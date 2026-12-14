#pragma once

#include <cstdint>
#include <vector>

#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// A Gaussian process on points of the unit cube, as the LLSM tuner has it
// (src/llsm/tuning/bo.py): a constant times a Matern 5/2 kernel with one
// length scale per dimension, plus white noise, on standardized values. The
// hyperparameters maximize the marginal likelihood: Adam on their logarithms
// with the analytic gradient, from the defaults and two random starts,
// within the bounds bo.py gives scikit-learn.
class GaussianProcess {
 public:
  // Fails when the points are empty or of different lengths.
  Status Fit(const std::vector<std::vector<double>>& x,
             const std::vector<double>& y, uint64_t seed);

  // The posterior mean and standard deviation of the latent function at
  // `point`, in the units of y.
  void Predict(const std::vector<double>& point, double* mean,
               double* sd) const;

  double log_likelihood() const { return log_likelihood_; }
  double signal() const { return signal_; }
  double noise() const { return noise_; }
  const std::vector<double>& length_scales() const { return length_; }

  // The log marginal likelihood of the fitted points at `theta` (log signal,
  // log length scales, log noise) and, if `gradient` is not null, its
  // gradient.
  double LogLikelihood(const std::vector<double>& theta,
                       std::vector<double>* gradient) const;

 private:
  bool Factor(const std::vector<double>& theta);

  std::vector<std::vector<double>> x_;
  std::vector<double> y_;
  double y_mean_ = 0.0;
  double y_scale_ = 1.0;
  double signal_ = 1.0;
  double noise_ = 1e-2;
  std::vector<double> length_;
  // The Cholesky factor of the kernel matrix (lower), and K^-1 y.
  std::vector<std::vector<double>> chol_;
  std::vector<double> alpha_;
  double log_likelihood_ = 0.0;
};

// Expected improvement over `best` by at least `xi` of a normal with this
// mean and standard deviation.
double ExpectedImprovement(double mean, double sd, double best, double xi);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
