#include "plugin/auto_tune/methods/math/gp.h"

#include <algorithm>
#include <cmath>
#include <limits>

#include "plugin/auto_tune/space.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr double kSqrt5 = 2.23606797749978969640;
constexpr double kLog2Pi = 1.83787706640934548356;
constexpr double kMinSignal = 1e-3;
constexpr double kMaxSignal = 1e3;
constexpr double kMinLength = 1e-2;
constexpr double kMaxLength = 1e2;
constexpr double kMinNoise = 1e-6;
constexpr double kMaxNoise = 1.0;
constexpr double kStartLength = 0.3;
constexpr double kStartNoise = 1e-2;
constexpr int kSteps = 300;
constexpr int kStarts = 3;
constexpr double kRate = 0.05;
constexpr double kBeta1 = 0.9;
constexpr double kBeta2 = 0.999;
constexpr double kEpsilon = 1e-8;

using Matrix = std::vector<std::vector<double>>;

double Squared(double v) { return v * v; }

// r^2 between two points under the length scales.
double Distance2(const std::vector<double>& a, const std::vector<double>& b,
                 const std::vector<double>& length) {
  double sum = 0.0;
  for (size_t j = 0; j < a.size(); ++j) {
    sum += Squared((a[j] - b[j]) / length[j]);
  }
  return sum;
}

double Matern(double r) {
  return (1.0 + kSqrt5 * r + 5.0 * r * r / 3.0) * std::exp(-kSqrt5 * r);
}

// Lower Cholesky factor of `a`; false when it is not positive definite.
bool Cholesky(const Matrix& a, Matrix* l) {
  const size_t n = a.size();
  l->assign(n, std::vector<double>(n, 0.0));
  for (size_t i = 0; i < n; ++i) {
    for (size_t j = 0; j <= i; ++j) {
      double sum = a[i][j];
      for (size_t k = 0; k < j; ++k) {
        sum -= (*l)[i][k] * (*l)[j][k];
      }
      if (i == j) {
        if (!(sum > 0.0)) {
          return false;
        }
        (*l)[i][i] = std::sqrt(sum);
      } else {
        (*l)[i][j] = sum / (*l)[j][j];
      }
    }
  }
  return true;
}

// Solves L v = b.
std::vector<double> Forward(const Matrix& l, const std::vector<double>& b) {
  std::vector<double> v(b.size());
  for (size_t i = 0; i < b.size(); ++i) {
    double sum = b[i];
    for (size_t k = 0; k < i; ++k) {
      sum -= l[i][k] * v[k];
    }
    v[i] = sum / l[i][i];
  }
  return v;
}

// Solves L^T v = b.
std::vector<double> Backward(const Matrix& l, const std::vector<double>& b) {
  const size_t n = b.size();
  std::vector<double> v(n);
  for (size_t i = n; i > 0; --i) {
    double sum = b[i - 1];
    for (size_t k = i; k < n; ++k) {
      sum -= l[k][i - 1] * v[k];
    }
    v[i - 1] = sum / l[i - 1][i - 1];
  }
  return v;
}

double Uniform(Random64* random, double low, double high) {
  return low + (high - low) * Unit(random);
}

}  // namespace

bool GaussianProcess::Factor(const std::vector<double>& theta) {
  const size_t n = x_.size();
  const size_t d = n == 0 ? 0 : x_[0].size();
  signal_ = std::exp(theta[0]);
  length_.resize(d);
  for (size_t j = 0; j < d; ++j) {
    length_[j] = std::exp(theta[1 + j]);
  }
  noise_ = std::exp(theta[1 + d]);
  Matrix k(n, std::vector<double>(n));
  for (size_t a = 0; a < n; ++a) {
    for (size_t b = 0; b <= a; ++b) {
      k[a][b] = k[b][a] =
          signal_ * Matern(std::sqrt(Distance2(x_[a], x_[b], length_)));
    }
    k[a][a] += noise_;
  }
  if (!Cholesky(k, &chol_)) {
    return false;
  }
  alpha_ = Backward(chol_, Forward(chol_, y_));
  return true;
}

double GaussianProcess::LogLikelihood(const std::vector<double>& theta,
                                      std::vector<double>* gradient) const {
  GaussianProcess model = *this;
  if (!model.Factor(theta)) {
    return -std::numeric_limits<double>::infinity();
  }
  const size_t n = x_.size();
  const size_t d = n == 0 ? 0 : x_[0].size();
  double value = -0.5 * static_cast<double>(n) * kLog2Pi;
  for (size_t i = 0; i < n; ++i) {
    value -= 0.5 * y_[i] * model.alpha_[i] + std::log(model.chol_[i][i]);
  }
  if (gradient == nullptr) {
    return value;
  }
  Matrix inverse_l(n, std::vector<double>(n, 0.0));
  for (size_t c = 0; c < n; ++c) {
    std::vector<double> unit(n, 0.0);
    unit[c] = 1.0;
    const std::vector<double> column = Forward(model.chol_, unit);
    for (size_t r = 0; r < n; ++r) {
      inverse_l[r][c] = column[r];
    }
  }
  gradient->assign(theta.size(), 0.0);
  for (size_t a = 0; a < n; ++a) {
    for (size_t b = 0; b <= a; ++b) {
      double k_inverse = 0.0;
      for (size_t m = a; m < n; ++m) {
        k_inverse += inverse_l[m][a] * inverse_l[m][b];
      }
      const double w = model.alpha_[a] * model.alpha_[b] - k_inverse;
      const double weight = a == b ? 0.5 * w : w;
      const double r =
          std::sqrt(Distance2(x_[a], x_[b], model.length_));
      (*gradient)[0] += weight * model.signal_ * Matern(r);
      const double scale = model.signal_ * (5.0 / 3.0) * (1.0 + kSqrt5 * r) *
                           std::exp(-kSqrt5 * r);
      for (size_t j = 0; j < d; ++j) {
        (*gradient)[1 + j] +=
            weight * scale * Squared((x_[a][j] - x_[b][j]) / model.length_[j]);
      }
      if (a == b) {
        (*gradient)[1 + d] += weight * model.noise_;
      }
    }
  }
  return value;
}

Status GaussianProcess::Fit(const std::vector<std::vector<double>>& x,
                            const std::vector<double>& y, uint64_t seed) {
  if (x.empty() || x.size() != y.size()) {
    return Status::InvalidArgument("a Gaussian process needs points");
  }
  const size_t d = x[0].size();
  for (const std::vector<double>& point : x) {
    if (point.size() != d) {
      return Status::InvalidArgument("points of different lengths");
    }
  }
  x_ = x;
  y_mean_ = 0.0;
  for (double v : y) {
    y_mean_ += v;
  }
  y_mean_ /= static_cast<double>(y.size());
  double var = 0.0;
  for (double v : y) {
    var += Squared(v - y_mean_);
  }
  y_scale_ = std::sqrt(var / static_cast<double>(y.size()));
  if (!(y_scale_ > 0.0)) {
    y_scale_ = 1.0;
  }
  y_.resize(y.size());
  for (size_t i = 0; i < y.size(); ++i) {
    y_[i] = (y[i] - y_mean_) / y_scale_;
  }

  std::vector<double> low(d + 2);
  std::vector<double> high(d + 2);
  low[0] = std::log(kMinSignal);
  high[0] = std::log(kMaxSignal);
  for (size_t j = 0; j < d; ++j) {
    low[1 + j] = std::log(kMinLength);
    high[1 + j] = std::log(kMaxLength);
  }
  low[1 + d] = std::log(kMinNoise);
  high[1 + d] = std::log(kMaxNoise);

  Random64 random(seed);
  std::vector<double> best;
  double best_value = -std::numeric_limits<double>::infinity();
  for (int start = 0; start < kStarts; ++start) {
    std::vector<double> theta(d + 2);
    if (start == 0) {
      theta[0] = 0.0;
      for (size_t j = 0; j < d; ++j) {
        theta[1 + j] = std::log(kStartLength);
      }
      theta[1 + d] = std::log(kStartNoise);
    } else {
      theta[0] = Uniform(&random, std::log(0.1), std::log(10.0));
      for (size_t j = 0; j < d; ++j) {
        theta[1 + j] = Uniform(&random, std::log(0.05), std::log(2.0));
      }
      theta[1 + d] = Uniform(&random, std::log(1e-4), std::log(1e-1));
    }
    std::vector<double> m(theta.size(), 0.0);
    std::vector<double> v(theta.size(), 0.0);
    std::vector<double> gradient;
    for (int step = 1; step <= kSteps; ++step) {
      const double value = LogLikelihood(theta, &gradient);
      if (value > best_value) {
        best_value = value;
        best = theta;
      }
      if (!std::isfinite(value)) {
        break;
      }
      const double c1 = 1.0 - std::pow(kBeta1, step);
      const double c2 = 1.0 - std::pow(kBeta2, step);
      for (size_t i = 0; i < theta.size(); ++i) {
        m[i] = kBeta1 * m[i] + (1.0 - kBeta1) * gradient[i];
        v[i] = kBeta2 * v[i] + (1.0 - kBeta2) * gradient[i] * gradient[i];
        theta[i] += kRate * (m[i] / c1) / (std::sqrt(v[i] / c2) + kEpsilon);
        theta[i] = std::clamp(theta[i], low[i], high[i]);
      }
    }
  }
  if (best.empty() || !Factor(best)) {
    std::vector<double> fallback(d + 2, 0.0);
    fallback[1 + d] = std::log(kMaxNoise);
    if (!Factor(fallback)) {
      return Status::Aborted("the kernel matrix is not positive definite");
    }
    best_value = LogLikelihood(fallback, nullptr);
  }
  log_likelihood_ = best_value;
  return Status::OK();
}

void GaussianProcess::Predict(const std::vector<double>& point, double* mean,
                              double* sd) const {
  const size_t n = x_.size();
  std::vector<double> k(n);
  double m = 0.0;
  for (size_t a = 0; a < n; ++a) {
    k[a] = signal_ * Matern(std::sqrt(Distance2(point, x_[a], length_)));
    m += k[a] * alpha_[a];
  }
  const std::vector<double> v = Forward(chol_, k);
  double var = signal_;
  for (double e : v) {
    var -= e * e;
  }
  *mean = y_mean_ + y_scale_ * m;
  *sd = y_scale_ * std::sqrt(std::max(var, 0.0));
}

double ExpectedImprovement(double mean, double sd, double best, double xi) {
  const double gain = mean - best - xi;
  if (!(sd > 1e-12)) {
    return std::max(gain, 0.0);
  }
  const double z = gain / sd;
  const double cdf = 0.5 * std::erfc(-z / std::sqrt(2.0));
  const double pdf = std::exp(-0.5 * z * z) / std::sqrt(2.0 * 3.14159265358979323846);
  return gain * cdf + sd * pdf;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
