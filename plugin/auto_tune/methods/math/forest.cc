#include "plugin/auto_tune/methods/math/forest.h"

#include <algorithm>
#include <utility>

#include "plugin/auto_tune/methods/math/design.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// A node whose mean squared error is below this is not split.
constexpr double kFlat = 1e-12;

double SquaredError(const RandomForest& forest,
                    const std::vector<std::vector<double>>& x,
                    const std::vector<double>& y) {
  double error = 0.0;
  for (size_t i = 0; i < y.size(); ++i) {
    const double residual = y[i] - forest.Predict(x[i]);
    error += residual * residual;
  }
  return error / static_cast<double>(y.size());
}

}  // namespace

class RandomForest::Builder {
 public:
  Builder(const std::vector<std::vector<double>>& x,
          const std::vector<double>& y, const ForestOptions& options,
          Random64* random, std::vector<Node>* nodes)
      : x_(x), y_(y), options_(options), random_(random), nodes_(nodes) {
    const size_t columns = x.empty() ? 0 : x[0].size();
    tries_ = std::max<size_t>(
        1, static_cast<size_t>(options.max_features *
                               static_cast<double>(columns)));
  }

  int32_t Grow(std::vector<size_t> rows) {
    const int32_t id = static_cast<int32_t>(nodes_->size());
    nodes_->push_back(Node());
    const double count = static_cast<double>(rows.size());
    double mean = 0.0;
    for (size_t r : rows) {
      mean += y_[r];
    }
    mean /= count;
    (*nodes_)[id].value = mean;
    double error = 0.0;
    for (size_t r : rows) {
      error += (y_[r] - mean) * (y_[r] - mean);
    }
    if (rows.size() < 2 * options_.min_leaf || error / count < kFlat) {
      return id;
    }

    bool found = false;
    size_t best_column = 0;
    double best_threshold = 0.0;
    double best_error = 0.0;
    size_t looked = 0;
    std::vector<size_t> sorted = rows;
    for (size_t column : Permutation(x_[0].size(), random_)) {
      if (found && looked >= tries_) {
        break;
      }
      std::sort(sorted.begin(), sorted.end(), [&](size_t a, size_t b) {
        return x_[a][column] < x_[b][column];
      });
      if (!(x_[sorted.front()][column] < x_[sorted.back()][column])) {
        continue;
      }
      ++looked;
      double left_sum = 0.0;
      double left_squares = 0.0;
      for (size_t i = 0; i + 1 < sorted.size(); ++i) {
        const double v = y_[sorted[i]] - mean;
        left_sum += v;
        left_squares += v * v;
        const size_t left = i + 1;
        const size_t right = sorted.size() - left;
        const double a = x_[sorted[i]][column];
        const double b = x_[sorted[i + 1]][column];
        if (left < options_.min_leaf || right < options_.min_leaf || !(a < b)) {
          continue;
        }
        const double right_sum = -left_sum;
        const double right_squares = error - left_squares;
        const double split_error =
            left_squares - left_sum * left_sum / static_cast<double>(left) +
            right_squares - right_sum * right_sum / static_cast<double>(right);
        if (!found || split_error < best_error) {
          found = true;
          best_column = column;
          best_error = split_error;
          best_threshold = a + (b - a) / 2.0;
          if (!(best_threshold < b)) {
            best_threshold = a;
          }
        }
      }
    }
    if (!found) {
      return id;
    }

    std::vector<size_t> left;
    std::vector<size_t> right;
    for (size_t r : rows) {
      (x_[r][best_column] <= best_threshold ? left : right).push_back(r);
    }
    rows.clear();
    sorted.clear();
    const int32_t left_id = Grow(std::move(left));
    const int32_t right_id = Grow(std::move(right));
    Node& node = (*nodes_)[id];
    node.left = left_id;
    node.right = right_id;
    node.column = best_column;
    node.threshold = best_threshold;
    return id;
  }

 private:
  const std::vector<std::vector<double>>& x_;
  const std::vector<double>& y_;
  const ForestOptions& options_;
  Random64* random_;
  std::vector<Node>* nodes_;
  size_t tries_ = 1;
};

void RandomForest::Fit(const std::vector<std::vector<double>>& x,
                       const std::vector<double>& y,
                       const ForestOptions& options, uint64_t seed) {
  trees_.clear();
  if (x.empty() || x.size() != y.size() || x[0].empty()) {
    return;
  }
  Random64 random(seed);
  trees_.resize(options.trees);
  for (std::vector<Node>& tree : trees_) {
    std::vector<size_t> rows(x.size());
    for (size_t& row : rows) {
      row = random.Uniform(x.size());
    }
    Builder builder(x, y, options, &random, &tree);
    builder.Grow(std::move(rows));
  }
}

double RandomForest::Predict(const std::vector<double>& row) const {
  if (trees_.empty()) {
    return 0.0;
  }
  double sum = 0.0;
  for (const std::vector<Node>& tree : trees_) {
    size_t at = 0;
    while (tree[at].left >= 0) {
      at = static_cast<size_t>(row[tree[at].column] <= tree[at].threshold
                                   ? tree[at].left
                                   : tree[at].right);
    }
    sum += tree[at].value;
  }
  return sum / static_cast<double>(trees_.size());
}

std::vector<double> PermutationImportance(
    const std::vector<std::vector<double>>& x, const std::vector<double>& y,
    const ForestOptions& options, size_t folds, size_t repeats,
    uint64_t seed) {
  const size_t n = y.size();
  const size_t columns = x.empty() ? 0 : x[0].size();
  std::vector<double> importance(columns, 0.0);
  if (folds < 2 || n < 2 * folds || repeats == 0) {
    return importance;
  }
  double mean = 0.0;
  for (double v : y) {
    mean += v / static_cast<double>(n);
  }
  double variance = 0.0;
  for (double v : y) {
    variance += (v - mean) * (v - mean) / static_cast<double>(n);
  }
  if (!(variance > 0.0)) {
    return importance;
  }
  Random64 random(seed);
  for (size_t repeat = 0; repeat < repeats; ++repeat) {
    const std::vector<size_t> order = Permutation(n, &random);
    for (size_t fold = 0; fold < folds; ++fold) {
      std::vector<std::vector<double>> train_x;
      std::vector<double> train_y;
      std::vector<std::vector<double>> test_x;
      std::vector<double> test_y;
      for (size_t i = 0; i < n; ++i) {
        if (i % folds == fold) {
          test_x.push_back(x[order[i]]);
          test_y.push_back(y[order[i]]);
        } else {
          train_x.push_back(x[order[i]]);
          train_y.push_back(y[order[i]]);
        }
      }
      RandomForest forest;
      forest.Fit(train_x, train_y, options, random.Next());
      const double base = SquaredError(forest, test_x, test_y);
      for (size_t column = 0; column < columns; ++column) {
        std::vector<std::vector<double>> shuffled = test_x;
        const std::vector<size_t> swap = Permutation(test_x.size(), &random);
        for (size_t i = 0; i < test_x.size(); ++i) {
          shuffled[i][column] = test_x[swap[i]][column];
        }
        importance[column] += SquaredError(forest, shuffled, test_y) - base;
      }
    }
  }
  const double count = static_cast<double>(repeats * folds);
  for (double& value : importance) {
    value /= count * variance;
  }
  return importance;
}

std::vector<double> PartialDependence(
    const RandomForest& forest,
    const std::vector<std::vector<double>>& background, size_t column,
    const std::vector<double>& positions) {
  std::vector<double> means(positions.size(), 0.0);
  if (background.empty()) {
    return means;
  }
  for (size_t p = 0; p < positions.size(); ++p) {
    double sum = 0.0;
    for (const std::vector<double>& point : background) {
      std::vector<double> row = point;
      row[column] = positions[p];
      sum += forest.Predict(row);
    }
    means[p] = sum / static_cast<double>(background.size());
  }
  return means;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
