#include "plugin/auto_tune/methods/math/design.h"

#include <algorithm>
#include <cmath>

#include "plugin/auto_tune/space.h"
#include "port/lang.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

bool Prime(size_t n) {
  if (n < 2) {
    return false;
  }
  for (size_t d = 2; d * d <= n; ++d) {
    if (n % d == 0) {
      return false;
    }
  }
  return true;
}

}  // namespace

const std::vector<size_t>& PlackettBurmanSizes() {
  STATIC_AVOID_DESTRUCTION(std::vector<size_t>, sizes){[] {
    std::vector<size_t> out;
    for (size_t q = 3; q < 84; q += 4) {
      if (Prime(q)) {
        out.push_back(q + 1);
      }
    }
    return out;
  }()};
  return sizes;
}

std::vector<std::vector<int>> PlackettBurman(size_t runs) {
  const std::vector<size_t>& sizes = PlackettBurmanSizes();
  if (std::find(sizes.begin(), sizes.end(), runs) == sizes.end()) {
    return {};
  }
  const size_t q = runs - 1;
  std::vector<int> generator(q, -1);
  generator[0] = 1;
  for (size_t x = 1; x < q; ++x) {
    generator[(x * x) % q] = 1;
  }
  std::vector<std::vector<int>> rows(runs, std::vector<int>(q, -1));
  for (size_t i = 0; i < q; ++i) {
    for (size_t j = 0; j < q; ++j) {
      rows[i][j] = generator[(j + q - i) % q];
    }
  }
  return rows;
}

std::vector<std::vector<double>> LatinHypercube(size_t runs, size_t dimensions,
                                                Random64* random) {
  std::vector<std::vector<double>> points(runs,
                                          std::vector<double>(dimensions));
  for (size_t d = 0; d < dimensions; ++d) {
    const std::vector<size_t> order = Permutation(runs, random);
    for (size_t i = 0; i < runs; ++i) {
      points[i][d] = (static_cast<double>(order[i]) + Unit(random)) /
                     static_cast<double>(runs);
    }
  }
  return points;
}

double WilsonLowerBound(uint64_t wins, uint64_t n, double z) {
  if (n == 0) {
    return 0.0;
  }
  const double count = static_cast<double>(n);
  const double p = static_cast<double>(wins) / count;
  const double z2 = z * z;
  const double center = p + z2 / (2.0 * count);
  const double spread =
      z * std::sqrt(p * (1.0 - p) / count + z2 / (4.0 * count * count));
  return std::max(0.0, (center - spread) / (1.0 + z2 / count));
}

double Normal(Random64* random) {
  double u = Unit(random);
  while (u <= 0.0) {
    u = Unit(random);
  }
  return std::sqrt(-2.0 * std::log(u)) *
         std::cos(2.0 * 3.14159265358979323846 * Unit(random));
}

std::vector<size_t> Permutation(size_t n, Random64* random) {
  std::vector<size_t> order(n);
  for (size_t i = 0; i < n; ++i) {
    order[i] = i;
  }
  for (size_t i = n; i > 1; --i) {
    std::swap(order[i - 1], order[random->Uniform(i)]);
  }
  return order;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
