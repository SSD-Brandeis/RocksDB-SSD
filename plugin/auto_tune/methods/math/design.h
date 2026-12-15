#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

class Random64;

namespace auto_tune {

// The run counts PlackettBurman builds: q + 1 for each prime q = 3 mod 4 up
// to 83.
const std::vector<size_t>& PlackettBurmanSizes();

// A Plackett-Burman design of `runs` rows and runs - 1 columns of +1 / -1,
// from Paley's construction: row i < runs - 1 is the generator shifted right
// by i, the generator being +1 at 0 and at the quadratic residues mod
// runs - 1; the last row is all -1. Its columns are orthogonal and balanced.
// Empty when `runs` is not one of PlackettBurmanSizes().
std::vector<std::vector<int>> PlackettBurman(size_t runs);

// `runs` points of [0, 1)^dimensions, one in each of `runs` equal slices of
// every axis.
std::vector<std::vector<double>> LatinHypercube(size_t runs, size_t dimensions,
                                                Random64* random);

// The lower end of the one-sided Wilson score interval of `wins` in `n` at
// normal quantile `z` (1.645 for 95%). Zero when n is zero.
double WilsonLowerBound(uint64_t wins, uint64_t n, double z);

// A standard normal draw.
double Normal(Random64* random);

// 0 .. n - 1 in a random order (Fisher-Yates).
std::vector<size_t> Permutation(size_t n, Random64* random);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
