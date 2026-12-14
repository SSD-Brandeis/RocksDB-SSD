#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <numeric>
#include <set>

#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/methods/math/design.h"
#include "plugin/auto_tune/methods/math/gp.h"
#include "plugin/auto_tune/methods/methods.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// The rules of the LLSM tuner (src/llsm/tuning/bo.py and study.py).
constexpr double kInitShare = 0.25;
constexpr size_t kUniform = 2000;
constexpr size_t kLocal = 200;
constexpr size_t kTop = 5;
constexpr double kSteps[] = {0.05, 0.15};
constexpr double kXi = 0.01;
constexpr double kBelowOne = 1.0 - 1e-9;
constexpr int kDrawRounds = 100;
constexpr uint64_t kAttemptsPerTrial = 10;

struct Observations {
  std::vector<std::vector<double>> x;
  std::vector<double> y;
};

// Bayesian optimization of the selected knobs on the unit cube: a Gaussian
// process on the log score (methods/math/gp.h) and expected improvement over
// the best posterior mean among the measured points. It starts from every
// earlier trial of this tuning that changed only the selected knobs (the
// baseline, a screening's single-knob moves), then a Latin hypercube of a
// quarter of its budget, then one point at a time. Candidates are uniform
// draws plus small moves around the best points; the best runnable one runs.
// Trials that ran but did not finish count at the worst score seen.
class GpBoTuner : public Tuner {
 public:
  const char* Name() const override { return "gp_bo"; }

  Status Tune(const MethodContext& context) override {
    const Space& space = *context.space;
    const size_t d = space.dimensions.size();
    if (d == 0 || context.budget == 0) {
      return Status::OK();
    }
    const Settings& current = context.trials->current();
    Random64 random(context.seed);
    MethodTrials trials(context);
    const size_t init = static_cast<size_t>(
        std::ceil(kInitShare * static_cast<double>(context.budget)));
    const std::vector<std::vector<double>> start =
        LatinHypercube(init, d, &random);
    size_t started = 0;
    for (uint64_t attempt = 0;
         !trials.spent() && attempt < context.budget * kAttemptsPerTrial;
         ++attempt) {
      const Observations seen = Observe(context);
      Settings change;
      if (started < start.size()) {
        change = Repaired(context, start[started++], &random);
      } else if (seen.x.size() < 2) {
        Status s = DrawChange(space, current, context.machine, context.policy,
                              kDrawRounds, &random, &change);
        if (!s.ok()) {
          change.clear();
        }
      } else {
        change = Suggest(context, seen, attempt, &random);
      }
      if (change.empty()) {
        continue;
      }
      const TrialResult* result = nullptr;
      Status s = trials.Run(change, &result);
      if (s.IsIncomplete()) {
        return Status::OK();
      }
      if (!s.ok()) {
        return s;
      }
    }
    return Status::OK();
  }

 private:
  // Every trial so far that changed only the tuned knobs (beyond what
  // CompleteChange adds), as points of the cube; repeats of one change are
  // averaged.
  static Observations Observe(const MethodContext& context) {
    const Space& space = *context.space;
    const Settings& current = context.trials->current();
    std::set<std::string> tuned;
    for (const Dimension& dimension : space.dimensions) {
      tuned.insert(dimension.knob->name);
    }
    std::map<std::string, std::pair<std::vector<double>, std::vector<double>>>
        points;
    std::vector<std::string> order;
    double floor = std::numeric_limits<double>::infinity();
    for (const TrialResult* trial : context.trials->results()) {
      if (trial->outcome == TrialResult::Outcome::kInvalid) {
        continue;
      }
      Settings own;
      for (const std::pair<const std::string, std::string>& entry :
           trial->change) {
        if (tuned.count(entry.first) > 0) {
          own.insert(entry);
        }
      }
      if (CompleteChange(current, own) != trial->change) {
        continue;
      }
      const Settings merged = Merge(current, trial->change);
      std::vector<double> x(space.dimensions.size(), 0.5);
      for (size_t j = 0; j < space.dimensions.size(); ++j) {
        const Settings::const_iterator value =
            merged.find(space.dimensions[j].knob->name);
        double u = 0.5;
        if (value != merged.end() &&
            space.dimensions[j].Position(value->second, &u)) {
          x[j] = u;
        }
      }
      const double y = Response(*context.objective, *trial);
      if (!std::isnan(y)) {
        floor = std::min(floor, y);
      }
      const std::string key = ChangeKey(trial->change);
      if (points.count(key) == 0) {
        order.push_back(key);
        points[key].first = x;
      }
      points[key].second.push_back(y);
    }
    Observations seen;
    for (const std::string& key : order) {
      double sum = 0.0;
      for (double y : points[key].second) {
        sum += std::isnan(y) ? floor : y;
      }
      if (!std::isfinite(sum)) {
        continue;
      }
      seen.x.push_back(points[key].first);
      seen.y.push_back(sum / static_cast<double>(points[key].second.size()));
    }
    return seen;
  }

  // The change at `u`, its knobs named in validation errors drawn again until
  // it is accepted; empty if none is.
  static Settings Repaired(const MethodContext& context,
                           std::vector<double> u, Random64* random) {
    const Space& space = *context.space;
    const Settings& current = context.trials->current();
    std::map<std::string, size_t> index;
    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      index[space.dimensions[i].knob->name] = i;
    }
    for (int round = 0; round < kDrawRounds; ++round) {
      const Settings change = ChangeAt(space, current, u);
      const std::vector<Issue> issues =
          Validate(current, change, context.machine, context.policy);
      if (Runnable(issues)) {
        return change;
      }
      for (const Issue& issue : issues) {
        if (issue.severity != Severity::kError) {
          continue;
        }
        for (const std::string& knob : issue.knobs) {
          const std::map<std::string, size_t>::const_iterator found =
              index.find(knob);
          if (found != index.end()) {
            u[found->second] = Unit(random);
          }
        }
      }
    }
    return Settings();
  }

  static Settings Suggest(const MethodContext& context,
                          const Observations& seen, uint64_t attempt,
                          Random64* random) {
    const Space& space = *context.space;
    const Settings& current = context.trials->current();
    const size_t d = space.dimensions.size();
    GaussianProcess model;
    if (!model.Fit(seen.x, seen.y, context.seed + attempt).ok()) {
      return Settings();
    }
    double best = -std::numeric_limits<double>::infinity();
    for (const std::vector<double>& x : seen.x) {
      double mean = 0.0;
      double sd = 0.0;
      model.Predict(x, &mean, &sd);
      best = std::max(best, mean);
    }
    std::vector<std::vector<double>> candidates;
    for (size_t i = 0; i < kUniform; ++i) {
      std::vector<double> u(d);
      for (double& v : u) {
        v = Unit(random);
      }
      candidates.push_back(std::move(u));
    }
    std::vector<size_t> order(seen.y.size());
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(),
                     [&](size_t a, size_t b) { return seen.y[a] > seen.y[b]; });
    for (size_t t = 0; t < std::min(kTop, order.size()); ++t) {
      for (double step : kSteps) {
        for (size_t i = 0; i < kLocal; ++i) {
          std::vector<double> u = seen.x[order[t]];
          for (double& v : u) {
            v = std::clamp(v + step * Normal(random), 0.0, kBelowOne);
          }
          candidates.push_back(std::move(u));
        }
      }
    }
    std::vector<std::pair<double, size_t>> gains;
    gains.reserve(candidates.size());
    for (size_t i = 0; i < candidates.size(); ++i) {
      double mean = 0.0;
      double sd = 0.0;
      model.Predict(candidates[i], &mean, &sd);
      gains.emplace_back(ExpectedImprovement(mean, sd, best, kXi), i);
    }
    std::stable_sort(gains.begin(), gains.end(),
                     [](const std::pair<double, size_t>& a,
                        const std::pair<double, size_t>& b) {
                       return a.first > b.first;
                     });
    std::set<std::string> ran;
    for (const TrialResult* trial : context.trials->results()) {
      ran.insert(ChangeKey(trial->change));
    }
    for (const std::pair<double, size_t>& gain : gains) {
      const Settings change = ChangeAt(space, current, candidates[gain.second]);
      if (change.empty() ||
          ran.count(ChangeKey(CompleteChange(current, change))) > 0) {
        continue;
      }
      if (Runnable(Validate(current, change, context.machine, context.policy))) {
        return change;
      }
    }
    return Settings();
  }
};

}  // namespace

std::unique_ptr<Tuner> NewGpBoTuner() {
  return std::unique_ptr<Tuner>(new GpBoTuner());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
