#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>

#include "plugin/auto_tune/methods/math/design.h"
#include "plugin/auto_tune/methods/methods.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr size_t kGrid = 4;
constexpr size_t kMinTrajectories = 2;
constexpr size_t kCandidatesPerTrajectory = 10;
constexpr size_t kMaxCandidates = 40;
constexpr size_t kRejectedPerCandidate = 50;

struct Trajectory {
  // Grid levels of every dimension at each point.
  std::vector<std::vector<size_t>> points;
  // The factor that moves into each point after the first.
  std::vector<size_t> order;
};

// Morris elementary effects (Morris 1991) on trajectories chosen for spread
// (Campolongo, Cariboni and Saltelli 2007), as llsm.screening.morris does
// them. Every knob gets a grid: four levels for a number, at 0, 1/3, 2/3 and
// 1 of the space's scale, and its levels for a choice or boolean. A
// trajectory starts at a random grid point and moves one factor at a time in
// a random order: a knob with an even number of levels moves half of them
// (0 <-> 2 and 1 <-> 3, or a flip), one with an odd number to another level
// at random. Of 10 times as many trajectories as run, each with every point
// accepted by validation, the most spread-out set runs. An elementary effect
// is the log change of one step, signed from the knob's lower level to its
// higher one (false to true); a knob's importance is mu*, the mean absolute
// effect, its direction the sign of mu, the mean effect. When the budget
// holds fewer than two trajectories of one factor per knob, knobs share
// factors as Campolongo et al. group them: budget / 2 - 1 factors, contiguous
// runs of the knobs sorted by group, each knob getting its factor's mu*
// divided by the factor's size.
class MorrisSelector : public KnobSelector {
 public:
  const char* Name() const override { return "morris"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    const Space& space = *context.space;
    *ranked = Unranked(space);
    const size_t d = space.dimensions.size();
    if (d == 0) {
      return Status::OK();
    }
    const uint64_t budget =
        std::min(context.budget, context.trials->remaining());
    size_t factors = d;
    size_t wanted = static_cast<size_t>(budget / (d + 1));
    if (wanted < kMinTrajectories) {
      const size_t per = static_cast<size_t>(budget / kMinTrajectories);
      factors = per > 1 ? std::min(d, per - 1) : 0;
      wanted = kMinTrajectories;
    }
    if (factors < 2) {
      return Status::Incomplete(
          "the budget is below two trajectories of two factors",
          std::to_string(kMinTrajectories * 3) + " trials");
    }
    const std::vector<size_t> factor_of = Assign(space, factors);
    std::vector<size_t> counts(d);
    for (size_t i = 0; i < d; ++i) {
      counts[i] = space.dimensions[i].levels.empty()
                      ? kGrid
                      : space.dimensions[i].levels.size();
    }

    Random64 random(context.seed);
    const size_t candidates =
        std::min(kMaxCandidates, kCandidatesPerTrajectory * wanted);
    std::vector<Trajectory> pool;
    size_t rejected = 0;
    while (pool.size() < candidates &&
           rejected < kRejectedPerCandidate * candidates) {
      Trajectory trajectory = Draw(counts, factor_of, factors, &random);
      if (Accepted(context, trajectory)) {
        pool.push_back(std::move(trajectory));
      } else {
        ++rejected;
      }
    }
    if (pool.empty()) {
      return Status::Incomplete("validation refuses every trajectory");
    }

    MethodTrials trials(context);
    std::vector<std::vector<double>> effects(factors);
    Status s;
    for (size_t chosen :
         SpreadOut(pool, counts, std::min(wanted, pool.size()))) {
      const Trajectory& trajectory = pool[chosen];
      double before = std::numeric_limits<double>::quiet_NaN();
      for (size_t step = 0; step < trajectory.points.size(); ++step) {
        const TrialResult* result = nullptr;
        s = trials.Run(ChangeOf(context, trajectory.points[step]), &result);
        if (!s.ok()) {
          break;
        }
        const double score = Response(*context.objective, *result);
        if (step > 0 && !std::isnan(score) && !std::isnan(before)) {
          const size_t factor = trajectory.order[step - 1];
          const bool up = Rose(space, factor_of, factor,
                               trajectory.points[step - 1],
                               trajectory.points[step]);
          effects[factor].push_back(up ? score - before : before - score);
        }
        before = score;
      }
      if (!s.ok()) {
        break;
      }
    }

    std::vector<size_t> sizes(factors, 0);
    for (size_t factor : factor_of) {
      ++sizes[factor];
    }
    for (size_t i = 0; i < d; ++i) {
      const std::vector<double>& found = effects[factor_of[i]];
      if (found.empty()) {
        continue;
      }
      double mu_star = 0.0;
      double mu = 0.0;
      for (double effect : found) {
        mu_star += std::abs(effect) / static_cast<double>(found.size());
        mu += effect / static_cast<double>(found.size());
      }
      RankedKnob& out = (*ranked)[i];
      out.importance = mu_star / static_cast<double>(sizes[factor_of[i]]);
      const Dimension& dimension = space.dimensions[i];
      if (sizes[factor_of[i]] == 1 &&
          (dimension.levels.empty() ||
           dimension.knob->kind == KnobKind::kBool)) {
        out.direction = mu > 0 ? 1 : (mu < 0 ? -1 : 0);
      }
    }
    SortRanked(ranked);
    return s;
  }

 private:
  // The factor of each dimension: its own when there are as many factors as
  // dimensions; otherwise contiguous runs of the dimensions sorted by knob
  // group.
  static std::vector<size_t> Assign(const Space& space, size_t factors) {
    const size_t d = space.dimensions.size();
    std::vector<size_t> factor_of(d);
    std::vector<size_t> order(d);
    std::iota(order.begin(), order.end(), 0);
    if (factors < d) {
      std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        return space.dimensions[a].knob->group <
               space.dimensions[b].knob->group;
      });
    }
    for (size_t p = 0; p < d; ++p) {
      factor_of[order[p]] = p * factors / d;
    }
    return factor_of;
  }

  static Trajectory Draw(const std::vector<size_t>& counts,
                         const std::vector<size_t>& factor_of, size_t factors,
                         Random64* random) {
    std::vector<size_t> point(counts.size());
    for (size_t i = 0; i < counts.size(); ++i) {
      point[i] = random->Uniform(counts[i]);
    }
    Trajectory trajectory;
    trajectory.order = Permutation(factors, random);
    trajectory.points.push_back(point);
    for (size_t factor : trajectory.order) {
      for (size_t i = 0; i < counts.size(); ++i) {
        if (factor_of[i] == factor) {
          point[i] = Partner(point[i], counts[i], random);
        }
      }
      trajectory.points.push_back(point);
    }
    return trajectory;
  }

  static size_t Partner(size_t level, size_t count, Random64* random) {
    if (count < 2) {
      return level;
    }
    if (count % 2 == 0) {
      return (level + count / 2) % count;
    }
    const size_t other = random->Uniform(count - 1);
    return other >= level ? other + 1 : other;
  }

  static double Position(const Dimension& dimension, size_t level) {
    if (dimension.levels.empty()) {
      return static_cast<double>(level) / static_cast<double>(kGrid - 1);
    }
    return (static_cast<double>(level) + 0.5) /
           static_cast<double>(dimension.levels.size());
  }

  static Settings ChangeOf(const MethodContext& context,
                           const std::vector<size_t>& point) {
    const Space& space = *context.space;
    std::vector<double> u(point.size());
    for (size_t i = 0; i < point.size(); ++i) {
      u[i] = Position(space.dimensions[i], point[i]);
    }
    return ChangeAt(space, context.trials->current(), u);
  }

  static bool Accepted(const MethodContext& context,
                       const Trajectory& trajectory) {
    for (const std::vector<size_t>& point : trajectory.points) {
      if (!Runnable(Validate(context.trials->current(),
                             ChangeOf(context, point), context.machine,
                             context.policy))) {
        return false;
      }
    }
    return true;
  }

  // Whether `factor` moved up from `before` to `after`, judged by its first
  // knob: a number's or choice's level, a boolean to true.
  static bool Rose(const Space& space, const std::vector<size_t>& factor_of,
                   size_t factor, const std::vector<size_t>& before,
                   const std::vector<size_t>& after) {
    for (size_t i = 0; i < factor_of.size(); ++i) {
      if (factor_of[i] != factor) {
        continue;
      }
      const Dimension& dimension = space.dimensions[i];
      if (dimension.knob->kind == KnobKind::kBool) {
        return dimension.levels[after[i]] == "true";
      }
      return after[i] > before[i];
    }
    return true;
  }

  // The indices of `keep` trajectories of `pool` whose summed squared
  // distances are largest, chosen greedily: the farthest pair, then the one
  // farthest from those chosen. The distance of two trajectories is the sum
  // of the distances between their points, each level scaled to [0, 1].
  static std::vector<size_t> SpreadOut(const std::vector<Trajectory>& pool,
                                       const std::vector<size_t>& counts,
                                       size_t keep) {
    const size_t m = pool.size();
    if (keep >= m) {
      std::vector<size_t> all(m);
      std::iota(all.begin(), all.end(), 0);
      return all;
    }
    std::vector<std::vector<double>> squared(m, std::vector<double>(m, 0.0));
    for (size_t a = 0; a < m; ++a) {
      for (size_t b = a + 1; b < m; ++b) {
        double distance = 0.0;
        for (const std::vector<size_t>& p : pool[a].points) {
          for (const std::vector<size_t>& q : pool[b].points) {
            double sum = 0.0;
            for (size_t i = 0; i < counts.size(); ++i) {
              const double scale =
                  counts[i] > 1 ? static_cast<double>(counts[i] - 1) : 1.0;
              const double delta = (static_cast<double>(p[i]) -
                                    static_cast<double>(q[i])) /
                                   scale;
              sum += delta * delta;
            }
            distance += std::sqrt(sum);
          }
        }
        squared[a][b] = squared[b][a] = distance * distance;
      }
    }
    std::vector<size_t> chosen;
    size_t first = 0;
    size_t second = 1;
    for (size_t a = 0; a < m; ++a) {
      for (size_t b = a + 1; b < m; ++b) {
        if (squared[a][b] > squared[first][second]) {
          first = a;
          second = b;
        }
      }
    }
    chosen.push_back(first);
    chosen.push_back(second);
    std::vector<bool> taken(m, false);
    taken[first] = taken[second] = true;
    while (chosen.size() < keep) {
      size_t best = m;
      double best_sum = -1.0;
      for (size_t c = 0; c < m; ++c) {
        if (taken[c]) {
          continue;
        }
        double sum = 0.0;
        for (size_t t : chosen) {
          sum += squared[c][t];
        }
        if (sum > best_sum) {
          best = c;
          best_sum = sum;
        }
      }
      taken[best] = true;
      chosen.push_back(best);
    }
    return chosen;
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewMorrisSelector() {
  return std::unique_ptr<KnobSelector>(new MorrisSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
