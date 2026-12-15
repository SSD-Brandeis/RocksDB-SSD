#include <algorithm>
#include <cmath>
#include <deque>
#include <limits>

#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

struct Factor {
  size_t dimension;
  // The value at the factor's high level; the low one is the current value.
  Move move;
};

// Factors first + 1 .. last, as a test of their summed effect.
struct Test {
  size_t first;
  size_t last;
  // The parent group's effect per factor, for factors left untested.
  double share;
};

// Sequential bifurcation (Bettonvil and Kleijnen 1997) with the two-sided
// test of llsm.screening.bifurcation. Every knob with a move is a factor, at
// its current value or its first move (a number's or boolean's up move when
// it has one), ordered by knob group so a group's knobs are tested together.
// Point j has factors 1..j moved, point 0 is the baseline, so the log change
// from point i to point j is the summed effect of factors i + 1..j. A group
// whose effect is below min_improvement either way is dropped; any other is
// split in half, breadth first, until single factors are left. A single
// factor's importance is the size of its effect, its direction the effect's
// sign times its move's; a dropped group's factors share its effect evenly,
// as do the factors of groups left untested when the budget runs out.
// Effects that cancel within a group stay hidden. A knob validation keeps at
// its current value at a point (RunMoves) counts as moved.
class SequentialBifurcation : public KnobSelector {
 public:
  const char* Name() const override { return "sequential_bifurcation"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    const Space& space = *context.space;
    const Settings& current = context.trials->current();
    *ranked = Unranked(space);
    std::vector<Factor> factors;
    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      const std::vector<Move> moves = Moves(space.dimensions[i], current);
      if (!moves.empty()) {
        factors.push_back(Factor{i, moves[0]});
      }
    }
    if (factors.empty()) {
      return Status::OK();
    }
    std::stable_sort(factors.begin(), factors.end(),
                     [&](const Factor& a, const Factor& b) {
                       return space.dimensions[a.dimension].knob->group <
                              space.dimensions[b.dimension].knob->group;
                     });
    const size_t k = factors.size();
    const double threshold = std::log1p(context.objective->min_improvement);
    const double unknown = std::numeric_limits<double>::quiet_NaN();
    std::vector<double> scores(k + 1, unknown);
    std::vector<bool> ran(k + 1, false);
    scores[0] = context.baseline == nullptr
                    ? unknown
                    : Response(*context.objective, *context.baseline);
    ran[0] = true;

    MethodTrials trials(context);
    std::deque<Test> queue = {Test{0, k, 0.0}};
    Status s;
    while (!queue.empty()) {
      const Test test = queue.front();
      for (size_t end : {test.first, test.last}) {
        if (s.ok() && !ran[end]) {
          s = Point(context, &trials, factors, end, &scores[end]);
          ran[end] = s.ok();
        }
      }
      if (!s.ok()) {
        break;
      }
      queue.pop_front();
      const double effect = scores[test.last] - scores[test.first];
      const size_t size = test.last - test.first;
      if (std::isnan(effect)) {
        Share(factors, test, test.share, ranked);
      } else if (std::abs(effect) < threshold) {
        Share(factors, test, std::abs(effect) / static_cast<double>(size),
              ranked);
      } else if (size == 1) {
        const Factor& factor = factors[test.last - 1];
        RankedKnob& out = (*ranked)[factor.dimension];
        out.importance = std::abs(effect);
        out.direction = factor.move.sign * (effect > 0 ? 1 : -1);
      } else {
        const size_t middle = test.first + size / 2;
        const double share = std::abs(effect) / static_cast<double>(size);
        queue.push_back(Test{test.first, middle, share});
        queue.push_back(Test{middle, test.last, share});
      }
    }
    for (const Test& test : queue) {
      Share(factors, test, test.share, ranked);
    }
    SortRanked(ranked);
    return s;
  }

 private:
  // Runs point j and puts its log score in *score (NaN if not measured).
  static Status Point(const MethodContext& context, MethodTrials* trials,
                      const std::vector<Factor>& factors, size_t j,
                      double* score) {
    Settings values;
    for (size_t f = 0; f < j; ++f) {
      values[context.space->dimensions[factors[f].dimension].knob->name] =
          factors[f].move.value;
    }
    const TrialResult* result = nullptr;
    Settings kept;
    const Status s = RunMoves(context, trials, values, &result, &kept);
    if (result == nullptr) {
      result = context.baseline;
    }
    *score = !s.ok() || result == nullptr
                 ? std::numeric_limits<double>::quiet_NaN()
                 : Response(*context.objective, *result);
    return s;
  }

  static void Share(const std::vector<Factor>& factors, const Test& test,
                    double share, std::vector<RankedKnob>* ranked) {
    for (size_t f = test.first; f < test.last; ++f) {
      (*ranked)[factors[f].dimension].importance = share;
    }
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewSequentialBifurcation() {
  return std::unique_ptr<KnobSelector>(new SequentialBifurcation());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
