#include <algorithm>
#include <cmath>
#include <numeric>

#include "plugin/auto_tune/methods/math/design.h"
#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

struct Factor {
  size_t dimension;
  // The value at the design's +1; -1 is the current value.
  Move move;
  size_t column = 0;
};

// Each knob at its current value (-1) or one move (+1, a number's or
// boolean's up move when it has one), in a Plackett-Burman design, as in the
// LLSM 20-knob study. Main effects are the mean log score at +1 minus at -1.
// The smallest design with a column per knob is used; when the budget is too
// small for it, the largest design the budget allows, with knobs of a group
// sharing a column (all of them move together). The design's all -1 row is
// the baseline. With foldover, the design is run again with every sign
// flipped, so main effects are clear of two-knob interactions.
class PlackettBurmanSelector : public KnobSelector {
 public:
  explicit PlackettBurmanSelector(bool foldover) : foldover_(foldover) {}

  const char* Name() const override {
    return foldover_ ? "plackett_burman_foldover" : "plackett_burman";
  }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    const Space& space = *context.space;
    const Settings& current = context.trials->current();
    *ranked = Unranked(space);
    std::vector<Factor> factors;
    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      const std::vector<Move> moves = Moves(space.dimensions[i], current);
      if (moves.empty()) {
        continue;
      }
      Factor factor;
      factor.dimension = i;
      factor.move = moves[0];
      factors.push_back(factor);
    }
    if (factors.empty()) {
      return Status::OK();
    }
    const size_t copies = foldover_ ? 2 : 1;
    const uint64_t budget =
        std::min(context.budget, context.trials->remaining());
    size_t runs = 0;
    for (size_t size : PlackettBurmanSizes()) {
      if (copies * size - 1 > budget) {
        break;
      }
      runs = size;
      if (size - 1 >= factors.size()) {
        break;
      }
    }
    if (runs == 0) {
      return Status::Incomplete(
          "the budget is below the smallest design",
          std::to_string(copies * PlackettBurmanSizes().front() - 1) +
              " trials");
    }
    Assign(space, runs - 1, &factors);

    std::vector<std::vector<int>> rows = PlackettBurman(runs);
    if (foldover_) {
      const size_t half = rows.size();
      for (size_t r = 0; r < half; ++r) {
        std::vector<int> flipped = rows[r];
        for (int& level : flipped) {
          level = -level;
        }
        rows.push_back(std::move(flipped));
      }
    }
    MethodTrials trials(context);
    std::vector<std::vector<int>> levels;
    std::vector<double> scores;
    Status s;
    for (const std::vector<int>& row : rows) {
      Settings values;
      for (const Factor& factor : factors) {
        if (row[factor.column] > 0) {
          values[space.dimensions[factor.dimension].knob->name] =
              factor.move.value;
        }
      }
      const TrialResult* result = context.baseline;
      Settings kept;
      if (!values.empty()) {
        s = RunMoves(context, &trials, values, &result, &kept);
        if (!s.ok()) {
          break;
        }
        if (result == nullptr) {
          result = context.baseline;
        }
      }
      const double score = result == nullptr
                               ? std::nan("")
                               : Response(*context.objective, *result);
      if (std::isnan(score)) {
        continue;
      }
      std::vector<int> level(factors.size());
      for (size_t f = 0; f < factors.size(); ++f) {
        level[f] =
            kept.count(space.dimensions[factors[f].dimension].knob->name) > 0
                ? 1
                : -1;
      }
      levels.push_back(std::move(level));
      scores.push_back(score);
    }

    for (size_t f = 0; f < factors.size(); ++f) {
      double high = 0.0;
      double low = 0.0;
      size_t highs = 0;
      size_t lows = 0;
      for (size_t r = 0; r < scores.size(); ++r) {
        if (levels[r][f] > 0) {
          high += scores[r];
          ++highs;
        } else {
          low += scores[r];
          ++lows;
        }
      }
      if (highs == 0 || lows == 0) {
        continue;
      }
      const double effect = high / static_cast<double>(highs) -
                            low / static_cast<double>(lows);
      RankedKnob& out = (*ranked)[factors[f].dimension];
      out.importance = std::abs(effect);
      const int sign = effect > 0 ? 1 : (effect < 0 ? -1 : 0);
      out.direction = factors[f].move.sign * sign;
    }
    SortRanked(ranked);
    return s;
  }

 private:
  // Puts every factor in one of `columns` columns: its own when there are
  // enough; otherwise contiguous runs of the factors sorted by knob group.
  static void Assign(const Space& space, size_t columns,
                     std::vector<Factor>* factors) {
    const size_t k = factors->size();
    if (k <= columns) {
      for (size_t f = 0; f < k; ++f) {
        (*factors)[f].column = f;
      }
      return;
    }
    std::vector<size_t> order(k);
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
      return space.dimensions[(*factors)[a].dimension].knob->group <
             space.dimensions[(*factors)[b].dimension].knob->group;
    });
    for (size_t p = 0; p < k; ++p) {
      (*factors)[order[p]].column = p * columns / k;
    }
  }

  const bool foldover_;
};

}  // namespace

std::unique_ptr<KnobSelector> NewPlackettBurman(bool foldover) {
  return std::unique_ptr<KnobSelector>(new PlackettBurmanSelector(foldover));
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
