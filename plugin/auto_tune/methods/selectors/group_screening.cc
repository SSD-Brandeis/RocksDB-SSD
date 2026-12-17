#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <map>

#include "plugin/auto_tune/methods/methods.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// A group whose move changes the score by at least 5% is split.
const double kMatters = std::log(1.05);
// In signal order, every this many groups one is drawn at random from the
// rest, so a group the signals rank low can still be screened.
constexpr size_t kExploreEvery = 4;
constexpr double kUnknown = std::numeric_limits<double>::quiet_NaN();

struct Effects {
  // Log score against the baseline after the up and the down move (for a
  // choice: its first and second other level).
  double up = kUnknown;
  double down = kUnknown;
  bool measured = false;

  double size() const {
    double out = 0.0;
    if (!std::isnan(up)) {
      out = std::max(out, std::abs(up));
    }
    if (!std::isnan(down)) {
      out = std::max(out, std::abs(down));
    }
    return out;
  }
};

// The plan's step 2: each knob group moved up, then down, against the
// current options; every group that changes the score splits into its
// knobs, each moved up and down. Groups are screened in a random order, so
// a budget too small for all of them is not spent on the same ones every
// time, or, with MethodContext::relevance, most relevant first, or, with
// MethodContext::costs, by the costs each group can act on.
class GroupScreening : public KnobSelector {
 public:
  const char* Name() const override { return "group_screening"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    const Space& space = *context.space;
    const Settings& current = context.trials->current();
    *ranked = Unranked(space);
    const double base = context.baseline == nullptr
                            ? kUnknown
                            : Response(*context.objective, *context.baseline);
    if (std::isnan(base)) {
      return Status::InvalidArgument("group screening needs a baseline");
    }
    std::vector<std::string> order;
    std::map<std::string, std::vector<size_t>> members;
    std::vector<std::vector<Move>> moves(space.dimensions.size());
    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      const KnobInfo& knob = *space.dimensions[i].knob;
      const std::string group = ScreeningGroup(knob);
      if (members[group].empty()) {
        order.push_back(group);
      }
      members[group].push_back(i);
      moves[i] = Moves(space.dimensions[i], current);
    }
    Random64 random(context.seed);
    for (size_t i = order.size(); i > 1; --i) {
      std::swap(order[i - 1], order[random.Uniform(i)]);
    }
    if (context.costs != nullptr) {
      order = CostOrder(*context.costs, context.objective->min_improvement,
                        std::move(order));
    } else if (context.relevance != nullptr) {
      order = SignalOrder(*context.relevance, std::move(order), &random);
    }

    MethodTrials trials(context);
    std::map<std::string, Effects> groups;
    std::vector<Effects> knobs(space.dimensions.size());
    Status s;
    const std::function<Status(const std::vector<size_t>&, int, double*)>
        move = [&](const std::vector<size_t>& dimensions, int which,
                   double* effect) {
          Settings values;
          for (size_t i : dimensions) {
            const Move* chosen = Pick(moves[i], which);
            if (chosen != nullptr) {
              values[space.dimensions[i].knob->name] = chosen->value;
            }
          }
          if (values.empty()) {
            return Status::OK();
          }
          const TrialResult* result = nullptr;
          Settings kept;
          Status status = RunMoves(context, &trials, values, &result, &kept);
          if (status.ok() && result != nullptr) {
            *effect = Response(*context.objective, *result) - base;
          }
          return status;
        };

    double best = 0.0;
    std::map<Cost, int> failed;
    const double enough = std::log1p(context.objective->min_improvement);
    for (size_t g = 0; s.ok() && g < order.size(); ++g) {
      if (context.costs != nullptr) {
        if (best > 0.0 &&
            std::exp(best) >= RemainingCap(*context.costs, order, g)) {
          break;
        }
        BringNext(*context.costs, failed, g, &order);
      }
      Effects& effects = groups[order[g]];
      s = move(members[order[g]], 1, &effects.up);
      if (s.ok()) {
        s = move(members[order[g]], -1, &effects.down);
      }
      effects.measured = s.ok();
      double gain = -std::numeric_limits<double>::infinity();
      for (double effect : {effects.up, effects.down}) {
        if (!std::isnan(effect)) {
          gain = std::max(gain, effect);
        }
      }
      best = std::max(best, gain);
      if (context.costs != nullptr && effects.measured && gain < enough) {
        const std::map<std::string, GroupCost>::const_iterator found =
            context.costs->find(order[g]);
        if (found != context.costs->end() && found->second.tagged) {
          ++failed[found->second.primary];
        }
      }
    }
    std::vector<std::string> split;
    for (const std::string& group : order) {
      if (groups[group].measured && groups[group].size() >= kMatters &&
          members[group].size() > 1) {
        split.push_back(group);
      }
    }
    std::stable_sort(split.begin(), split.end(),
                     [&](const std::string& a, const std::string& b) {
                       return groups[a].size() > groups[b].size();
                     });
    for (size_t g = 0; s.ok() && g < split.size(); ++g) {
      for (size_t i : members[split[g]]) {
        s = move({i}, 1, &knobs[i].up);
        if (s.ok()) {
          s = move({i}, -1, &knobs[i].down);
        }
        if (!s.ok()) {
          break;
        }
        knobs[i].measured = true;
      }
    }

    for (size_t i = 0; i < space.dimensions.size(); ++i) {
      const KnobInfo& knob = *space.dimensions[i].knob;
      const std::string group = ScreeningGroup(knob);
      const Effects& own = members[group].size() == 1 ? groups[group] : knobs[i];
      RankedKnob& out = (*ranked)[i];
      if (own.measured) {
        out.importance = own.size();
        out.direction = knob.kind == KnobKind::kChoice
                            ? 0
                            : Direction(own.up, own.down);
      } else if (groups[group].measured) {
        out.importance = groups[group].size() /
                         static_cast<double>(members[group].size());
        out.direction = knob.kind == KnobKind::kChoice
                            ? 0
                            : Direction(groups[group].up, groups[group].down);
      }
    }
    SortRanked(ranked);
    return s;
  }

 private:
  // `shuffled` most relevant first (ties keep their random order), with
  // every kExploreEvery-th group drawn at random from those left.
  static std::vector<std::string> SignalOrder(
      const std::map<std::string, double>& relevance,
      std::vector<std::string> shuffled, Random64* random) {
    const std::function<double(const std::string&)> of =
        [&](const std::string& group) {
      const std::map<std::string, double>::const_iterator found =
          relevance.find(group);
      return found == relevance.end() ? 0.0 : found->second;
    };
    std::stable_sort(shuffled.begin(), shuffled.end(),
                     [&](const std::string& a, const std::string& b) {
                       return of(a) > of(b);
                     });
    std::vector<std::string> order;
    while (!shuffled.empty()) {
      size_t next = 0;
      if ((order.size() + 1) % kExploreEvery == 0) {
        next = random->Uniform(shuffled.size());
      }
      order.push_back(shuffled[next]);
      shuffled.erase(shuffled.begin() + static_cast<std::ptrdiff_t>(next));
    }
    return order;
  }

  // `shuffled` with the tagged groups whose cap reaches 1 + min_improvement
  // first, by rank (ties keep their random order), then the untagged ones.
  static std::vector<std::string> CostOrder(
      const std::map<std::string, GroupCost>& costs, double min_improvement,
      const std::vector<std::string>& shuffled) {
    std::vector<std::string> tagged;
    std::vector<std::string> untagged;
    for (const std::string& group : shuffled) {
      const std::map<std::string, GroupCost>::const_iterator found =
          costs.find(group);
      if (found == costs.end() || !found->second.tagged) {
        untagged.push_back(group);
      } else if (found->second.cap >= 1.0 + min_improvement) {
        tagged.push_back(group);
      }
    }
    std::stable_sort(tagged.begin(), tagged.end(),
                     [&](const std::string& a, const std::string& b) {
                       return costs.at(a).rank > costs.at(b).rank;
                     });
    tagged.insert(tagged.end(), untagged.begin(), untagged.end());
    return tagged;
  }

  // Moves to order[at] the tagged group from order[at] on with the highest
  // rank, halved once for every group screened without a gain whose primary
  // cost it shares; ties keep their order.
  static void BringNext(const std::map<std::string, GroupCost>& costs,
                        const std::map<Cost, int>& failed, size_t at,
                        std::vector<std::string>* order) {
    size_t pick = order->size();
    double top = -1.0;
    for (size_t g = at; g < order->size(); ++g) {
      const std::map<std::string, GroupCost>::const_iterator found =
          costs.find((*order)[g]);
      if (found == costs.end() || !found->second.tagged) {
        continue;
      }
      const std::map<Cost, int>::const_iterator times =
          failed.find(found->second.primary);
      const double rank =
          std::ldexp(found->second.rank,
                     times == failed.end() ? 0 : -times->second);
      if (rank > top) {
        top = rank;
        pick = g;
      }
    }
    if (pick < order->size() && pick > at) {
      std::rotate(order->begin() + static_cast<std::ptrdiff_t>(at),
                  order->begin() + static_cast<std::ptrdiff_t>(pick),
                  order->begin() + static_cast<std::ptrdiff_t>(pick) + 1);
    }
  }

  // The largest cap of the tagged groups from order[from] on; one when none
  // is left, so the untagged groups are screened only if no move gained.
  static double RemainingCap(const std::map<std::string, GroupCost>& costs,
                             const std::vector<std::string>& order,
                             size_t from) {
    double cap = 1.0;
    for (size_t g = from; g < order.size(); ++g) {
      const std::map<std::string, GroupCost>::const_iterator found =
          costs.find(order[g]);
      if (found != costs.end() && found->second.tagged) {
        cap = std::max(cap, found->second.cap);
      }
    }
    return cap;
  }

  // The move a group move of `which` (+1 up, -1 down) takes for one knob: a
  // number's or boolean's move of that sign, a choice's first or second other
  // level.
  static const Move* Pick(const std::vector<Move>& moves, int which) {
    for (size_t i = 0; i < moves.size(); ++i) {
      if (moves[i].sign == which ||
          (moves[i].sign == 0 && (which > 0 ? i == 0 : i == 1))) {
        return &moves[i];
      }
    }
    return nullptr;
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewGroupScreening() {
  return std::unique_ptr<KnobSelector>(new GroupScreening());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
