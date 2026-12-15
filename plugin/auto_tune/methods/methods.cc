#include "plugin/auto_tune/methods/methods.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr int kMoveRounds = 10;
constexpr int kDrawRounds = 100;
constexpr double kMostRepaidShare = 0.5;

}  // namespace

double Objective::RepayNanos(const TrialResult& trial) const {
  if (!(debt_rate > 0.0)) {
    return 0.0;
  }
  const double added = static_cast<double>(trial.debt_end_bytes) -
                       static_cast<double>(trial.debt_start_bytes);
  return added / debt_rate * 1e9;
}

double Objective::Score(const TrialResult& trial) const {
  const double rate = trial.throughput();
  if (!(rate > 0.0) || !(debt_rate > 0.0)) {
    return rate;
  }
  const double nanos = static_cast<double>(trial.replay.nanos);
  const double counted =
      std::max(nanos + RepayNanos(trial), nanos * (1.0 - kMostRepaidShare));
  return rate * nanos / counted;
}

bool Objective::Beats(const TrialResult& trial,
                      const TrialResult& baseline) const {
  return trial.outcome == TrialResult::Outcome::kMeasured &&
         baseline.outcome == TrialResult::Outcome::kMeasured &&
         Score(trial) >= Score(baseline) * (1.0 + min_improvement) &&
         trial.stall_share() <= baseline.stall_share() + stall_slack;
}

bool Objective::Beats(const std::vector<const TrialResult*>& trials,
                      const std::vector<const TrialResult*>& baselines) const {
  if (trials.empty() || baselines.empty()) {
    return false;
  }
  double log_gain = 0.0;
  double stall = 0.0;
  for (const TrialResult* trial : trials) {
    if (trial->outcome != TrialResult::Outcome::kMeasured ||
        !(Score(*trial) > 0.0)) {
      return false;
    }
    log_gain += std::log(Score(*trial)) / static_cast<double>(trials.size());
    stall += trial->stall_share() / static_cast<double>(trials.size());
  }
  for (const TrialResult* baseline : baselines) {
    if (baseline->outcome != TrialResult::Outcome::kMeasured ||
        !(Score(*baseline) > 0.0)) {
      return false;
    }
    log_gain -=
        std::log(Score(*baseline)) / static_cast<double>(baselines.size());
    stall -= baseline->stall_share() / static_cast<double>(baselines.size());
  }
  return log_gain >= std::log1p(min_improvement) && stall <= stall_slack;
}

double Response(const Objective& objective, const TrialResult& trial) {
  const double score = objective.Score(trial);
  return trial.measured() && score > 0.0
             ? std::log(score)
             : std::numeric_limits<double>::quiet_NaN();
}

Status MethodTrials::Run(const Settings& change, const TrialResult** result) {
  *result = nullptr;
  if (spent() && !change.empty()) {
    return Status::Incomplete("the method's trial budget is spent");
  }
  const uint64_t before = context_.trials->remaining();
  Status s = context_.trials->Run(change, result);
  if (s.ok() && context_.trials->remaining() < before) {
    ++used_;
  }
  return s;
}

Status RunMoves(const MethodContext& context, MethodTrials* trials,
                Settings values, const TrialResult** result, Settings* kept) {
  *result = nullptr;
  const Settings& current = context.trials->current();
  for (int round = 0; round < kMoveRounds; ++round) {
    const Settings change = MoveChange(*context.space, current, values);
    if (change.empty()) {
      kept->clear();
      return Status::OK();
    }
    Status s = trials->Run(change, result);
    if (!s.ok() || (*result)->outcome != TrialResult::Outcome::kInvalid) {
      *kept = change;
      return s;
    }
    bool dropped = false;
    for (const Issue& issue : (*result)->issues) {
      if (issue.severity != Severity::kError) {
        continue;
      }
      for (const std::string& knob : issue.knobs) {
        dropped = values.erase(knob) > 0 || dropped;
      }
    }
    if (!dropped) {
      *kept = change;
      return Status::OK();
    }
  }
  *kept = MoveChange(*context.space, current, values);
  return Status::OK();
}

Settings RepairedChange(const MethodContext& context, std::vector<double> u,
                        Random64* random) {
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

int Direction(double up, double down) {
  if (!std::isnan(up) && !std::isnan(down)) {
    return up > down ? 1 : (up < down ? -1 : 0);
  }
  if (!std::isnan(up)) {
    return up > 0 ? 1 : (up < 0 ? -1 : 0);
  }
  if (!std::isnan(down)) {
    return down > 0 ? -1 : (down < 0 ? 1 : 0);
  }
  return 0;
}

std::vector<RankedKnob> Unranked(const Space& space) {
  std::vector<RankedKnob> ranked;
  for (const Dimension& dimension : space.dimensions) {
    RankedKnob knob;
    knob.knob = dimension.knob->name;
    ranked.push_back(std::move(knob));
  }
  return ranked;
}

void SortRanked(std::vector<RankedKnob>* ranked) {
  std::stable_sort(ranked->begin(), ranked->end(),
                   [](const RankedKnob& a, const RankedKnob& b) {
                     return a.importance > b.importance;
                   });
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
