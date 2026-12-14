#include "plugin/auto_tune/methods.h"

#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr int kDrawRounds = 100;
constexpr uint64_t kDrawsPerTrial = 10;

class AllSelector : public KnobSelector {
 public:
  const char* Name() const override { return "all"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    ranked->clear();
    for (const Dimension& dimension : context.space->dimensions) {
      RankedKnob knob;
      knob.knob = dimension.knob->name;
      ranked->push_back(std::move(knob));
    }
    return Status::OK();
  }
};

class RandomTuner : public Tuner {
 public:
  const char* Name() const override { return "random"; }

  Status Tune(const MethodContext& context) override {
    if (context.space->dimensions.empty()) {
      return Status::OK();
    }
    Random64 random(context.seed);
    uint64_t run = 0;
    for (uint64_t draws = 0;
         run < context.budget && draws < context.budget * kDrawsPerTrial;
         ++draws) {
      Settings change;
      Status s = DrawChange(*context.space, context.trials->current(),
                            context.machine, context.policy, kDrawRounds,
                            &random, &change);
      if (!s.ok() || change.empty()) {
        continue;
      }
      const uint64_t before = context.trials->remaining();
      const TrialResult* result = nullptr;
      s = context.trials->Run(change, &result);
      if (s.IsIncomplete()) {
        return Status::OK();
      }
      if (!s.ok()) {
        return s;
      }
      if (context.trials->remaining() < before) {
        ++run;
      }
    }
    return Status::OK();
  }
};

}  // namespace

bool Objective::Beats(const TrialResult& trial,
                      const TrialResult& baseline) const {
  return trial.outcome == TrialResult::Outcome::kMeasured &&
         baseline.outcome == TrialResult::Outcome::kMeasured &&
         Score(trial) >= Score(baseline) * (1.0 + min_improvement) &&
         trial.stall_share() <= baseline.stall_share() + stall_slack;
}

Status NewKnobSelector(const std::string& name,
                       std::unique_ptr<KnobSelector>* selector) {
  if (name == "all") {
    selector->reset(new AllSelector());
    return Status::OK();
  }
  return Status::InvalidArgument("unknown knob selector", name);
}

Status NewTuner(const std::string& name, std::unique_ptr<Tuner>* tuner) {
  if (name == "random") {
    tuner->reset(new RandomTuner());
    return Status::OK();
  }
  return Status::InvalidArgument("unknown tuner", name);
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
