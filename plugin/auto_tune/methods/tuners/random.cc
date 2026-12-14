#include "plugin/auto_tune/methods/methods.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr int kDrawRounds = 100;
constexpr uint64_t kDrawsPerTrial = 10;

// A control: changes drawn at random from the space.
class RandomTuner : public Tuner {
 public:
  const char* Name() const override { return "random"; }

  Status Tune(const MethodContext& context) override {
    if (context.space->dimensions.empty()) {
      return Status::OK();
    }
    Random64 random(context.seed);
    MethodTrials trials(context);
    for (uint64_t draws = 0;
         !trials.spent() && draws < context.budget * kDrawsPerTrial;
         ++draws) {
      Settings change;
      Status s = DrawChange(*context.space, context.trials->current(),
                            context.machine, context.policy, kDrawRounds,
                            &random, &change);
      if (!s.ok() || change.empty()) {
        continue;
      }
      const TrialResult* result = nullptr;
      s = trials.Run(change, &result);
      if (s.IsIncomplete()) {
        return Status::OK();
      }
      if (!s.ok()) {
        return s;
      }
    }
    return Status::OK();
  }
};

}  // namespace

std::unique_ptr<Tuner> NewRandomTuner() {
  return std::unique_ptr<Tuner>(new RandomTuner());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
