#include <string>
#include <utility>

#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr uint64_t kRankerSeedOffset = 0x5bd1e995ull;

class ScreenedSelector : public KnobSelector {
 public:
  ScreenedSelector(std::unique_ptr<KnobSelector> screen,
                   std::unique_ptr<KnobSelector> ranker)
      : screen_(std::move(screen)),
        ranker_(std::move(ranker)),
        name_(std::string(screen_->Name()) + "+" + ranker_->Name()) {}

  const char* Name() const override { return name_.c_str(); }
  bool Ranks() const override { return ranker_->Ranks(); }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    ranked->clear();
    MethodContext first = context;
    first.budget = context.budget / 2;
    const uint64_t before = context.trials->remaining();
    std::vector<RankedKnob> screened;
    const Status s = screen_->Select(first, &screened);
    if (!s.ok() && !s.IsIncomplete()) {
      return s;
    }
    std::vector<std::string> kept;
    for (const RankedKnob& knob : screened) {
      if (knob.importance > 0) {
        kept.push_back(knob.knob);
      }
    }
    const Space survivors = context.space->Subspace(kept);
    const uint64_t used = before - context.trials->remaining();
    MethodContext second = context;
    if (!kept.empty()) {
      second.space = &survivors;
    }
    second.budget = context.budget > used ? context.budget - used : 0;
    second.seed = context.seed ^ kRankerSeedOffset;
    return ranker_->Select(second, ranked);
  }

 private:
  std::unique_ptr<KnobSelector> screen_;
  std::unique_ptr<KnobSelector> ranker_;
  const std::string name_;
};

}  // namespace

std::unique_ptr<KnobSelector> NewScreenedSelector(
    std::unique_ptr<KnobSelector> screen,
    std::unique_ptr<KnobSelector> ranker) {
  return std::unique_ptr<KnobSelector>(
      new ScreenedSelector(std::move(screen), std::move(ranker)));
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
