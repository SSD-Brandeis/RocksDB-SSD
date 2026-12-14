#include "plugin/auto_tune/methods/methods.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// A control: the candidates in a random order, no trials.
class RandomSelector : public KnobSelector {
 public:
  const char* Name() const override { return "random"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    *ranked = Unranked(*context.space);
    Random64 random(context.seed);
    for (size_t i = ranked->size(); i > 1; --i) {
      std::swap((*ranked)[i - 1], (*ranked)[random.Uniform(i)]);
    }
    return Status::OK();
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewRandomSelector() {
  return std::unique_ptr<KnobSelector>(new RandomSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
