#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

class AllSelector : public KnobSelector {
 public:
  const char* Name() const override { return "all"; }
  bool Ranks() const override { return false; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    *ranked = Unranked(*context.space);
    return Status::OK();
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewAllSelector() {
  return std::unique_ptr<KnobSelector>(new AllSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
