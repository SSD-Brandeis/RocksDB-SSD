#include <set>

#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

const char* KindName(KnobKind kind) {
  switch (kind) {
    case KnobKind::kBool:
      return "bool";
    case KnobKind::kInt:
      return "int";
    case KnobKind::kFloat:
      return "float";
    case KnobKind::kChoice:
      return "choice";
    case KnobKind::kList:
      return "list";
    case KnobKind::kText:
      return "text";
  }
  return "";
}

std::string Request(const MethodContext& context) {
  const Settings& current = context.trials->current();
  JsonWriter json;
  json.BeginObject();
  json.Key("profile").Raw(context.profile.empty() ? Slice("null")
                                                  : Slice(context.profile));
  json.Key("tree").Raw(context.tree.empty() ? Slice("null")
                                            : Slice(context.tree));
  json.Key("baseline");
  if (context.baseline == nullptr) {
    json.Null();
  } else {
    context.baseline->WriteJson(&json);
  }
  json.Key("knobs").BeginArray();
  for (const Dimension& dimension : context.space->dimensions) {
    const KnobInfo& knob = *dimension.knob;
    json.BeginObject();
    json.Key("name").String(knob.name);
    json.Key("current");
    const Settings::const_iterator value = current.find(knob.name);
    if (value == current.end()) {
      json.Null();
    } else {
      json.String(value->second);
    }
    json.Key("kind").String(KindName(knob.kind));
    if (!dimension.levels.empty()) {
      json.Key("levels").BeginArray();
      for (const std::string& level : dimension.levels) {
        json.String(level);
      }
      json.EndArray();
    } else {
      json.Key("low").Double(dimension.low);
      json.Key("high").Double(dimension.high);
      json.Key("log").Bool(dimension.log);
      json.Key("specials").BeginArray();
      for (const std::string& special : dimension.specials) {
        json.String(special);
      }
      json.EndArray();
    }
    json.Key("group").String(knob.group);
    json.Key("branch").String(knob.branch);
    json.Key("source").String(knob.source);
    json.EndObject();
  }
  json.EndArray();
  json.EndObject();
  return json.str();
}

// The application ranks the knobs (AutoTuneOptions::knob_ranker), e.g. with
// a language model. No trials. When the ranker fails, the candidates stay in
// the space's order and the selector returns Incomplete with its error.
class CallbackSelector : public KnobSelector {
 public:
  const char* Name() const override { return "callback"; }

  Status Select(const MethodContext& context,
                std::vector<RankedKnob>* ranked) override {
    *ranked = Unranked(*context.space);
    if (context.ranker == nullptr) {
      return Status::InvalidArgument("selector callback needs a knob_ranker");
    }
    std::vector<AutoTuneKnobRank> answer;
    const Status s = context.ranker->Rank(Request(context), &answer);
    if (!s.ok()) {
      return Status::Incomplete("the knob ranker failed", s.ToString());
    }
    std::set<std::string> candidates;
    for (const RankedKnob& knob : *ranked) {
      candidates.insert(knob.knob);
    }
    std::vector<RankedKnob> out;
    std::set<std::string> listed;
    for (const AutoTuneKnobRank& rank : answer) {
      if (candidates.count(rank.knob) == 0 || !listed.insert(rank.knob).second) {
        continue;
      }
      RankedKnob knob;
      knob.knob = rank.knob;
      knob.importance = rank.importance;
      knob.direction = rank.direction > 0 ? 1 : (rank.direction < 0 ? -1 : 0);
      out.push_back(std::move(knob));
    }
    for (const RankedKnob& knob : *ranked) {
      if (listed.count(knob.knob) == 0) {
        out.push_back(knob);
      }
    }
    *ranked = std::move(out);
    return Status::OK();
  }
};

}  // namespace

std::unique_ptr<KnobSelector> NewCallbackSelector() {
  return std::unique_ptr<KnobSelector>(new CallbackSelector());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
