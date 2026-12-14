#include "plugin/auto_tune/space.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <functional>
#include <map>
#include <set>

#include "plugin/auto_tune/json.h"
#include "port/lang.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr char kUnsampledXpress[] = "Windows only";
constexpr char kUnsampledLast[] =
    "an alias of kZSTD, which would double its share";

using Reasons = std::map<std::string, std::map<std::string, std::string>>;

const Reasons& ExcludedChoices() {
  STATIC_AVOID_DESTRUCTION(Reasons, reasons){
      {"ColumnFamilyOptions.compression",
       {{"kXpressCompression", kUnsampledXpress},
        {"kLastBuiltinCompression", kUnsampledLast}}},
      {"ColumnFamilyOptions.bottommost_compression",
       {{"kXpressCompression", kUnsampledXpress},
        {"kLastBuiltinCompression", kUnsampledLast}}},
  };
  return reasons;
}

const Reasons& ExcludedSpecials() {
  STATIC_AVOID_DESTRUCTION(Reasons, reasons){
      {"ColumnFamilyOptions.level0_file_num_compaction_trigger",
       {{"-1", "never triggers L0 compaction, so writes stop for good at "
               "level0_stop_writes_trigger"}}},
  };
  return reasons;
}

bool PowerOfTwo(const std::string& name) {
  return name ==
         "ColumnFamilyOptions.table_factory.BlockBasedTableOptions."
         "super_block_alignment_size";
}

std::string Reason(const Reasons& reasons, const std::string& knob,
                   const std::string& value) {
  const Reasons::const_iterator found = reasons.find(knob);
  if (found == reasons.end()) {
    return "";
  }
  const std::map<std::string, std::string>::const_iterator why =
      found->second.find(value);
  return why == found->second.end() ? "" : why->second;
}

size_t Index(double u, size_t count) {
  return std::min(static_cast<size_t>(u * static_cast<double>(count)),
                  count - 1);
}

std::string Format(const char* format, double value) {
  char text[64];
  snprintf(text, sizeof(text), format, value);
  return text;
}

bool Opens(const KnobInfo& knob, const Settings& settings) {
  for (const KnobCondition& condition : knob.needs) {
    if (!Holds(condition, settings)) {
      return false;
    }
  }
  for (const KnobCondition& condition : knob.opened_by) {
    if (!Holds(condition, settings)) {
      return false;
    }
  }
  return true;
}

// Why validation refuses `value` as the only change of `knob`, with the
// factory it needs selected; empty if it does not. A factory's parameters
// are drawn with it, so their absence here does not count.
std::string Refused(const KnobInfo& knob, const std::string& value,
                    const Settings& current, const Machine& machine,
                    const ValidationPolicy& policy) {
  Settings change{{knob.name, value}};
  for (const KnobCondition& condition : knob.needs) {
    if (!Holds(condition, current) &&
        condition.test == KnobCondition::Test::kOneOf &&
        !condition.values.empty()) {
      change[condition.knob] = condition.values[0];
    }
  }
  for (const Issue& issue : Validate(current, change, machine, policy)) {
    if (issue.severity == Severity::kError &&
        issue.code != "missing-parameter" &&
        std::find(issue.knobs.begin(), issue.knobs.end(), knob.name) !=
            issue.knobs.end()) {
      return issue.code + ": " + issue.message;
    }
  }
  return "";
}

void WritePairs(const std::vector<std::pair<std::string, std::string>>& pairs,
                JsonWriter* json) {
  json->BeginArray();
  for (const std::pair<std::string, std::string>& pair : pairs) {
    json->BeginObject()
        .Key("knob")
        .String(pair.first)
        .Key("why")
        .String(pair.second)
        .EndObject();
  }
  json->EndArray();
}

}  // namespace

std::string Dimension::Value(double u) const {
  if (!levels.empty()) {
    return levels[Index(u, levels.size())];
  }
  if (!specials.empty()) {
    if (u < kSpecialShare) {
      return specials[Index(u / kSpecialShare, specials.size())];
    }
    u = (u - kSpecialShare) / (1.0 - kSpecialShare);
  }
  const double x =
      log ? std::exp(std::log(low) + u * (std::log(high) - std::log(low)))
          : low + u * (high - low);
  if (power_of_two) {
    const double exponent =
        std::clamp(std::nearbyint(std::log2(x)), std::ceil(std::log2(low)),
                   std::floor(std::log2(high)));
    return Format("%.0f", std::ldexp(1.0, static_cast<int>(exponent)));
  }
  if (knob->kind == KnobKind::kInt) {
    return Format("%.0f",
                  std::clamp(std::nearbyint(x), std::ceil(low), std::floor(high)));
  }
  return Format("%.6g", x);
}

Space Space::Subspace(const std::vector<std::string>& names) const {
  const std::set<std::string> wanted(names.begin(), names.end());
  Space sub;
  for (const Dimension& dimension : dimensions) {
    if (wanted.count(dimension.knob->name) > 0) {
      sub.dimensions.push_back(dimension);
    }
  }
  return sub;
}

void Space::WriteJson(JsonWriter* json) const {
  json->BeginObject();
  json->Key("dimensions").BeginArray();
  for (const Dimension& dimension : dimensions) {
    json->String(dimension.knob->name);
  }
  json->EndArray();
  json->Key("fixed");
  WritePairs(fixed, json);
  json->Key("excluded");
  WritePairs(excluded, json);
  json->EndObject();
}

Space BuildSpace(const std::vector<const KnobInfo*>& knobs,
                 const Settings& current, const Machine& machine,
                 const ValidationPolicy& policy) {
  Space space;
  for (const KnobInfo* knob : knobs) {
    Dimension dimension;
    dimension.knob = knob;
    const std::function<bool(const std::string&, const Reasons&)> usable =
        [&](const std::string& value, const Reasons& reasons) {
          std::string why = Reason(reasons, knob->name, value);
          if (why.empty()) {
            why = Refused(*knob, value, current, machine, policy);
          }
          if (!why.empty()) {
            space.excluded.emplace_back(knob->name + "=" + value, why);
          }
          return why.empty();
        };
    std::string fixed;
    switch (knob->kind) {
      case KnobKind::kBool:
      case KnobKind::kChoice: {
        const std::vector<std::string> values =
            knob->kind == KnobKind::kBool
                ? std::vector<std::string>{"false", "true"}
                : knob->choices;
        for (const std::string& value : values) {
          if (usable(value, ExcludedChoices())) {
            dimension.levels.push_back(value);
          }
        }
        if (dimension.levels.size() < 2) {
          fixed = "only one usable value";
        }
        break;
      }
      case KnobKind::kInt:
      case KnobKind::kFloat:
        if (!knob->min.set || !knob->max.set) {
          fixed = "no range";
          break;
        }
        dimension.low = knob->min.value;
        dimension.high = knob->max.value;
        if (dimension.low >= dimension.high) {
          fixed = "an empty range";
          break;
        }
        dimension.log = dimension.low > 0 &&
                        dimension.high / dimension.low >= Dimension::kLogRatio;
        dimension.power_of_two = PowerOfTwo(knob->name);
        for (const SpecialValue& special : knob->specials) {
          if (usable(special.value, ExcludedSpecials())) {
            dimension.specials.push_back(special.value);
          }
        }
        break;
      case KnobKind::kList:
        fixed = "a list with one entry per level or no fixed choices";
        break;
      case KnobKind::kText:
        fixed = "text values cannot be sampled";
        break;
    }
    if (fixed.empty()) {
      space.dimensions.push_back(std::move(dimension));
    } else {
      space.fixed.emplace_back(knob->name, fixed);
    }
  }
  std::sort(space.dimensions.begin(), space.dimensions.end(),
            [](const Dimension& a, const Dimension& b) {
              const std::string& x = a.knob->name;
              const std::string& y = b.knob->name;
              const std::ptrdiff_t dx = std::count(x.begin(), x.end(), '.');
              const std::ptrdiff_t dy = std::count(y.begin(), y.end(), '.');
              return dx != dy ? dx < dy : x < y;
            });
  return space;
}

Settings ChangeAt(const Space& space, const Settings& current,
                  const std::vector<double>& u) {
  Settings change;
  Settings merged = current;
  for (size_t i = 0; i < space.dimensions.size() && i < u.size(); ++i) {
    const Dimension& dimension = space.dimensions[i];
    const KnobInfo& knob = *dimension.knob;
    if (!Opens(knob, merged)) {
      continue;
    }
    const std::string value = dimension.Value(u[i]);
    const Settings::const_iterator now = current.find(knob.name);
    if (now != current.end() && SameValue(knob, now->second, value)) {
      continue;
    }
    change[knob.name] = value;
    merged[knob.name] = value;
  }
  return change;
}

Status DrawChange(const Space& space, const Settings& current,
                  const Machine& machine, const ValidationPolicy& policy,
                  int rounds, Random64* random, Settings* change) {
  std::map<std::string, size_t> index;
  std::vector<double> u(space.dimensions.size());
  for (size_t i = 0; i < u.size(); ++i) {
    index[space.dimensions[i].knob->name] = i;
    u[i] = Unit(random);
  }
  for (int round = 0; round < rounds; ++round) {
    *change = ChangeAt(space, current, u);
    const std::vector<Issue> issues =
        Validate(current, *change, machine, policy);
    if (Runnable(issues)) {
      return Status::OK();
    }
    bool redrawn = false;
    for (const Issue& issue : issues) {
      if (issue.severity != Severity::kError) {
        continue;
      }
      for (const std::string& knob : issue.knobs) {
        const std::map<std::string, size_t>::const_iterator found =
            index.find(knob);
        if (found != index.end()) {
          u[found->second] = Unit(random);
          redrawn = true;
        }
      }
    }
    if (!redrawn) {
      for (double& value : u) {
        value = Unit(random);
      }
    }
  }
  return Status::Incomplete("no change drawn that validation accepts");
}

double Unit(Random64* random) {
  return static_cast<double>(random->Next() >> 11) * 0x1.0p-53;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
