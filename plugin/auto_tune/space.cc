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

constexpr double kBelowOne = 1.0 - 1e-9;

size_t Index(double u, size_t count) {
  return std::min(static_cast<size_t>(u * static_cast<double>(count)),
                  count - 1);
}

std::string Format(const char* format, double value) {
  char text[64];
  snprintf(text, sizeof(text), format, value);
  return text;
}

// The u of the point `r` of the way through the range.
double InRange(const Dimension& dimension, double r) {
  return dimension.specials.empty()
             ? r
             : Dimension::kSpecialShare + r * (1.0 - Dimension::kSpecialShare);
}

std::string Middle(const Dimension& dimension) {
  return dimension.Value(InRange(dimension, 0.5));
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
  return At(log ? std::exp(std::log(low) + u * (std::log(high) - std::log(low)))
                : low + u * (high - low));
}

std::string Dimension::At(double x) const {
  x = std::clamp(x, low, high);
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

bool Dimension::Position(const std::string& value, double* u) const {
  if (!levels.empty()) {
    for (size_t i = 0; i < levels.size(); ++i) {
      if (SameValue(*knob, levels[i], value)) {
        *u = (static_cast<double>(i) + 0.5) / static_cast<double>(levels.size());
        return true;
      }
    }
    return false;
  }
  for (size_t i = 0; i < specials.size(); ++i) {
    if (SameValue(*knob, specials[i], value)) {
      *u = kSpecialShare * (static_cast<double>(i) + 0.5) /
           static_cast<double>(specials.size());
      return true;
    }
  }
  double x = 0;
  if (!ParseDouble(value, &x) || knob->IsSpecial(value)) {
    return false;
  }
  x = std::clamp(x, low, high);
  double r = log ? (std::log(x) - std::log(low)) / (std::log(high) - std::log(low))
                 : (x - low) / (high - low);
  r = std::clamp(r, 0.0, kBelowOne);
  *u = InRange(*this, r);
  return true;
}

std::vector<Move> Moves(const Dimension& dimension, const Settings& current) {
  const KnobInfo& knob = *dimension.knob;
  const Settings::const_iterator found = current.find(knob.name);
  const bool has = found != current.end();
  std::vector<Move> moves;
  const std::function<void(const std::string&, int)> add =
      [&](const std::string& value, int sign) {
        if (has && SameValue(knob, found->second, value)) {
          return;
        }
        for (const Move& move : moves) {
          if (SameValue(knob, move.value, value)) {
            return;
          }
        }
        moves.push_back(Move{value, sign});
      };
  if (!dimension.levels.empty()) {
    const std::vector<std::string>& levels = dimension.levels;
    if (knob.kind == KnobKind::kBool) {
      add("true", 1);
      add("false", -1);
      return moves;
    }
    size_t at = levels.size();
    for (size_t i = 0; has && i < levels.size(); ++i) {
      if (SameValue(knob, levels[i], found->second)) {
        at = i;
      }
    }
    const size_t start = at == levels.size() ? 0 : at + 1;
    for (size_t step = 0; step < levels.size() && moves.size() < 2; ++step) {
      add(levels[(start + step) % levels.size()], 0);
    }
    return moves;
  }
  double x = 0;
  const bool number = has && !knob.IsSpecial(found->second) &&
                      ParseDouble(found->second, &x);
  if (!number) {
    add(dimension.Value(InRange(dimension, 0.75)), 1);
    add(dimension.Value(InRange(dimension, 0.25)), -1);
    return moves;
  }
  const double step = (dimension.high - dimension.low) / 4.0;
  add(dimension.At(dimension.log ? x * 4.0 : x + step), 1);
  add(dimension.At(dimension.log ? x / 4.0 : x - step), -1);
  return moves;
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
  json->Key("bounds").BeginObject();
  for (const Dimension& dimension : dimensions) {
    json->Key(dimension.knob->name).BeginObject();
    if (!dimension.levels.empty()) {
      json->Key("levels").BeginArray();
      for (const std::string& level : dimension.levels) {
        json->String(level);
      }
      json->EndArray();
    } else {
      json->Key("low").Double(dimension.low);
      json->Key("high").Double(dimension.high);
      json->Key("log").Bool(dimension.log);
    }
    json->EndObject();
  }
  json->EndObject();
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

Status CheckRanges(const std::map<std::string, AutoTuneRange>& ranges) {
  for (const std::pair<const std::string, AutoTuneRange>& entry : ranges) {
    const std::string& name = entry.first;
    const AutoTuneRange& range = entry.second;
    const KnobInfo* knob = FindKnob(name);
    if (knob == nullptr || !knob->live()) {
      return Status::InvalidArgument(
          "AutoTuneOptions::ranges names no live knob", name);
    }
    switch (knob->kind) {
      case KnobKind::kInt:
      case KnobKind::kFloat:
        if (!range.levels.empty() || !(range.low < range.high)) {
          return Status::InvalidArgument(
              "AutoTuneOptions::ranges needs low < high for a number", name);
        }
        if (!knob->min.set || !knob->max.set || range.low < knob->min.value ||
            range.high > knob->max.value) {
          return Status::InvalidArgument(
              "AutoTuneOptions::ranges goes outside the knob's range", name);
        }
        break;
      case KnobKind::kBool:
      case KnobKind::kChoice: {
        const std::vector<std::string> allowed =
            knob->kind == KnobKind::kBool
                ? std::vector<std::string>{"false", "true"}
                : knob->choices;
        if (range.levels.size() < 2) {
          return Status::InvalidArgument(
              "AutoTuneOptions::ranges needs two or more levels for a choice",
              name);
        }
        for (const std::string& level : range.levels) {
          if (std::find(allowed.begin(), allowed.end(), level) ==
              allowed.end()) {
            return Status::InvalidArgument(
                "AutoTuneOptions::ranges names a level the knob does not have",
                name + "=" + level);
          }
        }
        break;
      }
      case KnobKind::kList:
      case KnobKind::kText:
        return Status::InvalidArgument(
            "AutoTuneOptions::ranges cannot narrow a list or text knob", name);
    }
  }
  return Status::OK();
}

void NarrowSpace(const std::map<std::string, AutoTuneRange>& ranges,
                 Space* space) {
  std::vector<Dimension> kept;
  for (Dimension& dimension : space->dimensions) {
    const std::string& name = dimension.knob->name;
    const std::map<std::string, AutoTuneRange>::const_iterator found =
        ranges.find(name);
    if (found == ranges.end()) {
      kept.push_back(std::move(dimension));
      continue;
    }
    const AutoTuneRange& range = found->second;
    if (!dimension.levels.empty()) {
      std::vector<std::string> levels;
      for (const std::string& level : dimension.levels) {
        if (std::find(range.levels.begin(), range.levels.end(), level) !=
            range.levels.end()) {
          levels.push_back(level);
        }
      }
      if (levels.size() < 2) {
        space->fixed.emplace_back(name, "the given range leaves one value");
        continue;
      }
      dimension.levels = std::move(levels);
    } else {
      const double low = std::max(dimension.low, range.low);
      const double high = std::min(dimension.high, range.high);
      if (!(low < high)) {
        space->fixed.emplace_back(name, "the given range is empty here");
        continue;
      }
      dimension.low = low;
      dimension.high = high;
      dimension.log = low > 0 && high / low >= Dimension::kLogRatio;
      dimension.specials.clear();
    }
    kept.push_back(std::move(dimension));
  }
  space->dimensions = std::move(kept);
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

Settings MoveChange(const Space& space, const Settings& current,
                    const Settings& values) {
  Settings change;
  Settings merged = current;
  for (const Dimension& dimension : space.dimensions) {
    const KnobInfo& knob = *dimension.knob;
    const Settings::const_iterator wanted = values.find(knob.name);
    const bool opened = wanted == values.end() &&
                        current.count(knob.name) == 0 && !knob.needs.empty() &&
                        !Opens(knob, current);
    if (wanted == values.end() && !opened) {
      continue;
    }
    if (!Opens(knob, merged)) {
      continue;
    }
    const std::string value =
        wanted != values.end() ? wanted->second : Middle(dimension);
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
