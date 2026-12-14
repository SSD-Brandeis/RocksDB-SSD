#include "plugin/auto_tune/knobs.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <unordered_map>

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// RocksDB writes doubles into option strings with six decimals.
constexpr double kOptionStringPrecision = 5e-7;
// Filter ids keep bits per key in thousandths (BloomLikeFilterPolicy keeps
// millibits).
constexpr double kFilterBitsPrecision = 5e-4;

using KnobIndex = std::unordered_map<std::string, const KnobInfo*>;

// Never freed, like KnobTable().
const KnobIndex* BuildIndex() {
  KnobIndex* index = new KnobIndex();
  for (const KnobInfo& knob : KnobTable()) {
    index->emplace(knob.name, &knob);
  }
  return index;
}

std::string Trim(const std::string& text) {
  const size_t begin = text.find_first_not_of(" \t");
  if (begin == std::string::npos) {
    return std::string();
  }
  const size_t end = text.find_last_not_of(" \t");
  return text.substr(begin, end - begin + 1);
}

bool IsFilterBits(const KnobInfo& knob) {
  return knob.kind == KnobKind::kFloat &&
         knob.path.rfind("filter_policy.", 0) == 0;
}

bool SameScalar(const KnobInfo& knob, KnobKind kind, const std::string& a,
                const std::string& b) {
  switch (kind) {
    case KnobKind::kBool: {
      bool x = false;
      bool y = false;
      if (ParseBool(a, &x) && ParseBool(b, &y)) {
        return x == y;
      }
      break;
    }
    case KnobKind::kInt: {
      Integer x{};
      Integer y{};
      if (ParseInteger(a, &x) && ParseInteger(b, &y)) {
        return (x.magnitude == 0 && y.magnitude == 0) ||
               (x.negative == y.negative && x.magnitude == y.magnitude);
      }
      break;
    }
    case KnobKind::kFloat: {
      double x = 0;
      double y = 0;
      if (ParseDouble(a, &x) && ParseDouble(b, &y)) {
        const double tolerance =
            IsFilterBits(knob)
                ? kFilterBitsPrecision
                : kOptionStringPrecision +
                      1e-9 * std::max(std::fabs(x), std::fabs(y));
        return std::fabs(x - y) <= tolerance;
      }
      break;
    }
    case KnobKind::kChoice:
    case KnobKind::kList:
    case KnobKind::kText:
      break;
  }
  return Trim(a) == Trim(b);
}

}  // namespace

bool KnobInfo::IsSpecial(const std::string& value) const {
  for (const SpecialValue& special : specials) {
    if (SameValue(*this, special.value, value)) {
      return true;
    }
  }
  return false;
}

const KnobInfo* FindKnob(const std::string& name) {
  static const KnobIndex* const index = BuildIndex();
  const KnobIndex::const_iterator found = index->find(name);
  return found == index->end() ? nullptr : found->second;
}

bool ParseBool(const std::string& text, bool* value) {
  const std::string trimmed = Trim(text);
  if (trimmed == "true" || trimmed == "1") {
    *value = true;
    return true;
  }
  if (trimmed == "false" || trimmed == "0") {
    *value = false;
    return true;
  }
  return false;
}

bool ParseInteger(const std::string& text, Integer* value) {
  const std::string trimmed = Trim(text);
  size_t start = 0;
  bool negative = false;
  if (!trimmed.empty() && (trimmed[0] == '-' || trimmed[0] == '+')) {
    negative = trimmed[0] == '-';
    start = 1;
  }
  if (start == trimmed.size() ||
      trimmed.find_first_not_of("0123456789", start) != std::string::npos) {
    return false;
  }
  errno = 0;
  const unsigned long long magnitude =
      std::strtoull(trimmed.c_str() + start, nullptr, 10);
  if (errno == ERANGE) {
    return false;
  }
  if (negative && magnitude > (uint64_t{1} << 63)) {
    return false;
  }
  value->negative = negative && magnitude != 0;
  value->magnitude = magnitude;
  return true;
}

bool ParseDouble(const std::string& text, double* value) {
  const std::string trimmed = Trim(text);
  if (trimmed.empty()) {
    return false;
  }
  char* end = nullptr;
  errno = 0;
  const double parsed = std::strtod(trimmed.c_str(), &end);
  if (end != trimmed.c_str() + trimmed.size() || errno == ERANGE ||
      !std::isfinite(parsed)) {
    return false;
  }
  *value = parsed;
  return true;
}

std::vector<std::string> SplitList(const std::string& text) {
  std::vector<std::string> items;
  size_t start = 0;
  while (start <= text.size()) {
    size_t end = text.find(':', start);
    if (end == std::string::npos) {
      end = text.size();
    }
    std::string item = Trim(text.substr(start, end - start));
    if (!item.empty()) {
      items.push_back(std::move(item));
    }
    start = end + 1;
  }
  return items;
}

bool FitsType(const KnobInfo& knob, const Integer& value) {
  const std::string& type = knob.cpp_type;
  uint64_t positive = 0;
  uint64_t negative = 0;
  if (type == "int" || type == "int32_t") {
    positive = std::numeric_limits<int32_t>::max();
    negative = uint64_t{1} << 31;
  } else if (type == "int64_t") {
    positive = std::numeric_limits<int64_t>::max();
    negative = uint64_t{1} << 63;
  } else if (type == "unsigned int" || type == "uint32_t") {
    positive = std::numeric_limits<uint32_t>::max();
  } else if (type == "uint64_t" || type == "size_t") {
    positive = std::numeric_limits<uint64_t>::max();
  } else {
    return true;
  }
  return value.negative ? value.magnitude <= negative
                        : value.magnitude <= positive;
}

bool SameValue(const KnobInfo& knob, const std::string& a,
               const std::string& b) {
  if (knob.kind != KnobKind::kList) {
    return SameScalar(knob, knob.kind, a, b);
  }
  const std::vector<std::string> x = SplitList(a);
  const std::vector<std::string> y = SplitList(b);
  if (x.size() != y.size()) {
    return false;
  }
  const KnobKind item = knob.choices.empty() ? KnobKind::kInt : KnobKind::kChoice;
  for (size_t i = 0; i < x.size(); ++i) {
    if (!SameScalar(knob, item, x[i], y[i])) {
      return false;
    }
  }
  return true;
}

const char* ApplyCallName(ApplyCall call) {
  switch (call) {
    case ApplyCall::kSetDBOptions:
      return "SetDBOptions";
    case ApplyCall::kSetOptions:
      return "SetOptions";
    case ApplyCall::kBlockCache:
      return "block_cache API";
    case ApplyCall::kRowCache:
      return "row_cache API";
    case ApplyCall::kRateLimiter:
      return "rate_limiter API";
    case ApplyCall::kNone:
      break;
  }
  return "none";
}

const char* TakesEffectName(TakesEffect effect) {
  switch (effect) {
    case TakesEffect::kNow:
      return "now";
    case TakesEffect::kNewFiles:
      return "new files";
    case TakesEffect::kNewReaders:
      return "new readers";
  }
  return "unknown";
}

const char* ProvenanceName(Provenance provenance) {
  switch (provenance) {
    case Provenance::kSource:
      return "source";
    case Provenance::kDoc:
      return "doc";
    case Provenance::kHardware:
      return "hardware";
    case Provenance::kChosen:
      return "chosen";
    case Provenance::kPolicy:
      return "policy";
  }
  return "unknown";
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
