#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// The knobs the tuner may change on an open database, and the other options
// their conditions and rules read. Knob values are text in the form RocksDB's
// option strings use ("true", "kLZ4Compression", "1:1:1", "0.75").

enum class KnobKind : uint8_t { kBool, kInt, kFloat, kChoice, kList, kText };

// Where the option lives: DBOptions, ColumnFamilyOptions or the block-based
// table options of the column family.
enum class OptionSection : uint8_t { kDB, kCF, kTable };

// How the knob is changed on an open database. kNone marks an option that is
// only read (a condition or rule depends on it, but it needs a reopen).
enum class ApplyCall : uint8_t {
  kSetDBOptions,
  kSetOptions,
  kBlockCache,
  kRowCache,
  kRateLimiter,
  kNone,
};

// When a change starts to act: at once, on SST files written after it, or on
// SST files opened after it.
enum class TakesEffect : uint8_t { kNow, kNewFiles, kNewReaders };

// Who says a bound or rule holds. kChosen (our own search ranges) only warns;
// kPolicy is a rule of the tuner itself and always holds.
enum class Provenance : uint8_t { kSource, kDoc, kHardware, kChosen, kPolicy };

struct SpecialValue {
  std::string value;
  std::string meaning;
};

// A test on another option's value.
struct KnobCondition {
  enum class Test : uint8_t { kOneOf, kNoneOf, kAbove };
  std::string knob;
  Test test;
  // kAbove: a single number.
  std::vector<std::string> values;
};

struct Bound {
  bool set;
  double value;
  Provenance provenance;
};

struct KnobInfo {
  // The catalog's name, e.g. ColumnFamilyOptions.compression_opts.level.
  std::string name;
  OptionSection section;
  // The option below its section, e.g. compression_opts.level, or
  // filter_policy.NewBloomFilterPolicy.bits_per_key for a factory parameter.
  std::string path;
  std::string cpp_type;
  KnobKind kind;
  ApplyCall call;
  TakesEffect effect;
  bool has_default;
  std::string default_value;
  Bound min;
  Bound max;
  // Choices; for kList, the allowed items.
  std::vector<std::string> choices;
  Provenance choices_provenance;
  // Values outside [min, max] with a meaning (0 = disabled, -1 = auto, ...).
  std::vector<SpecialValue> specials;
  // Must hold to set the knob at all (a factory parameter needs its factory).
  std::vector<KnobCondition> needs;
  // Must hold for the knob to have an effect.
  std::vector<KnobCondition> opened_by;
  // The knob tree's group and branch.
  std::string group;
  std::string branch;
  // The header line that documents the option.
  std::string source;

  bool live() const { return call != ApplyCall::kNone; }
  bool IsSpecial(const std::string& value) const;
};

// Every live knob, then the read-only options. Built in; nothing is read from
// disk.
const std::vector<KnobInfo>& KnobTable();
size_t NumLiveKnobs();
// nullptr when the name is not in the table.
const KnobInfo* FindKnob(const std::string& name);

// Value text. Integers are plain decimal; the sign is kept apart so the full
// uint64_t range fits.
struct Integer {
  bool negative;
  uint64_t magnitude;
};
bool ParseBool(const std::string& text, bool* value);
bool ParseInteger(const std::string& text, Integer* value);
bool ParseDouble(const std::string& text, double* value);
std::vector<std::string> SplitList(const std::string& text);
// Whether the value fits the knob's C++ type (integers only; others fit).
bool FitsType(const KnobInfo& knob, const Integer& value);
// Whether two texts hold the same value: numbers compare as numbers, doubles
// to the precision RocksDB keeps (six decimals in option strings, thousandths
// of a bit in filter ids), lists item by item.
bool SameValue(const KnobInfo& knob, const std::string& a,
               const std::string& b);

const char* ApplyCallName(ApplyCall call);
const char* TakesEffectName(TakesEffect effect);
const char* ProvenanceName(Provenance provenance);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
