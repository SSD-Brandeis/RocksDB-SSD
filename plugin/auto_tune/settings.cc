#include "plugin/auto_tune/settings.h"

#include <algorithm>
#include <functional>
#include <memory>
#include <unordered_map>
#include <vector>

#include "plugin/auto_tune/knobs.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/rate_limiter.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/table.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

using OptionMap = std::unordered_map<std::string, std::string>;

const char kTable[] = "ColumnFamilyOptions.table_factory";
const char kBlockCache[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.block_cache";
const char kFilterPolicy[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.filter_policy";
const char kPrefixExtractor[] = "ColumnFamilyOptions.prefix_extractor";
const char kMemtableFactory[] = "AdvancedColumnFamilyOptions.memtable_factory";
const char kRowCache[] = "DBOptions.row_cache";
const char kRateLimiter[] = "DBOptions.rate_limiter";

// Options read through their objects rather than through option strings.
bool ReadThroughObject(const KnobInfo& knob) {
  const std::string top = knob.path.substr(0, knob.path.find('.'));
  return top == "filter_policy" || top == "prefix_extractor" ||
         top == "block_cache" || top == "row_cache" || top == "rate_limiter" ||
         knob.name == kTable || knob.name == kMemtableFactory;
}

bool Lookup(const OptionMap& options, const std::string& path,
            std::string* value) {
  const size_t dot = path.find('.');
  const OptionMap::const_iterator found = options.find(path.substr(0, dot));
  if (found == options.end()) {
    return false;
  }
  if (dot == std::string::npos) {
    *value = found->second;
    return true;
  }
  OptionMap fields;
  if (!StringToMap(found->second, &fields).ok()) {
    return false;
  }
  return Lookup(fields, path.substr(dot + 1), value);
}

std::vector<std::string> Split(const std::string& text, char separator) {
  std::vector<std::string> parts;
  size_t start = 0;
  while (true) {
    const size_t end = text.find(separator, start);
    parts.push_back(text.substr(start, end - start));
    if (end == std::string::npos) {
      return parts;
    }
    start = end + 1;
  }
}

// A customizable object serializes as its id, or as {id=...;field=...}.
std::string ObjectIdOf(const std::string& serialized) {
  OptionMap fields;
  if (!serialized.empty() && serialized[0] == '{' &&
      StringToMap(serialized, &fields).ok() && fields.count("id") > 0) {
    return fields["id"];
  }
  return serialized;
}

void ReadFilterPolicy(const std::string& serialized, Settings* settings) {
  const std::string prefix = std::string(kFilterPolicy) + ".";
  const std::string id = ObjectIdOf(serialized);
  if (id.empty() || id == "nullptr") {
    (*settings)[kFilterPolicy] = "nullptr";
    return;
  }
  const std::vector<std::string> parts = Split(id, ':');
  if (parts[0] == "bloomfilter" && parts.size() >= 2) {
    (*settings)[kFilterPolicy] = "NewBloomFilterPolicy";
    (*settings)[prefix + "NewBloomFilterPolicy.bits_per_key"] = parts[1];
  } else if (parts[0] == "ribbonfilter" && parts.size() >= 3) {
    (*settings)[kFilterPolicy] = "NewRibbonFilterPolicy";
    (*settings)[prefix + "NewRibbonFilterPolicy.bloom_equivalent_bits_per_key"] =
        parts[1];
    (*settings)[prefix + "NewRibbonFilterPolicy.bloom_before_level"] = parts[2];
  } else {
    (*settings)[kFilterPolicy] = id;
  }
}

void ReadPrefixExtractor(const std::string& serialized, Settings* settings) {
  const std::string id = ObjectIdOf(serialized);
  if (id.empty() || id == "nullptr") {
    (*settings)[kPrefixExtractor] = "nullptr";
    return;
  }
  if (id == "rocksdb.Noop") {
    (*settings)[kPrefixExtractor] = "NewNoopTransform";
    return;
  }
  const std::string prefix = std::string(kPrefixExtractor) + ".";
  const std::string length = Split(id, '.').back();
  const std::string name = id.substr(0, id.size() - length.size());
  if (name == "rocksdb.FixedPrefix.") {
    (*settings)[kPrefixExtractor] = "NewFixedPrefixTransform";
    (*settings)[prefix + "NewFixedPrefixTransform.prefix_len"] = length;
  } else if (name == "rocksdb.CappedPrefix.") {
    (*settings)[kPrefixExtractor] = "NewCappedPrefixTransform";
    (*settings)[prefix + "NewCappedPrefixTransform.cap_len"] = length;
  } else {
    (*settings)[kPrefixExtractor] = id;
  }
}

std::string CacheChoice(const Cache& cache) {
  const std::string name = cache.Name();
  if (name == "LRUCache") {
    return "LRUCacheOptions";
  }
  if (name == "AutoHyperClockCache" || name == "FixedHyperClockCache" ||
      name == "HyperClockCache") {
    return "HyperClockCacheOptions";
  }
  if (name == "TieredCache") {
    return "TieredCacheOptions";
  }
  return name;
}

// The cache's choice and, for each knob of `call` under that choice, its
// capacity or strict_capacity_limit.
void ReadCache(const char* option, ApplyCall call,
               const std::shared_ptr<Cache>& cache, Settings* settings) {
  if (cache == nullptr) {
    (*settings)[option] = "nullptr";
    return;
  }
  const std::string choice = CacheChoice(*cache);
  (*settings)[option] = choice;
  const std::string prefix = std::string(option) + "." + choice + ".";
  for (const KnobInfo& knob : KnobTable()) {
    if (knob.call != call || knob.name.rfind(prefix, 0) != 0) {
      continue;
    }
    const std::string field = knob.path.substr(knob.path.rfind('.') + 1);
    if (field == "capacity" || field == "total_capacity") {
      (*settings)[knob.name] = std::to_string(cache->GetCapacity());
    } else if (field == "strict_capacity_limit") {
      (*settings)[knob.name] = cache->HasStrictCapacityLimit() ? "true" : "false";
    }
  }
}

void ReadRateLimiter(const std::shared_ptr<RateLimiter>& limiter,
                     Settings* settings) {
  if (limiter == nullptr) {
    (*settings)[kRateLimiter] = "nullptr";
    return;
  }
  (*settings)[kRateLimiter] = "NewGenericRateLimiter";
  (*settings)[std::string(kRateLimiter) +
              ".NewGenericRateLimiter.rate_bytes_per_sec"] =
      std::to_string(limiter->GetBytesPerSecond());
}

std::string MemtableChoice(const std::string& serialized) {
  const std::string id = ObjectIdOf(serialized);
  if (id == "HashSkipListRepFactory" || id == "HashLinkListRepFactory") {
    return "New" + id;
  }
  return id;
}

}  // namespace

Status ReadSettings(DB* db, ColumnFamilyHandle* column_family,
                    Settings* settings) {
  settings->clear();
  const ConfigOptions config;
  const DBOptions db_options = db->GetDBOptions();
  const Options options = db->GetOptions(column_family);

  std::string text;
  Status s = GetStringFromDBOptions(config, db_options, &text);
  OptionMap db_map;
  if (s.ok()) {
    s = StringToMap(text, &db_map);
  }
  OptionMap cf_map;
  if (s.ok()) {
    s = GetStringFromColumnFamilyOptions(config, ColumnFamilyOptions(options),
                                         &text);
  }
  if (s.ok()) {
    s = StringToMap(text, &cf_map);
  }
  OptionMap table_map;
  const BlockBasedTableOptions* table = nullptr;
  if (s.ok() && options.table_factory != nullptr) {
    if (options.table_factory->IsInstanceOf(
            TableFactory::kBlockBasedTableName())) {
      (*settings)[kTable] = "BlockBasedTableOptions";
      table = options.table_factory->GetOptions<BlockBasedTableOptions>();
      s = options.table_factory->GetOptionString(config, &text);
      if (s.ok()) {
        s = StringToMap(text, &table_map);
      }
    } else {
      (*settings)[kTable] = std::string(options.table_factory->Name()) +
                            "Options";
    }
  }
  if (!s.ok()) {
    return s;
  }

  for (const KnobInfo& knob : KnobTable()) {
    if (ReadThroughObject(knob)) {
      continue;
    }
    const OptionMap& section = knob.section == OptionSection::kDB   ? db_map
                               : knob.section == OptionSection::kCF ? cf_map
                                                                    : table_map;
    std::string value;
    if (Lookup(section, knob.path, &value)) {
      (*settings)[knob.name] =
          knob.kind == KnobKind::kText ? UnescapeOptionString(value) : value;
    } else if ((knob.kind == KnobKind::kText || knob.kind == KnobKind::kList) &&
               (knob.section != OptionSection::kTable || table != nullptr)) {
      (*settings)[knob.name] = "";
    }
  }
  if (table != nullptr) {
    std::string id;
    if (Lookup(table_map, "filter_policy", &id)) {
      ReadFilterPolicy(id, settings);
    }
    if (table->block_cache != nullptr) {
      ReadCache(kBlockCache, ApplyCall::kBlockCache, table->block_cache,
                settings);
    }
  }
  std::string value;
  if (Lookup(cf_map, "prefix_extractor", &value)) {
    ReadPrefixExtractor(value, settings);
  }
  if (Lookup(cf_map, "memtable_factory", &value)) {
    (*settings)[kMemtableFactory] = MemtableChoice(value);
  }
  ReadCache(kRowCache, ApplyCall::kRowCache, db_options.row_cache, settings);
  ReadRateLimiter(db_options.rate_limiter, settings);
  return Status::OK();
}

bool Holds(const KnobCondition& condition, const Settings& settings) {
  const Settings::const_iterator found = settings.find(condition.knob);
  if (found == settings.end()) {
    return false;
  }
  const KnobInfo* knob = FindKnob(condition.knob);
  const std::function<bool(const std::string&)> same =
      [&](const std::string& value) {
        return knob != nullptr ? SameValue(*knob, found->second, value)
                               : found->second == value;
      };
  switch (condition.test) {
    case KnobCondition::Test::kOneOf:
      return std::any_of(condition.values.begin(), condition.values.end(),
                         same);
    case KnobCondition::Test::kNoneOf:
      return std::none_of(condition.values.begin(), condition.values.end(),
                          same);
    case KnobCondition::Test::kAbove: {
      double value = 0;
      double limit = 0;
      return !condition.values.empty() && ParseDouble(found->second, &value) &&
             ParseDouble(condition.values[0], &limit) && value > limit;
    }
  }
  return false;
}

std::string Describe(const KnobCondition& condition) {
  std::string text = condition.knob;
  switch (condition.test) {
    case KnobCondition::Test::kOneOf:
      text += " in {";
      break;
    case KnobCondition::Test::kNoneOf:
      text += " not in {";
      break;
    case KnobCondition::Test::kAbove:
      return text + " > " +
             (condition.values.empty() ? "" : condition.values[0]);
  }
  for (size_t i = 0; i < condition.values.size(); ++i) {
    text += (i > 0 ? ", " : "") + condition.values[i];
  }
  return text + "}";
}

Settings Merge(const Settings& current, const Settings& change) {
  Settings merged = current;
  for (const std::pair<const std::string, std::string>& entry : change) {
    merged[entry.first] = entry.second;
  }
  return merged;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
