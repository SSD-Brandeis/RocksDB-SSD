#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/knobs.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/validate.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/rate_limiter.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/table.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

using Pairs = std::vector<std::pair<std::string, std::string>>;

struct GoldenObject {
  std::string option;
  std::string choice;
  Pairs params;
};

// One change rendered by src/llsm/harness/options.py (Renderer.changes).
struct GoldenCase {
  Pairs current;
  Pairs change;
  Pairs db;
  Pairs cf;
  Pairs table;
  std::vector<GoldenObject> objects;
  Pairs block_cache;
  Pairs row_cache;
  Pairs rate_limiter;
  Pairs calls;
};

const std::vector<GoldenCase>& GoldenCases() {
  static const std::vector<GoldenCase>* const cases =
      new std::vector<GoldenCase>{
#include "plugin/auto_tune/auto_tune_change_golden.inc"
      };
  return *cases;
}

const std::string kBbt =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.";
const std::string kFilter = kBbt + "filter_policy";
const std::string kBloomBits = kFilter + ".NewBloomFilterPolicy.bits_per_key";
constexpr uint64_t kMB = 1 << 20;

Settings ToSettings(const Pairs& pairs) {
  return Settings(pairs.begin(), pairs.end());
}

Settings CatalogDefaults() {
  Settings settings;
  for (const KnobInfo& knob : KnobTable()) {
    if (knob.has_default) {
      settings[knob.name] = knob.default_value;
    }
  }
  return settings;
}

// The catalog's defaults with a 10-bit Bloom filter.
Settings Defaults() {
  Settings settings = CatalogDefaults();
  settings[kFilter] = "NewBloomFilterPolicy";
  settings[kBloomBits] = "10";
  return settings;
}

const KnobInfo* KnobAt(OptionSection section, const std::string& path) {
  for (const KnobInfo& knob : KnobTable()) {
    if (knob.section == section && knob.path == path) {
      return &knob;
    }
  }
  return nullptr;
}

std::set<std::string> Codes(const std::vector<Issue>& issues) {
  std::set<std::string> codes;
  for (const Issue& issue : issues) {
    codes.insert(issue.code);
  }
  return codes;
}

std::string Describe(const std::vector<Issue>& issues) {
  JsonWriter json;
  WriteIssuesJson(issues, &json);
  return json.str();
}

bool ValidValue(const KnobInfo& knob, const std::string& value) {
  switch (knob.kind) {
    case KnobKind::kBool: {
      bool parsed = false;
      return ParseBool(value, &parsed);
    }
    case KnobKind::kInt: {
      Integer parsed{};
      return ParseInteger(value, &parsed) && FitsType(knob, parsed);
    }
    case KnobKind::kFloat: {
      double parsed = 0;
      return ParseDouble(value, &parsed);
    }
    case KnobKind::kChoice:
      return std::find(knob.choices.begin(), knob.choices.end(), value) !=
             knob.choices.end();
    case KnobKind::kList:
      for (const std::string& item : SplitList(value)) {
        Integer parsed{};
        const bool ok =
            knob.choices.empty()
                ? ParseInteger(item, &parsed)
                : std::find(knob.choices.begin(), knob.choices.end(), item) !=
                      knob.choices.end();
        if (!ok) {
          return false;
        }
      }
      return true;
    case KnobKind::kText:
      return true;
  }
  return false;
}

// Compares an option-string value field by field, as RocksDB reads it.
void ExpectSameOption(OptionSection section, const std::string& path,
                      const std::string& expected, const std::string& actual) {
  SCOPED_TRACE(path);
  if (expected.empty() || expected[0] != '{') {
    const KnobInfo* knob = KnobAt(section, path);
    ASSERT_NE(knob, nullptr);
    EXPECT_TRUE(SameValue(*knob, expected, actual))
        << expected << " vs " << actual;
    return;
  }
  std::unordered_map<std::string, std::string> want;
  std::unordered_map<std::string, std::string> got;
  ASSERT_OK(StringToMap(expected, &want));
  ASSERT_OK(StringToMap(actual, &got));
  ASSERT_EQ(want.size(), got.size()) << expected << " vs " << actual;
  for (const std::pair<const std::string, std::string>& field : want) {
    ASSERT_EQ(got.count(field.first), 1u) << field.first;
    ExpectSameOption(section, path + "." + field.first, field.second,
                     got[field.first]);
  }
}

void ExpectSameOptions(OptionSection section, const Pairs& expected,
                       std::map<std::string, std::string> actual) {
  for (const std::pair<std::string, std::string>& entry : expected) {
    ASSERT_EQ(actual.count(entry.first), 1u) << entry.first;
    ExpectSameOption(section, entry.first, entry.second, actual[entry.first]);
    actual.erase(entry.first);
  }
  EXPECT_TRUE(actual.empty()) << actual.begin()->first;
}

std::string ExpectedObjectId(const GoldenObject& object) {
  const Settings params = ToSettings(object.params);
  const auto number = [&](const char* name) {
    double value = 0;
    EXPECT_TRUE(ParseDouble(params.at(name), &value)) << name;
    return value;
  };
  if (object.choice == "nullptr") {
    return "nullptr";
  }
  if (object.choice == "NewBloomFilterPolicy") {
    std::unique_ptr<const FilterPolicy> policy(
        NewBloomFilterPolicy(number("bits_per_key")));
    return policy->GetId();
  }
  if (object.choice == "NewRibbonFilterPolicy") {
    std::unique_ptr<const FilterPolicy> policy(NewRibbonFilterPolicy(
        number("bloom_equivalent_bits_per_key"),
        static_cast<int>(number("bloom_before_level"))));
    return policy->GetId();
  }
  if (object.choice == "NewFixedPrefixTransform") {
    std::unique_ptr<const SliceTransform> transform(NewFixedPrefixTransform(
        static_cast<size_t>(number("prefix_len"))));
    return transform->GetId();
  }
  if (object.choice == "NewNoopTransform") {
    std::unique_ptr<const SliceTransform> transform(NewNoopTransform());
    return transform->GetId();
  }
  if (object.choice == "NewCappedPrefixTransform") {
    std::unique_ptr<const SliceTransform> transform(
        NewCappedPrefixTransform(static_cast<size_t>(number("cap_len"))));
    return transform->GetId();
  }
  ADD_FAILURE() << "unknown object " << object.choice;
  return "";
}

template <typename T>
void ExpectField(const Pairs& expected, const char* field,
                 const std::optional<T>& actual) {
  const Settings fields = ToSettings(expected);
  const Settings::const_iterator found = fields.find(field);
  if (found == fields.end()) {
    EXPECT_FALSE(actual.has_value()) << field;
    return;
  }
  ASSERT_TRUE(actual.has_value()) << field;
  if constexpr (std::is_same_v<T, bool>) {
    EXPECT_EQ(found->second, *actual ? "true" : "false") << field;
  } else {
    EXPECT_EQ(found->second, std::to_string(*actual)) << field;
  }
}

}  // namespace

TEST(KnobTableTest, LiveKnobsComeFirstAndAreWellFormed) {
  const std::vector<KnobInfo>& table = KnobTable();
  ASSERT_EQ(NumLiveKnobs(), 147u);
  ASSERT_GT(table.size(), NumLiveKnobs());
  std::set<std::string> names;
  for (size_t i = 0; i < table.size(); ++i) {
    const KnobInfo& knob = table[i];
    SCOPED_TRACE(knob.name);
    EXPECT_EQ(knob.live(), i < NumLiveKnobs());
    EXPECT_TRUE(names.insert(knob.name).second);
    EXPECT_EQ(FindKnob(knob.name), &knob);
    EXPECT_FALSE(knob.path.empty());
    EXPECT_NE(knob.name.find(knob.path), std::string::npos);
    if (knob.has_default) {
      EXPECT_TRUE(ValidValue(knob, knob.default_value)) << knob.default_value;
    }
    if (knob.min.set && knob.max.set) {
      EXPECT_LE(knob.min.value, knob.max.value);
    }
    if (knob.kind == KnobKind::kChoice) {
      EXPECT_FALSE(knob.choices.empty());
    }
    for (const SpecialValue& special : knob.specials) {
      EXPECT_TRUE(ValidValue(knob, special.value)) << special.value;
      EXPECT_TRUE(knob.IsSpecial(special.value));
    }
    for (const std::vector<KnobCondition>* conditions :
         {&knob.needs, &knob.opened_by}) {
      for (const KnobCondition& condition : *conditions) {
        EXPECT_NE(FindKnob(condition.knob), nullptr) << condition.knob;
        EXPECT_FALSE(condition.values.empty());
      }
    }
  }
  EXPECT_EQ(FindKnob("DBOptions.no_such_knob"), nullptr);
}

TEST(KnobValueTest, ParsesAndCompares) {
  Integer value{};
  ASSERT_TRUE(ParseInteger("18446744073709551615", &value));
  EXPECT_EQ(value.magnitude, std::numeric_limits<uint64_t>::max());
  EXPECT_FALSE(ParseInteger("18446744073709551616", &value));
  ASSERT_TRUE(ParseInteger("-9223372036854775808", &value));
  EXPECT_TRUE(value.negative);
  EXPECT_FALSE(ParseInteger("-9223372036854775809", &value));
  EXPECT_FALSE(ParseInteger("1.5", &value));
  EXPECT_FALSE(ParseInteger("", &value));
  EXPECT_FALSE(ParseInteger("64MB", &value));
  ASSERT_TRUE(ParseInteger(" +7 ", &value));
  EXPECT_EQ(value.magnitude, 7u);

  const KnobInfo& open_files = *FindKnob("DBOptions.max_open_files");
  Integer fits{};
  ASSERT_TRUE(ParseInteger("2147483647", &fits));
  EXPECT_TRUE(FitsType(open_files, fits));
  ASSERT_TRUE(ParseInteger("2147483648", &fits));
  EXPECT_FALSE(FitsType(open_files, fits));
  ASSERT_TRUE(ParseInteger("-2147483648", &fits));
  EXPECT_TRUE(FitsType(open_files, fits));

  const KnobInfo& ratio =
      *FindKnob("AdvancedColumnFamilyOptions.read_triggered_compaction_threshold");
  EXPECT_TRUE(SameValue(ratio, "0.0012345678", "0.001235"));
  EXPECT_FALSE(SameValue(ratio, "0.0012", "0.0013"));
  EXPECT_TRUE(SameValue(*FindKnob(kBloomBits), "12.3456", "12.346"));
  EXPECT_FALSE(SameValue(*FindKnob(kBloomBits), "12.3456", "12.35"));
  EXPECT_TRUE(SameValue(open_files, "-1", "-1"));
  EXPECT_TRUE(SameValue(open_files, "0", "-0"));
  EXPECT_TRUE(
      SameValue(*FindKnob("DBOptions.strict_bytes_per_sync"), "true", "1"));
  const KnobInfo& additional = *FindKnob(
      "AdvancedColumnFamilyOptions.max_bytes_for_level_multiplier_additional");
  EXPECT_TRUE(SameValue(additional, "1:1:1", "1:1:1:"));
  EXPECT_FALSE(SameValue(additional, "1:1:1", "1:1"));
  const KnobInfo& per_level =
      *FindKnob("AdvancedColumnFamilyOptions.compression_per_level");
  EXPECT_FALSE(
      SameValue(per_level, "kNoCompression:kZSTD", "kZSTD:kNoCompression"));
  EXPECT_EQ(SplitList("a::b:"), std::vector<std::string>({"a", "b"}));

  EXPECT_TRUE(FindKnob("ColumnFamilyOptions.level0_file_num_compaction_trigger")
                  ->IsSpecial("-1"));
  EXPECT_FALSE(FindKnob("ColumnFamilyOptions.level0_file_num_compaction_trigger")
                   ->IsSpecial("4"));
}

class KnobsDBTest : public testing::Test {
 protected:
  KnobsDBTest() : dbname_(test::PerThreadDBPath("auto_tune_knobs_test")) {
    options_.create_if_missing = true;
    EXPECT_OK(DestroyDB(dbname_, options_));
  }
  ~KnobsDBTest() override {
    Close();
    EXPECT_OK(DestroyDB(dbname_, options_));
  }

  void Open() {
    Close();
    ASSERT_OK(DestroyDB(dbname_, options_));
    ASSERT_OK(DB::Open(options_, dbname_, &db_));
  }

  void Close() {
    if (db_ != nullptr) {
      EXPECT_OK(db_->Close());
      db_.reset();
    }
  }

  Settings Read() {
    Settings settings;
    EXPECT_OK(ReadSettings(db_.get(), db_->DefaultColumnFamily(), &settings));
    return settings;
  }

  void UseTable(const BlockBasedTableOptions& table) {
    options_.table_factory.reset(NewBlockBasedTableFactory(table));
  }

  std::string dbname_;
  Options options_;
  std::unique_ptr<DB> db_;
};

TEST_F(KnobsDBTest, ReadsEveryLiveKnobAtItsDefault) {
  BlockBasedTableOptions table;
  table.filter_policy.reset(NewBloomFilterPolicy(10));
  UseTable(table);
  Open();
  const Settings settings = Read();
  // Where RocksDB's effective default differs from the catalog's, and why.
  const std::map<std::string, std::string> differ = {
      {"ColumnFamilyOptions.compression",
       "the catalog has RocksDB's default for a build with LZ4"},
      {kFilter, "this test opens the database with a Bloom filter"},
  };
  size_t read = 0;
  for (size_t i = 0; i < NumLiveKnobs(); ++i) {
    const KnobInfo& knob = KnobTable()[i];
    SCOPED_TRACE(knob.name);
    const bool applies =
        std::all_of(knob.needs.begin(), knob.needs.end(),
                    [&](const KnobCondition& condition) {
                      const Settings::const_iterator found =
                          settings.find(condition.knob);
                      return found != settings.end() &&
                             std::find(condition.values.begin(),
                                       condition.values.end(), found->second) !=
                                 condition.values.end();
                    });
    const Settings::const_iterator found = settings.find(knob.name);
    if (!applies) {
      EXPECT_EQ(found, settings.end());
      continue;
    }
    ASSERT_NE(found, settings.end());
    ++read;
    if (!knob.has_default || differ.count(knob.name) > 0) {
      continue;
    }
    EXPECT_TRUE(SameValue(knob, knob.default_value, found->second) ||
                knob.IsSpecial(knob.default_value))
        << "catalog " << knob.default_value << ", RocksDB " << found->second;
  }
  EXPECT_GT(read, 120u);
  EXPECT_EQ(settings.at(kFilter), "NewBloomFilterPolicy");
  EXPECT_EQ(settings.at(kBloomBits), "10");
  EXPECT_EQ(settings.at(kBbt + "block_cache"), "HyperClockCacheOptions");
  EXPECT_EQ(settings.at(kBbt + "block_cache.HyperClockCacheOptions.capacity"),
            std::to_string(32 * kMB));
  EXPECT_EQ(settings.at("ColumnFamilyOptions.prefix_extractor"), "nullptr");
  EXPECT_EQ(settings.at("DBOptions.row_cache"), "nullptr");
  EXPECT_EQ(settings.at("DBOptions.rate_limiter"), "nullptr");
  EXPECT_EQ(settings.at("ColumnFamilyOptions.table_factory"),
            "BlockBasedTableOptions");
  EXPECT_EQ(settings.at("AdvancedColumnFamilyOptions.memtable_factory"),
            "SkipListFactory");
  EXPECT_EQ(settings.at("AdvancedColumnFamilyOptions.compaction_style"),
            "kCompactionStyleLevel");
}

TEST_F(KnobsDBTest, ReadsTheObjectsTheDatabaseUses) {
  BlockBasedTableOptions table;
  table.filter_policy.reset(NewRibbonFilterPolicy(9.5, 2));
  LRUCacheOptions block_cache(16 * kMB, -1, true, 0.5);
  table.block_cache = block_cache.MakeSharedCache();
  UseTable(table);
  options_.prefix_extractor.reset(NewCappedPrefixTransform(6));
  options_.row_cache = NewLRUCache(8 * kMB);
  options_.rate_limiter.reset(NewGenericRateLimiter(100 * kMB));
  Open();
  const Settings settings = Read();
  const std::string ribbon = kFilter + ".NewRibbonFilterPolicy.";
  EXPECT_EQ(settings.at(kFilter), "NewRibbonFilterPolicy");
  EXPECT_EQ(settings.at(ribbon + "bloom_equivalent_bits_per_key"), "9.5");
  EXPECT_EQ(settings.at(ribbon + "bloom_before_level"), "2");
  EXPECT_EQ(settings.count(kBloomBits), 0u);
  EXPECT_EQ(settings.at("ColumnFamilyOptions.prefix_extractor"),
            "NewCappedPrefixTransform");
  EXPECT_EQ(settings.at(
                "ColumnFamilyOptions.prefix_extractor.NewCappedPrefixTransform."
                "cap_len"),
            "6");
  EXPECT_EQ(settings.at(kBbt + "block_cache"), "LRUCacheOptions");
  EXPECT_EQ(settings.at(kBbt + "block_cache.LRUCacheOptions.capacity"),
            std::to_string(16 * kMB));
  EXPECT_EQ(
      settings.at(kBbt + "block_cache.LRUCacheOptions.strict_capacity_limit"),
      "true");
  EXPECT_EQ(settings.count(kBbt + "block_cache.HyperClockCacheOptions.capacity"),
            0u);
  EXPECT_EQ(settings.at("DBOptions.row_cache"), "LRUCacheOptions");
  EXPECT_EQ(settings.at("DBOptions.row_cache.LRUCacheOptions.capacity"),
            std::to_string(8 * kMB));
  EXPECT_EQ(settings.at("DBOptions.rate_limiter"), "NewGenericRateLimiter");
  EXPECT_EQ(settings.at(
                "DBOptions.rate_limiter.NewGenericRateLimiter.rate_bytes_per_sec"),
            std::to_string(100 * kMB));
}

TEST(KnobChangeTest, RendersAsThePythonRendererDoes) {
  ASSERT_GE(GoldenCases().size(), NumLiveKnobs());
  for (size_t i = 0; i < GoldenCases().size(); ++i) {
    const GoldenCase& golden = GoldenCases()[i];
    SCOPED_TRACE("case " + std::to_string(i) + ": " + golden.change[0].first);
    Settings current = CatalogDefaults();
    for (const std::pair<std::string, std::string>& entry : golden.current) {
      current[entry.first] = entry.second;
    }
    Change rendered;
    ASSERT_OK(RenderChange(current, ToSettings(golden.change), &rendered));

    std::map<std::string, std::string> calls;
    for (const std::pair<const std::string, ApplyCall>& entry :
         rendered.knobs) {
      calls[entry.first] = ApplyCallName(entry.second);
    }
    const std::map<std::string, std::string> expected_calls(
        golden.calls.begin(), golden.calls.end());
    EXPECT_EQ(calls, expected_calls);

    std::map<std::string, std::string> cf = rendered.cf_options;
    std::map<std::string, std::string> table = rendered.table_options;
    for (const GoldenObject& object : golden.objects) {
      std::map<std::string, std::string>& section =
          object.option == "filter_policy" ? table : cf;
      ASSERT_EQ(section.count(object.option), 1u) << object.option;
      EXPECT_EQ(section[object.option], ExpectedObjectId(object));
      section.erase(object.option);
    }
    ExpectSameOptions(OptionSection::kDB, golden.db, rendered.db_options);
    ExpectSameOptions(OptionSection::kCF, golden.cf, cf);
    ExpectSameOptions(OptionSection::kTable, golden.table, table);

    const bool tiered =
        std::any_of(golden.change.begin(), golden.change.end(),
                    [](const std::pair<std::string, std::string>& entry) {
                      return entry.first.find("TieredCacheOptions") !=
                             std::string::npos;
                    });
    ExpectField(golden.block_cache, tiered ? "total_capacity" : "capacity",
                tiered ? rendered.block_cache_total_capacity
                       : rendered.block_cache_capacity);
    ExpectField(golden.block_cache, "strict_capacity_limit",
                rendered.block_cache_strict_capacity_limit);
    ExpectField(golden.row_cache, "capacity", rendered.row_cache_capacity);
    ExpectField(golden.row_cache, "strict_capacity_limit",
                rendered.row_cache_strict_capacity_limit);
    ExpectField(golden.rate_limiter, "rate_bytes_per_sec",
                rendered.rate_bytes_per_sec);
  }
}

TEST(KnobChangeTest, LeavesUnchangedKnobsOutAndRefusesOthers) {
  const Settings current = Defaults();
  Change rendered;
  ASSERT_OK(RenderChange(current,
                         {{"DBOptions.max_background_jobs", "2"},
                          {kBloomBits, "10.0"},
                          {"ColumnFamilyOptions.write_buffer_size", "67108864"}},
                         &rendered));
  EXPECT_TRUE(rendered.empty());
  EXPECT_TRUE(rendered.SetOptionsMap().empty());

  ASSERT_OK(RenderChange(current, {{kBloomBits, "12"}}, &rendered));
  ASSERT_EQ(rendered.SetOptionsMap().size(), 1u);
  EXPECT_EQ(rendered.SetOptionsMap().at("block_based_table_factory"),
            "{filter_policy=bloomfilter:12:false}");

  EXPECT_TRUE(RenderChange(current,
                           {{"AdvancedColumnFamilyOptions.compaction_style",
                             "kCompactionStyleUniversal"}},
                           &rendered)
                  .IsInvalidArgument());
  EXPECT_TRUE(
      RenderChange(current, {{"DBOptions.no_such_knob", "1"}}, &rendered)
          .IsInvalidArgument());
  EXPECT_TRUE(RenderChange(current, {{kFilter, "NewRibbonFilterPolicy"}},
                           &rendered)
                  .IsInvalidArgument());
}

// The live check (src/llsm/harness/live_check.py) as a test: each live knob is
// changed on an open database to the value the live check used, and RocksDB
// must hold it.
TEST_F(KnobsDBTest, EveryLiveKnobHoldsAfterApply) {
  const Machine machine = Machine::Detect();
  const ValidationPolicy policy{false};
  size_t held = 0;
  std::vector<std::string> unsupported;
  for (size_t i = 0; i < NumLiveKnobs(); ++i) {
    const GoldenCase& golden = GoldenCases()[i];
    const Settings wanted = ToSettings(golden.current);
    SCOPED_TRACE(golden.change[0].first);

    options_ = Options();
    options_.create_if_missing = true;
    BlockBasedTableOptions table;
    const std::string block_cache =
        wanted.count(kBbt + "block_cache") ? wanted.at(kBbt + "block_cache")
                                           : "";
    if (block_cache == "LRUCacheOptions") {
      table.block_cache = NewLRUCache(16 * kMB);
    } else if (block_cache == "TieredCacheOptions") {
      LRUCacheOptions primary(16 * kMB, -1, false, 0.5);
      TieredCacheOptions tiered;
      tiered.cache_opts = &primary;
      tiered.cache_type = PrimaryCacheType::kCacheTypeLRU;
      tiered.total_capacity = 32 * kMB;
      tiered.compressed_secondary_ratio = 0.25;
      tiered.comp_cache_opts.compression_type = kNoCompression;
      table.block_cache = NewTieredCache(tiered);
    }
    UseTable(table);
    if (wanted.count("DBOptions.row_cache")) {
      options_.row_cache = NewLRUCache(8 * kMB);
    }
    if (wanted.count("DBOptions.rate_limiter")) {
      options_.rate_limiter.reset(NewGenericRateLimiter(100 * kMB));
    }
    const std::string dynamic =
        "AdvancedColumnFamilyOptions.level_compaction_dynamic_level_bytes";
    if (wanted.count(dynamic)) {
      bool flag = true;
      ASSERT_TRUE(ParseBool(wanted.at(dynamic), &flag));
      options_.level_compaction_dynamic_level_bytes = flag;
    }
    Open();
    ASSERT_OK(db_->Put(WriteOptions(), "key", "value"));
    ASSERT_OK(db_->Flush(FlushOptions()));

    bool supported = true;
    for (const Settings& step : {wanted, ToSettings(golden.change)}) {
      Settings change;
      for (const std::pair<const std::string, std::string>& entry : step) {
        const KnobInfo* knob = FindKnob(entry.first);
        if (knob != nullptr && knob->live()) {
          change.insert(entry);
        }
      }
      const Settings current = Read();
      change = CompleteChange(current, change);
      const std::vector<Issue> issues =
          Validate(current, change, machine, policy);
      const bool hardware = std::any_of(
          issues.begin(), issues.end(), [](const Issue& issue) {
            return issue.severity == Severity::kError &&
                   issue.provenance == Provenance::kHardware;
          });
      if (hardware) {
        supported = false;
        break;
      }
      ASSERT_TRUE(Runnable(issues)) << Describe(issues);
      Change rendered;
      ASSERT_OK(RenderChange(current, change, &rendered));
      ApplyResult result;
      ASSERT_OK(ApplyChange(db_.get(), db_->DefaultColumnFamily(), change,
                            rendered, &result));
      JsonWriter json;
      result.WriteJson(&json);
      ASSERT_TRUE(result.AllHeld()) << json.str();
    }
    if (supported) {
      ++held;
    } else {
      unsupported.push_back(golden.change[0].first);
    }
  }
  for (const std::string& name : unsupported) {
    fprintf(stderr, "not run on this machine: %s\n", name.c_str());
  }
  EXPECT_LE(unsupported.size(), 12u);
  EXPECT_EQ(held + unsupported.size(), NumLiveKnobs());
}

TEST_F(KnobsDBTest, ApplyReportsEveryCallAndReadsBack) {
  BlockBasedTableOptions table;
  table.filter_policy.reset(NewBloomFilterPolicy(10));
  UseTable(table);
  options_.rate_limiter.reset(NewGenericRateLimiter(100 * kMB));
  Open();
  const Settings current = Read();
  const Settings change = CompleteChange(current, {
      {kBloomBits, "14"},
      {kBbt + "block_size", "8192"},
      {"ColumnFamilyOptions.compression_opts.level", "3"},
      {"DBOptions.max_background_jobs", "4"},
      {kBbt + "block_cache.HyperClockCacheOptions.capacity",
       std::to_string(64 * kMB)},
      {"DBOptions.rate_limiter.NewGenericRateLimiter.rate_bytes_per_sec",
       std::to_string(50 * kMB)},
  });
  Change rendered;
  ASSERT_OK(RenderChange(current, change, &rendered));
  ApplyResult result;
  ASSERT_OK(ApplyChange(db_.get(), db_->DefaultColumnFamily(), change, rendered,
                        &result));
  std::vector<std::string> calls;
  for (const ApplyResult::Call& call : result.calls) {
    EXPECT_OK(call.status);
    calls.push_back(call.name);
  }
  EXPECT_EQ(calls, std::vector<std::string>(
                       {"SetDBOptions", "SetOptions", "block_cache.SetCapacity",
                        "rate_limiter.SetBytesPerSecond"}));
  ASSERT_EQ(result.knobs.size(), change.size());
  for (const ReadBack& knob : result.knobs) {
    SCOPED_TRACE(knob.knob);
    EXPECT_EQ(knob.verdict, ReadBack::Verdict::kHeld) << knob.held;
  }
  EXPECT_TRUE(result.AllHeld());
  const Settings after = Read();
  EXPECT_EQ(after.at("ColumnFamilyOptions.compression_opts.window_bits"),
            current.at("ColumnFamilyOptions.compression_opts.window_bits"));

  Change refused;
  ASSERT_OK(RenderChange(after, {{"DBOptions.max_open_files", "abc"}},
                         &refused));
  EXPECT_NOK(ApplyChange(db_.get(), db_->DefaultColumnFamily(),
                         {{"DBOptions.max_open_files", "abc"}}, refused,
                         &result));
  ASSERT_EQ(result.calls.size(), 1u);
  EXPECT_FALSE(result.calls[0].status.ok());
}

TEST_F(KnobsDBTest, SideEffectsOfACallAreCaught) {
  Open();
  const Settings current = Read();
  ASSERT_EQ(current.at("DBOptions.bytes_per_sync"), "0");
  const Settings raw = {{"DBOptions.max_background_jobs", "3"}};
  Change rendered;
  ASSERT_OK(RenderChange(current, raw, &rendered));
  ApplyResult result;
  ASSERT_OK(ApplyChange(db_.get(), db_->DefaultColumnFamily(), raw, rendered,
                        &result));
  ASSERT_EQ(result.side_effects.size(), 1u);
  EXPECT_EQ(result.side_effects[0].knob, "DBOptions.bytes_per_sync");
  EXPECT_EQ(result.side_effects[0].requested, "0");
  EXPECT_EQ(result.side_effects[0].held, "1048576");
  EXPECT_FALSE(result.AllHeld());

  Open();
  const Settings completed = CompleteChange(current, raw);
  EXPECT_EQ(completed.size(), 2u);
  ASSERT_OK(RenderChange(current, completed, &rendered));
  ASSERT_OK(ApplyChange(db_.get(), db_->DefaultColumnFamily(), completed,
                        rendered, &result));
  EXPECT_TRUE(result.AllHeld());
  EXPECT_EQ(CompleteChange(current, {{kBbt + "block_size", "8192"}}).size(),
            1u);
  EXPECT_EQ(CompleteChange(current, {{"DBOptions.max_background_jobs", "2"}})
                .size(),
            1u);
}

class KnobValidateTest : public testing::Test {
 protected:
  KnobValidateTest() : current_(Defaults()) {
    machine_.cores = 4;
    machine_.memory_bytes = 1024 * kMB;
    machine_.open_files_limit = 1024;
    machine_.huge_pages = 0;
  }

  std::vector<Issue> Check(const Settings& change) {
    return Validate(current_, change, machine_, ValidationPolicy{false});
  }

  Settings current_;
  Machine machine_{};
};

TEST_F(KnobValidateTest, DefaultsAndEveryApplicableDefaultAreRunnable) {
  EXPECT_TRUE(Check({}).empty());
  for (size_t i = 0; i < NumLiveKnobs(); ++i) {
    const KnobInfo& knob = KnobTable()[i];
    if (!knob.has_default) {
      continue;
    }
    const std::vector<Issue> issues = Check({{knob.name, knob.default_value}});
    const std::set<std::string> codes = Codes(issues);
    if (codes.count("requires") > 0 || codes.count("not-supported") > 0 ||
        codes.count("special-resolved-only-at-open") > 0 ||
        codes.count("bytes-per-sync-zero-live") > 0 ||
        codes.count("filter-never-removed") > 0) {
      continue;
    }
    EXPECT_TRUE(Runnable(issues)) << knob.name << " " << Describe(issues);
  }
}

TEST_F(KnobValidateTest, CatalogChecks) {
  const std::map<std::string, Settings> cases = {
      {"unknown-knob", {{"DBOptions.no_such_knob", "1"}}},
      {"not-live",
       {{"AdvancedColumnFamilyOptions.compaction_style",
         "kCompactionStyleUniversal"}}},
      {"bad-value", {{"DBOptions.max_open_files", "many"}}},
      {"not-a-choice", {{"ColumnFamilyOptions.compression", "kBrotli"}}},
      {"type-limit", {{"DBOptions.max_open_files", "4294967296"}}},
      {"above-max", {{"DBOptions.max_open_files", "600000"}}},
      {"below-min", {{"DBOptions.max_background_jobs", "0"}}},
      {"requires",
       {{kFilter + ".NewRibbonFilterPolicy.bloom_equivalent_bits_per_key",
         "9"}}},
      {"missing-parameter", {{kFilter, "NewRibbonFilterPolicy"}}},
  };
  for (const std::pair<const std::string, Settings>& c : cases) {
    const std::vector<Issue> issues = Check(c.second);
    EXPECT_EQ(Codes(issues).count(c.first), 1u)
        << c.first << " " << Describe(issues);
  }
  for (const Issue& issue : Check({{"DBOptions.max_background_jobs", "0"}})) {
    if (issue.code == "below-min") {
      EXPECT_EQ(issue.severity, Severity::kError);
    }
  }
  const std::vector<Issue> chosen =
      Check({{"ColumnFamilyOptions.write_buffer_size", "1048576"}});
  ASSERT_EQ(Codes(chosen).count("below-min"), 1u) << Describe(chosen);
  EXPECT_TRUE(Runnable(chosen)) << "a range we chose only warns";
  EXPECT_TRUE(
      Runnable(Check({{"ColumnFamilyOptions.level0_file_num_compaction_trigger",
                       "-1"}})))
      << "a special value is outside the range";
}

TEST_F(KnobValidateTest, EveryRuleFiresOnItsTrigger) {
  const std::string acf = "AdvancedColumnFamilyOptions.";
  const std::string cf = "ColumnFamilyOptions.";
  const std::string db = "DBOptions.";
  struct Trigger {
    Settings current;
    Settings change;
  };
  const std::map<std::string, Trigger> triggers = {
      {"arena-block-exceeds-write-buffer",
       {{},
        {{acf + "arena_block_size", std::to_string(128 << 20)},
         {cf + "write_buffer_size", std::to_string(64 << 20)}}}},
      {"unordered-write-excludes-successive-merges",
       {{{db + "unordered_write", "true"}},
        {{acf + "max_successive_merges", "2"}}}},
      {"direct-writes-need-write-buffer",
       {{{db + "use_direct_io_for_flush_and_compaction", "true"}},
        {{db + "writable_file_max_buffer_size", "0"}}}},
      {"zstd-trainer-needs-dictionary",
       {{}, {{cf + "compression_opts.zstd_max_train_bytes", "65536"}}}},
      {"fifo-needs-all-files-open",
       {{{acf + "compaction_style", "kCompactionStyleFIFO"}},
        {{db + "max_open_files", "1000"}}}},
      {"universal-read-amp-below-trigger",
       {{{acf + "compaction_style", "kCompactionStyleUniversal"}},
        {{acf + "compaction_options_universal.max_read_amp", "2"}}}},
      {"hash-index-needs-prefix-extractor",
       {{}, {{kBbt + "index_type", "kHashSearch"}}}},
      {"cached-index-needs-block-cache",
       {{{kBbt + "no_block_cache", "true"}},
        {{kBbt + "cache_index_and_filter_blocks", "true"}}}},
      {"pinned-l0-index-needs-block-cache",
       {{{kBbt + "no_block_cache", "true"}},
        {{kBbt + "pin_l0_filter_and_index_blocks_in_cache", "true"}}}},
      {"block-align-needs-power-of-two-block-size",
       {{},
        {{kBbt + "block_align", "true"},
         {cf + "compression", "kNoCompression"},
         {kBbt + "block_size", "5000"}}}},
      {"block-align-needs-uncompressed-blocks",
       {{},
        {{kBbt + "block_align", "true"},
         {cf + "compression", "kSnappyCompression"}}}},
      {"block-align-needs-uncompressed-bottommost-blocks",
       {{},
        {{kBbt + "block_align", "true"},
         {cf + "compression", "kNoCompression"},
         {cf + "bottommost_compression", "kZSTD"}}}},
      {"compression-cannot-be-disable-option",
       {{}, {{cf + "compression", "kDisableCompressionOption"}}}},
      {"super-block-alignment-power-of-two",
       {{}, {{kBbt + "super_block_alignment_size", "300000"}}}},
      {"super-block-alignment-above-block-size",
       {{},
        {{kBbt + "super_block_alignment_size", "4096"},
         {kBbt + "block_size", "8192"}}}},
      {"hash-data-index-needs-util-ratio",
       {{},
        {{kBbt + "data_block_index_type", "kDataBlockBinaryAndHash"},
         {kBbt + "data_block_hash_table_util_ratio", "0"}}}},
      {"l0-slowdown-below-compaction-trigger",
       {{}, {{acf + "level0_slowdown_writes_trigger", "2"}}}},
      {"l0-stop-below-slowdown",
       {{}, {{acf + "level0_stop_writes_trigger", "10"}}}},
      {"memtables-to-merge-exceed-write-buffers",
       {{{acf + "min_write_buffer_number_to_merge", "3"}},
        {{acf + "max_write_buffer_number", "3"}}}},
      {"hash-memtable-needs-prefix-extractor",
       {{{acf + "memtable_factory", "NewHashSkipListRepFactory"},
         {cf + "prefix_extractor", "NewFixedPrefixTransform"},
         {cf + "prefix_extractor.NewFixedPrefixTransform.prefix_len", "4"}},
        {{cf + "prefix_extractor", "nullptr"}}}},
      {"soft-pending-limit-above-hard",
       {{}, {{acf + "soft_pending_compaction_bytes_limit", "300000000000"}}}},
      {"partition-filters-need-two-level-index",
       {{}, {{kBbt + "partition_filters", "true"}}}},
      {"hash-index-forces-restart-interval",
       {{{cf + "prefix_extractor", "NewFixedPrefixTransform"},
         {cf + "prefix_extractor.NewFixedPrefixTransform.prefix_len", "4"}},
        {{kBbt + "index_type", "kHashSearch"},
         {kBbt + "index_block_restart_interval", "4"}}}},
      {"rate-limiter-forces-bytes-per-sync",
       {{{db + "rate_limiter", "NewGenericRateLimiter"},
         {db + "rate_limiter.NewGenericRateLimiter.rate_bytes_per_sec",
          "104857600"}},
        {{db + "bytes_per_sync", "0"}}}},
      {"initial-readahead-above-max",
       {{},
        {{kBbt + "initial_auto_readahead_size", "131072"},
         {kBbt + "max_auto_readahead_size", "65536"}}}},
      {"background-jobs-exceed-cores",
       {{}, {{db + "max_background_jobs", "8"}}}},
      {"subcompactions-exceed-cores", {{}, {{db + "max_subcompactions", "8"}}}},
      {"memory-exceeds-budget",
       {{}, {{cf + "write_buffer_size", std::to_string(512 * kMB)}}}},
      {"open-files-exceed-limit", {{}, {{db + "max_open_files", "5000"}}}},
      {"memtable-huge-pages-not-reserved",
       {{}, {{acf + "memtable_huge_page_size", "2097152"}}}},
      {"universal-options-need-universal-style",
       {{}, {{acf + "compaction_options_universal.size_ratio", "5"}}}},
      {"fifo-options-need-fifo-style",
       {{}, {{acf + "compaction_options_fifo.allow_compaction", "true"}}}},
      {"fifo-overrides-l0-write-triggers",
       {{{acf + "compaction_style", "kCompactionStyleFIFO"},
         {db + "max_open_files", "-1"}},
        {{acf + "level0_slowdown_writes_trigger", "30"}}}},
      {"fifo-ignores-periodic-compaction",
       {{{acf + "compaction_style", "kCompactionStyleFIFO"},
         {db + "max_open_files", "-1"}},
        {{acf + "periodic_compaction_seconds", "200000"}}}},
      {"compression-opts-dictionary-buffer-needs-dictionary",
       {{},
        {{cf + "compression_opts.max_dict_buffer_bytes",
          std::to_string(8 * kMB)}}}},
      {"bottommost-compression-opts-dictionary-buffer-needs-dictionary",
       {{},
        {{cf + "bottommost_compression_opts.max_dict_buffer_bytes",
          std::to_string(8 * kMB)}}}},
      {"compression-opts-zlib-options-need-zlib",
       {{}, {{cf + "compression_opts.window_bits", "-12"}}}},
      {"bottommost-compression-opts-zlib-options-need-zlib",
       {{}, {{cf + "bottommost_compression_opts.strategy", "1"}}}},
      {"memtable-whole-key-filter-needs-bloom",
       {{}, {{acf + "memtable_whole_key_filtering", "true"}}}},
      {"high-priority-index-needs-cached-index",
       {{},
        {{kBbt + "cache_index_and_filter_blocks_with_high_priority",
          "false"}}}},
      {"avg-scan-flush-needs-larger-scan-flush",
       {{}, {{acf + "memtable_avg_op_scan_flush_trigger", "10"}}}},
      {"inplace-locks-need-inplace-update",
       {{}, {{acf + "inplace_update_num_locks", "1000"}}}},
      {"hash-util-ratio-needs-hash-index",
       {{}, {{kBbt + "data_block_hash_table_util_ratio", "0.5"}}}},
      {"metadata-block-size-needs-partitions",
       {{}, {{kBbt + "metadata_block_size", "8192"}}}},
      {"strict-bytes-per-sync-needs-sync",
       {{}, {{db + "strict_bytes_per_sync", "true"}}}},
      {"level-multiplier-additional-needs-static-levels",
       {{},
        {{acf + "max_bytes_for_level_multiplier_additional",
          "2:2:2:2:2:2:2"}}}},
      {"special-resolved-only-at-open",
       {{}, {{db + "delayed_write_rate", "0"}}}},
      {"bytes-per-sync-zero-live", {{}, {{db + "bytes_per_sync", "0"}}}},
      {"filter-never-removed", {{}, {{kFilter, "nullptr"}}}},
  };
  std::set<std::string> covered;
  for (const std::pair<const std::string, Trigger>& t : triggers) {
    covered.insert(t.first);
  }
  const std::vector<std::string> codes = RuleCodes();
  EXPECT_EQ(covered, std::set<std::string>(codes.begin(), codes.end()));
  EXPECT_EQ(codes.size(), covered.size()) << "rule codes are unique";
  for (const std::pair<const std::string, Trigger>& t : triggers) {
    const Settings saved = current_;
    for (const std::pair<const std::string, std::string>& entry :
         t.second.current) {
      current_[entry.first] = entry.second;
    }
    const std::vector<Issue> issues = Check(t.second.change);
    EXPECT_EQ(Codes(issues).count(t.first), 1u)
        << t.first << " " << Describe(issues);
    current_ = saved;
  }
}

TEST(KnobRulesTest, PortsEveryPythonRuleOnALiveKnob) {
  const std::set<std::string> python = {
#include "plugin/auto_tune/auto_tune_rule_codes.inc"
  };
  const std::vector<std::string> codes = RuleCodes();
  const std::set<std::string> ported(codes.begin(), codes.end());
  std::set<std::string> live_only;
  for (const std::string& code : ported) {
    if (python.count(code) == 0) {
      live_only.insert(code);
    }
  }
  for (const std::string& code : python) {
    EXPECT_EQ(ported.count(code), 1u) << code;
  }
  EXPECT_EQ(live_only, std::set<std::string>({"bytes-per-sync-zero-live",
                                              "filter-never-removed",
                                              "special-resolved-only-at-open"}));
}

TEST_F(KnobValidateTest, RulesTheChangeDoesNotTouchAreLeftToTheApplication) {
  current_["AdvancedColumnFamilyOptions.level0_slowdown_writes_trigger"] = "2";
  EXPECT_TRUE(Check({{"DBOptions.max_background_jobs", "3"}}).empty());
  EXPECT_EQ(Codes(Check({{"ColumnFamilyOptions.level0_file_num_compaction_trigger",
                          "3"}}))
                .count("l0-slowdown-below-compaction-trigger"),
            1u);
}

TEST_F(KnobValidateTest, MemoryBudgetCountsMemtablesAndCaches) {
  const std::string size = "ColumnFamilyOptions.write_buffer_size";
  const std::string number =
      "AdvancedColumnFamilyOptions.max_write_buffer_number";
  const std::string arena = "AdvancedColumnFamilyOptions.arena_block_size";
  const uint64_t current_size = std::stoull(current_.at(size));
  const uint64_t current_arena = std::stoull(current_.at(arena));
  const uint64_t block = current_arena > 0 ? current_arena : current_size / 8;
  const uint64_t memtables =
      static_cast<uint64_t>(std::max(
          static_cast<double>(current_size) + 0.6 * static_cast<double>(block),
          static_cast<double>(block))) *
      std::stoull(current_.at(number));
  const uint64_t base = MemoryBudget(current_);
  ASSERT_GT(base, memtables);
  Settings one = current_;
  one[size] = std::to_string(256 * kMB);
  one[number] = "1";
  one[arena] = "0";
  EXPECT_NEAR(static_cast<double>(MemoryBudget(one)),
              static_cast<double>(base - memtables) + 256.0 * kMB +
                  0.6 * 32 * kMB,
              2.0);
  Settings large_blocks = one;
  large_blocks[arena] = std::to_string(1024 * kMB);
  EXPECT_NEAR(static_cast<double>(MemoryBudget(large_blocks)),
              static_cast<double>(base - memtables) + 1024.0 * kMB, 2.0);
  EXPECT_EQ(MemoryBudget(Settings{}), 0u);
  Settings mempurge = one;
  mempurge["AdvancedColumnFamilyOptions.experimental_mempurge_threshold"] =
      "4";
  EXPECT_NEAR(static_cast<double>(MemoryBudget(mempurge)),
              static_cast<double>(MemoryBudget(one)) + 256.0 * kMB +
                  0.6 * 32 * kMB,
              2.0);

  const std::string opts = "ColumnFamilyOptions.compression_opts.";
  Settings dictionary = one;
  dictionary["ColumnFamilyOptions.compression"] = "kLZ4Compression";
  dictionary["ColumnFamilyOptions.bottommost_compression"] =
      "kDisableCompressionOption";
  dictionary[opts + "max_dict_bytes"] = "16384";
  dictionary["DBOptions.max_background_jobs"] = "8";
  dictionary["AdvancedColumnFamilyOptions.target_file_size_base"] =
      std::to_string(64 * kMB);
  const uint64_t without = MemoryBudget(one);
  EXPECT_EQ(MemoryBudget(dictionary),
            without + 2 * 256 * kMB + 6 * 2 * 64 * kMB);
  dictionary[opts + "max_dict_buffer_bytes"] = std::to_string(4 * kMB);
  EXPECT_EQ(MemoryBudget(dictionary), without + 8 * 4 * kMB);
  dictionary["ColumnFamilyOptions.compression"] = "kNoCompression";
  EXPECT_EQ(MemoryBudget(dictionary), without);
  dictionary["ColumnFamilyOptions.bottommost_compression"] = "kZSTD";
  EXPECT_EQ(MemoryBudget(dictionary), without + 6 * 4 * kMB);
}

TEST_F(KnobValidateTest, PolicyAndMachineChangeSeverity) {
  const Settings doc = {{kBbt + "super_block_alignment_size", "4096"},
                        {kBbt + "block_size", "8192"}};
  EXPECT_FALSE(Runnable(Validate(current_, doc, machine_, {false})));
  EXPECT_TRUE(Runnable(Validate(current_, doc, machine_, {true})));

  const Settings bloom = {{kBloomBits, "0.5"}};
  EXPECT_EQ(Codes(Check(bloom)).count("filter-never-removed"), 1u);
  EXPECT_TRUE(Runnable(Check({{kBloomBits, "1"}})));
  EXPECT_EQ(Codes(Validate(current_, bloom, machine_, {true}))
                .count("filter-never-removed"),
            1u);
  EXPECT_FALSE(Runnable(Validate(current_, bloom, machine_, {true})));

  const Settings big = {
      {"ColumnFamilyOptions.write_buffer_size", std::to_string(512 * kMB)}};
  EXPECT_FALSE(Runnable(Check(big)));
  machine_.memory_bytes = 0;
  EXPECT_TRUE(Runnable(Check(big))) << "unknown memory skips the rule";
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
