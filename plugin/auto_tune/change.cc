#include "plugin/auto_tune/change.h"

#include <functional>
#include <memory>

#include "plugin/auto_tune/json.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/rate_limiter.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/table.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

const char kFilterPolicy[] =
    "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.filter_policy";
const char kPrefixExtractor[] = "ColumnFamilyOptions.prefix_extractor";

// The fields of one option struct that a change sets, nested as the struct is.
struct Fields {
  std::map<std::string, std::string> values;
  std::map<std::string, Fields> structs;

  void Set(const std::string& path, const std::string& value) {
    const size_t dot = path.find('.');
    if (dot == std::string::npos) {
      values[path] = value;
    } else {
      structs[path.substr(0, dot)].Set(path.substr(dot + 1), value);
    }
  }

  std::string Text() const {
    std::string text = "{";
    bool first = true;
    for (const std::pair<const std::string, std::string>& entry : values) {
      text += (first ? "" : ";") + entry.first + "=" + entry.second;
      first = false;
    }
    for (const std::pair<const std::string, Fields>& entry : structs) {
      text += (first ? "" : ";") + entry.first + "=" + entry.second.Text();
      first = false;
    }
    return text + "}";
  }
};

std::string Top(const std::string& path) {
  return path.substr(0, path.find('.'));
}

std::string Field(const std::string& path) {
  return path.substr(path.rfind('.') + 1);
}

// A parameter of an object, or its default when `settings` lacks it.
Status Number(const Settings& settings, const std::string& name,
              double* value) {
  const Settings::const_iterator found = settings.find(name);
  const KnobInfo* knob = FindKnob(name);
  const std::string* text =
      found != settings.end()                      ? &found->second
      : knob != nullptr && knob->has_default ? &knob->default_value
                                             : nullptr;
  if (text == nullptr || !ParseDouble(*text, value)) {
    return Status::InvalidArgument("no usable value for " + name);
  }
  return Status::OK();
}

Status SetCacheField(const KnobInfo& knob, const std::string& value,
                     std::optional<uint64_t>* capacity,
                     std::optional<uint64_t>* total_capacity,
                     std::optional<bool>* strict) {
  const std::string field = Field(knob.path);
  if (field == "strict_capacity_limit") {
    bool flag = false;
    if (!ParseBool(value, &flag)) {
      return Status::InvalidArgument(knob.name + ": expected true or false");
    }
    *strict = flag;
    return Status::OK();
  }
  Integer bytes{};
  if (!ParseInteger(value, &bytes) || bytes.negative) {
    return Status::InvalidArgument(knob.name + ": expected a byte count");
  }
  if (field == "total_capacity" && total_capacity != nullptr) {
    *total_capacity = bytes.magnitude;
  } else if (field == "capacity") {
    *capacity = bytes.magnitude;
  } else {
    return Status::InvalidArgument(knob.name + ": not a cache setting");
  }
  return Status::OK();
}

std::string MapText(const std::map<std::string, std::string>& options) {
  std::string text;
  for (const std::pair<const std::string, std::string>& entry : options) {
    text += entry.first + "=" + entry.second + ";";
  }
  return text;
}

void WriteMap(const std::map<std::string, std::string>& options,
              JsonWriter* json) {
  json->BeginObject();
  for (const std::pair<const std::string, std::string>& entry : options) {
    json->Key(entry.first).String(entry.second);
  }
  json->EndObject();
}

}  // namespace

std::unordered_map<std::string, std::string> Change::SetOptionsMap() const {
  std::unordered_map<std::string, std::string> options(cf_options.begin(),
                                                       cf_options.end());
  if (!table_options.empty()) {
    Fields table;
    table.values = table_options;
    options["block_based_table_factory"] = table.Text();
  }
  return options;
}

void Change::WriteJson(JsonWriter* json) const {
  json->BeginObject();
  json->Key("knobs").BeginObject();
  for (const std::pair<const std::string, ApplyCall>& entry : knobs) {
    json->Key(entry.first).String(ApplyCallName(entry.second));
  }
  json->EndObject();
  json->Key("db");
  WriteMap(db_options, json);
  json->Key("cf");
  WriteMap(cf_options, json);
  json->Key("table");
  WriteMap(table_options, json);
  json->Key("block_cache").BeginObject();
  if (block_cache_capacity.has_value()) {
    json->Key("capacity").Uint(*block_cache_capacity);
  }
  if (block_cache_total_capacity.has_value()) {
    json->Key("total_capacity").Uint(*block_cache_total_capacity);
  }
  if (block_cache_strict_capacity_limit.has_value()) {
    json->Key("strict_capacity_limit").Bool(*block_cache_strict_capacity_limit);
  }
  json->EndObject();
  json->Key("row_cache").BeginObject();
  if (row_cache_capacity.has_value()) {
    json->Key("capacity").Uint(*row_cache_capacity);
  }
  if (row_cache_strict_capacity_limit.has_value()) {
    json->Key("strict_capacity_limit").Bool(*row_cache_strict_capacity_limit);
  }
  json->EndObject();
  json->Key("rate_limiter").BeginObject();
  if (rate_bytes_per_sec.has_value()) {
    json->Key("rate_bytes_per_sec").Int(*rate_bytes_per_sec);
  }
  json->EndObject();
  json->EndObject();
}

Status ObjectId(const std::string& option, const Settings& settings,
                std::string* id) {
  const std::string name =
      option == "filter_policy" ? kFilterPolicy : kPrefixExtractor;
  const Settings::const_iterator found = settings.find(name);
  if (found == settings.end()) {
    return Status::InvalidArgument("no value for " + name);
  }
  const std::string& choice = found->second;
  const std::string prefix = name + "." + choice + ".";
  if (choice == "nullptr") {
    *id = "nullptr";
    return Status::OK();
  }
  double first = 0;
  double second = 0;
  Status s;
  if (choice == "NewBloomFilterPolicy") {
    s = Number(settings, prefix + "bits_per_key", &first);
    if (s.ok()) {
      std::unique_ptr<const FilterPolicy> policy(NewBloomFilterPolicy(first));
      *id = policy->GetId();
    }
  } else if (choice == "NewRibbonFilterPolicy") {
    s = Number(settings, prefix + "bloom_equivalent_bits_per_key", &first);
    if (s.ok()) {
      s = Number(settings, prefix + "bloom_before_level", &second);
    }
    if (s.ok()) {
      std::unique_ptr<const FilterPolicy> policy(
          NewRibbonFilterPolicy(first, static_cast<int>(second)));
      *id = policy->GetId();
    }
  } else if (choice == "NewFixedPrefixTransform") {
    s = Number(settings, prefix + "prefix_len", &first);
    if (s.ok()) {
      std::unique_ptr<const SliceTransform> transform(
          NewFixedPrefixTransform(static_cast<size_t>(first)));
      *id = transform->GetId();
    }
  } else if (choice == "NewNoopTransform") {
    std::unique_ptr<const SliceTransform> transform(NewNoopTransform());
    *id = transform->GetId();
  } else if (choice == "NewCappedPrefixTransform") {
    s = Number(settings, prefix + "cap_len", &first);
    if (s.ok()) {
      std::unique_ptr<const SliceTransform> transform(
          NewCappedPrefixTransform(static_cast<size_t>(first)));
      *id = transform->GetId();
    }
  } else {
    s = Status::InvalidArgument(name + " = " + choice +
                                " cannot be built by the tuner");
  }
  return s;
}

Status RenderChange(const Settings& current, const Settings& change,
                    Change* rendered) {
  *rendered = Change();
  std::map<std::string, Fields> cf_structs;
  std::map<std::string, Fields> table_structs;
  bool filter = false;
  bool prefix = false;
  for (const std::pair<const std::string, std::string>& entry : change) {
    const KnobInfo* knob = FindKnob(entry.first);
    if (knob == nullptr || !knob->live()) {
      return Status::InvalidArgument(entry.first + " is not a live knob");
    }
    const Settings::const_iterator before = current.find(entry.first);
    if (before != current.end() &&
        SameValue(*knob, before->second, entry.second)) {
      continue;
    }
    rendered->knobs[knob->name] = knob->call;
    Status s;
    switch (knob->call) {
      case ApplyCall::kBlockCache:
        s = SetCacheField(*knob, entry.second, &rendered->block_cache_capacity,
                          &rendered->block_cache_total_capacity,
                          &rendered->block_cache_strict_capacity_limit);
        break;
      case ApplyCall::kRowCache:
        s = SetCacheField(*knob, entry.second, &rendered->row_cache_capacity,
                          nullptr, &rendered->row_cache_strict_capacity_limit);
        break;
      case ApplyCall::kRateLimiter: {
        Integer rate{};
        if (!ParseInteger(entry.second, &rate) || rate.negative) {
          s = Status::InvalidArgument(knob->name + ": expected bytes/s");
        } else {
          rendered->rate_bytes_per_sec = static_cast<int64_t>(rate.magnitude);
        }
        break;
      }
      case ApplyCall::kSetDBOptions:
      case ApplyCall::kSetOptions: {
        const std::string top = Top(knob->path);
        if (top == "filter_policy") {
          filter = true;
        } else if (top == "prefix_extractor") {
          prefix = true;
        } else if (knob->section == OptionSection::kDB) {
          rendered->db_options[knob->path] = entry.second;
        } else {
          std::map<std::string, std::string>& flat =
              knob->section == OptionSection::kTable ? rendered->table_options
                                                     : rendered->cf_options;
          std::map<std::string, Fields>& structs =
              knob->section == OptionSection::kTable ? table_structs
                                                     : cf_structs;
          if (top == knob->path) {
            flat[top] = entry.second;
          } else {
            structs[top].Set(knob->path.substr(top.size() + 1), entry.second);
          }
        }
        break;
      }
      case ApplyCall::kNone:
        break;
    }
    if (!s.ok()) {
      return s;
    }
  }
  const Settings merged = Merge(current, change);
  std::string id;
  if (filter) {
    Status s = ObjectId("filter_policy", merged, &id);
    if (!s.ok()) {
      return s;
    }
    rendered->table_options["filter_policy"] = id;
  }
  if (prefix) {
    Status s = ObjectId("prefix_extractor", merged, &id);
    if (!s.ok()) {
      return s;
    }
    rendered->cf_options["prefix_extractor"] = id;
  }
  for (const std::pair<const std::string, Fields>& entry : cf_structs) {
    rendered->cf_options[entry.first] = entry.second.Text();
  }
  for (const std::pair<const std::string, Fields>& entry : table_structs) {
    rendered->table_options[entry.first] = entry.second.Text();
  }
  return Status::OK();
}

bool ApplyResult::AllHeld() const {
  for (const ReadBack& knob : knobs) {
    if (knob.verdict == ReadBack::Verdict::kRewritten ||
        knob.verdict == ReadBack::Verdict::kMissing) {
      return false;
    }
  }
  return side_effects.empty();
}

void ApplyResult::WriteJson(JsonWriter* json) const {
  json->BeginObject();
  json->Key("calls").BeginArray();
  for (const Call& call : calls) {
    json->BeginObject();
    json->Key("call").String(call.name);
    json->Key("arguments").String(call.arguments);
    json->Key("status").String(call.status.ToString());
    json->Key("nanos").Uint(call.nanos);
    json->EndObject();
  }
  json->EndArray();
  json->Key("knobs").BeginArray();
  for (const ReadBack& knob : knobs) {
    json->BeginObject();
    json->Key("knob").String(knob.knob);
    json->Key("requested").String(knob.requested);
    json->Key("held").String(knob.held);
    json->Key("verdict").String(VerdictName(knob.verdict));
    json->EndObject();
  }
  json->EndArray();
  json->Key("side_effects").BeginArray();
  for (const ReadBack& knob : side_effects) {
    json->BeginObject();
    json->Key("knob").String(knob.knob);
    json->Key("before").String(knob.requested);
    json->Key("held").String(knob.held);
    json->EndObject();
  }
  json->EndArray();
  json->Key("all_held").Bool(AllHeld());
  json->Key("nanos").Uint(nanos);
  json->EndObject();
}

const char* VerdictName(ReadBack::Verdict verdict) {
  switch (verdict) {
    case ReadBack::Verdict::kHeld:
      return "held";
    case ReadBack::Verdict::kResolved:
      return "resolved";
    case ReadBack::Verdict::kRewritten:
      return "rewritten";
    case ReadBack::Verdict::kMissing:
      return "missing";
  }
  return "unknown";
}

Settings CompleteChange(const Settings& current, const Settings& change) {
  constexpr char kBytesPerSync[] = "DBOptions.bytes_per_sync";
  Settings completed = change;
  const Settings::const_iterator now = current.find(kBytesPerSync);
  if (change.count(kBytesPerSync) > 0 || now == current.end() ||
      now->second != "0") {
    return completed;
  }
  for (const std::pair<const std::string, std::string>& entry : change) {
    const KnobInfo* knob = FindKnob(entry.first);
    const Settings::const_iterator was = current.find(entry.first);
    if (knob != nullptr && knob->call == ApplyCall::kSetDBOptions &&
        (was == current.end() ||
         !SameValue(*knob, was->second, entry.second))) {
      completed[kBytesPerSync] = "1048576";
      break;
    }
  }
  return completed;
}

Status ApplyChange(DB* db, ColumnFamilyHandle* column_family,
                   const Settings& change, const Change& rendered,
                   ApplyResult* result) {
  SystemClock* clock = SystemClock::Default().get();
  const uint64_t start = clock->NowNanos();
  *result = ApplyResult();
  Settings before;
  Status s = ReadSettings(db, column_family, &before);
  if (!s.ok()) {
    return s;
  }
  const std::function<Status(const std::string&, const std::string&,
                             const std::function<Status()>&)>
      call = [&](const std::string& name, const std::string& arguments,
                 const std::function<Status()>& run) {
        const uint64_t begin = clock->NowNanos();
        Status status = run();
        result->calls.push_back(
            {name, arguments, status, clock->NowNanos() - begin});
        return status;
      };

  if (!rendered.db_options.empty()) {
    s = call("SetDBOptions", MapText(rendered.db_options), [&] {
      return db->SetDBOptions(std::unordered_map<std::string, std::string>(
          rendered.db_options.begin(), rendered.db_options.end()));
    });
  }
  const std::unordered_map<std::string, std::string> cf_options =
      rendered.SetOptionsMap();
  if (s.ok() && !cf_options.empty()) {
    s = call("SetOptions",
             MapText(std::map<std::string, std::string>(cf_options.begin(),
                                                         cf_options.end())),
             [&] { return db->SetOptions(column_family, cf_options); });
  }
  if (s.ok() && (rendered.block_cache_capacity.has_value() ||
                 rendered.block_cache_total_capacity.has_value() ||
                 rendered.block_cache_strict_capacity_limit.has_value())) {
    const Options options = db->GetOptions(column_family);
    const BlockBasedTableOptions* table =
        options.table_factory == nullptr
            ? nullptr
            : options.table_factory->GetOptions<BlockBasedTableOptions>();
    const std::shared_ptr<Cache> cache =
        table == nullptr ? nullptr : table->block_cache;
    if (cache == nullptr) {
      s = Status::InvalidArgument("the column family has no block cache");
    }
    if (s.ok() && rendered.block_cache_capacity.has_value()) {
      s = call("block_cache.SetCapacity",
               std::to_string(*rendered.block_cache_capacity), [&] {
                 cache->SetCapacity(*rendered.block_cache_capacity);
                 return Status::OK();
               });
    }
    if (s.ok() && rendered.block_cache_total_capacity.has_value()) {
      s = call("UpdateTieredCache",
               std::to_string(*rendered.block_cache_total_capacity), [&] {
                 return UpdateTieredCache(
                     cache,
                     static_cast<int64_t>(*rendered.block_cache_total_capacity));
               });
    }
    if (s.ok() && rendered.block_cache_strict_capacity_limit.has_value()) {
      s = call("block_cache.SetStrictCapacityLimit",
               *rendered.block_cache_strict_capacity_limit ? "true" : "false",
               [&] {
                 cache->SetStrictCapacityLimit(
                     *rendered.block_cache_strict_capacity_limit);
                 return Status::OK();
               });
    }
  }
  if (s.ok() && (rendered.row_cache_capacity.has_value() ||
                 rendered.row_cache_strict_capacity_limit.has_value())) {
    const std::shared_ptr<Cache> cache = db->GetDBOptions().row_cache;
    if (cache == nullptr) {
      s = Status::InvalidArgument("the database has no row cache");
    }
    if (s.ok() && rendered.row_cache_capacity.has_value()) {
      s = call("row_cache.SetCapacity",
               std::to_string(*rendered.row_cache_capacity), [&] {
                 cache->SetCapacity(*rendered.row_cache_capacity);
                 return Status::OK();
               });
    }
    if (s.ok() && rendered.row_cache_strict_capacity_limit.has_value()) {
      s = call("row_cache.SetStrictCapacityLimit",
               *rendered.row_cache_strict_capacity_limit ? "true" : "false",
               [&] {
                 cache->SetStrictCapacityLimit(
                     *rendered.row_cache_strict_capacity_limit);
                 return Status::OK();
               });
    }
  }
  if (s.ok() && rendered.rate_bytes_per_sec.has_value()) {
    const std::shared_ptr<RateLimiter> limiter = db->GetDBOptions().rate_limiter;
    if (limiter == nullptr) {
      s = Status::InvalidArgument("the database has no rate limiter");
    } else {
      s = call("rate_limiter.SetBytesPerSecond",
               std::to_string(*rendered.rate_bytes_per_sec), [&] {
                 limiter->SetBytesPerSecond(*rendered.rate_bytes_per_sec);
                 return Status::OK();
               });
    }
  }

  Settings after;
  if (s.ok()) {
    s = ReadSettings(db, column_family, &after);
  }
  if (s.ok()) {
    for (const std::pair<const std::string, std::string>& entry : change) {
      const KnobInfo* knob = FindKnob(entry.first);
      const Settings::const_iterator held = after.find(entry.first);
      ReadBack read{entry.first, entry.second, "", ReadBack::Verdict::kMissing};
      if (held != after.end() && knob != nullptr) {
        read.held = held->second;
        if (SameValue(*knob, entry.second, held->second)) {
          read.verdict = ReadBack::Verdict::kHeld;
        } else if (knob->IsSpecial(entry.second)) {
          read.verdict = ReadBack::Verdict::kResolved;
        } else {
          read.verdict = ReadBack::Verdict::kRewritten;
        }
      }
      result->knobs.push_back(std::move(read));
    }
    for (const std::pair<const std::string, std::string>& entry : after) {
      const Settings::const_iterator was = before.find(entry.first);
      const KnobInfo* knob = FindKnob(entry.first);
      if (change.count(entry.first) == 0 && was != before.end() &&
          knob != nullptr && !SameValue(*knob, was->second, entry.second)) {
        result->side_effects.push_back({entry.first, was->second,
                                        entry.second,
                                        ReadBack::Verdict::kRewritten});
      }
    }
  }
  result->nanos = clock->NowNanos() - start;
  return s;
}

Status ApplyToLive(DB* live, const Settings& current, const Settings& change,
                 JsonWriter* json) {
  ColumnFamilyHandle* family = live->DefaultColumnFamily();
  const Settings completed = CompleteChange(current, change);
  Change rendered;
  ApplyResult applied;
  Status s = RenderChange(current, completed, &rendered);
  if (s.ok()) {
    s = ApplyChange(live, family, completed, rendered, &applied);
  }
  json->Key("apply");
  applied.WriteJson(json);
  const bool held = s.ok() && applied.AllHeld();
  json->Key("applied").Bool(held);
  if (held) {
    return Status::OK();
  }
  Settings now;
  Settings back;
  for (const std::pair<const std::string, std::string>& entry : completed) {
    const Settings::const_iterator found = current.find(entry.first);
    if (found != current.end()) {
      back[found->first] = found->second;
    }
  }
  Change undo;
  ApplyResult reverted;
  Status r = ReadSettings(live, family, &now);
  if (r.ok()) {
    r = RenderChange(now, back, &undo);
  }
  if (r.ok()) {
    r = ApplyChange(live, family, back, undo, &reverted);
  }
  json->Key("revert");
  reverted.WriteJson(json);
  json->Key("revert_status").String(r.ToString());
  json->Key("not_restored").BeginArray();
  Settings restored;
  if (r.ok() && ReadSettings(live, family, &restored).ok()) {
    for (const std::pair<const std::string, std::string>& entry : back) {
      const Settings::const_iterator value = restored.find(entry.first);
      const KnobInfo* knob = FindKnob(entry.first);
      if (value == restored.end() || knob == nullptr ||
          !SameValue(*knob, entry.second, value->second)) {
        json->String(entry.first);
      }
    }
  }
  json->EndArray();
  r.PermitUncheckedError();
  return s.ok() ? Status::Aborted(
                      "the live database did not hold the change")
                : s;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
