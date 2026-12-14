#include "plugin/auto_tune/profile.h"

#include <algorithm>
#include <bit>
#include <functional>
#include <vector>

#include "plugin/auto_tune/json.h"
#include "rocksdb/write_batch.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// One key in 64 is sampled for the skew estimates, chosen by a hash of the
// key so every access to a sampled key is counted.
constexpr uint64_t kSampleMask = 63;
constexpr uint64_t kSampleRate = kSampleMask + 1;
constexpr size_t kMaxSampledKeys = size_t{1} << 20;

uint64_t Fnv1a(const Slice& key) {
  uint64_t hash = 14695981039346656037ull;
  for (size_t i = 0; i < key.size(); ++i) {
    hash ^= static_cast<unsigned char>(key[i]);
    hash *= 1099511628211ull;
  }
  return hash;
}

class BatchProfiler : public WriteBatch::Handler {
 public:
  explicit BatchProfiler(Profile* profile) : profile_(profile) {}

  Status PutCF(uint32_t, const Slice& key, const Slice& value) override {
    profile_->AddWrite(Profile::kPut, key, value.size());
    return Status::OK();
  }
  Status DeleteCF(uint32_t, const Slice& key) override {
    profile_->AddWrite(Profile::kDelete, key, 0);
    return Status::OK();
  }
  Status SingleDeleteCF(uint32_t, const Slice& key) override {
    profile_->AddWrite(Profile::kSingleDelete, key, 0);
    return Status::OK();
  }
  Status DeleteRangeCF(uint32_t, const Slice& begin, const Slice&) override {
    profile_->AddWrite(Profile::kDeleteRange, begin, 0);
    return Status::OK();
  }
  Status MergeCF(uint32_t, const Slice& key, const Slice& value) override {
    profile_->AddWrite(Profile::kMerge, key, value.size());
    return Status::OK();
  }

 private:
  Profile* profile_;
};

}  // namespace

const char* Profile::KindName(Kind kind) {
  switch (kind) {
    case kPut:
      return "put";
    case kDelete:
      return "delete";
    case kSingleDelete:
      return "single_delete";
    case kMerge:
      return "merge";
    case kDeleteRange:
      return "delete_range";
    case kGet:
      return "get";
    case kScan:
      return "scan";
    case kKinds:
      break;
  }
  return "unknown";
}

void Profile::AddWrite(Kind kind, const Slice& key, uint64_t value_size) {
  ++counts_[kind];
  key_bytes_ += key.size();
  key_max_ = std::max<uint64_t>(key_max_, key.size());
  if (kind == kPut || kind == kMerge) {
    ++values_;
    value_bytes_ += value_size;
    value_max_ = std::max(value_max_, value_size);
  }
  Sample(&writes_, key);
}

Status Profile::AddBatch(const Slice& rep) {
  WriteBatch batch(rep.ToString());
  BatchProfiler profiler(this);
  return batch.Iterate(&profiler);
}

void Profile::AddGet(const Slice& key, bool found, uint64_t value_size) {
  ++counts_[kGet];
  key_bytes_ += key.size();
  key_max_ = std::max<uint64_t>(key_max_, key.size());
  if (found) {
    ++gets_found_;
    get_value_bytes_ += value_size;
  }
  Sample(&reads_, key);
}

void Profile::AddScan(const Slice& start) {
  ++counts_[kScan];
  key_bytes_ += start.size();
  key_max_ = std::max<uint64_t>(key_max_, start.size());
  Sample(&reads_, start);
}

void Profile::AddIterator(bool total_order) {
  ++iterators_;
  if (!total_order) {
    ++prefix_iterators_;
  }
}

void Profile::AddScanSteps(uint64_t steps) {
  ++scans_ended_;
  scan_steps_ += steps;
  ++scan_step_buckets_[std::bit_width(steps)];
}

void Profile::Touch(uint64_t micros) {
  first_micros_ = std::min(first_micros_, micros);
  last_micros_ = std::max(last_micros_, micros);
}

uint64_t Profile::operations() const {
  uint64_t total = 0;
  for (uint64_t count : counts_) {
    total += count;
  }
  return total;
}

uint64_t Profile::span_micros() const {
  return first_micros_ > last_micros_ ? 0 : last_micros_ - first_micros_;
}

void Profile::Sample(Keys* keys, const Slice& key) {
  if ((Fnv1a(key) & kSampleMask) != 0) {
    return;
  }
  ++keys->accesses;
  const std::string text = key.ToString();
  const std::unordered_map<std::string, uint64_t>::iterator found =
      keys->sampled.find(text);
  if (found != keys->sampled.end()) {
    ++found->second;
  } else if (keys->sampled.size() < kMaxSampledKeys) {
    keys->sampled.emplace(text, 1);
  }
}

void Profile::WriteKeys(const Keys& keys, JsonWriter* json) {
  std::vector<uint64_t> counts;
  counts.reserve(keys.sampled.size());
  for (const std::pair<const std::string, uint64_t>& entry : keys.sampled) {
    counts.push_back(entry.second);
  }
  std::sort(counts.begin(), counts.end(), std::greater<uint64_t>());
  const size_t top = (counts.size() + 99) / 100;
  uint64_t top_accesses = 0;
  for (size_t i = 0; i < top; ++i) {
    top_accesses += counts[i];
  }
  json->BeginObject();
  json->Key("distinct_estimate").Uint(counts.size() * kSampleRate);
  json->Key("sampled_accesses").Uint(keys.accesses);
  json->Key("top_1pct_share");
  if (keys.accesses == 0) {
    json->Null();
  } else {
    json->Double(static_cast<double>(top_accesses) /
                 static_cast<double>(keys.accesses));
  }
  json->EndObject();
}

void Profile::WriteJson(JsonWriter* json) const {
  const uint64_t total = operations();
  const double seconds = static_cast<double>(span_micros()) / 1e6;
  json->BeginObject();
  json->Key("operations").Uint(total);
  json->Key("seconds").Double(seconds);
  json->Key("operations_per_second")
      .Double(seconds > 0 ? static_cast<double>(total) / seconds : 0.0);
  json->Key("counts").BeginObject();
  for (uint8_t kind = 0; kind < kKinds; ++kind) {
    json->Key(KindName(static_cast<Kind>(kind))).Uint(counts_[kind]);
  }
  json->EndObject();
  json->Key("shares").BeginObject();
  for (uint8_t kind = 0; kind < kKinds; ++kind) {
    json->Key(KindName(static_cast<Kind>(kind)))
        .Double(total == 0 ? 0.0
                           : static_cast<double>(counts_[kind]) /
                                 static_cast<double>(total));
  }
  json->EndObject();
  json->Key("key_bytes_mean")
      .Double(total == 0 ? 0.0
                         : static_cast<double>(key_bytes_) /
                               static_cast<double>(total));
  json->Key("key_bytes_max").Uint(key_max_);
  json->Key("value_bytes_mean")
      .Double(values_ == 0 ? 0.0
                           : static_cast<double>(value_bytes_) /
                                 static_cast<double>(values_));
  json->Key("value_bytes_max").Uint(value_max_);
  json->Key("written_bytes").Uint(value_bytes_);
  json->Key("get_found_share")
      .Double(counts_[kGet] == 0 ? 0.0
                                 : static_cast<double>(gets_found_) /
                                       static_cast<double>(counts_[kGet]));
  json->Key("iterators").Uint(iterators_);
  json->Key("prefix_iterators").Uint(prefix_iterators_);
  json->Key("scan_steps_mean")
      .Double(scans_ended_ == 0 ? 0.0
                                : static_cast<double>(scan_steps_) /
                                      static_cast<double>(scans_ended_));
  json->Key("scan_steps_log2").BeginArray();
  size_t last = 0;
  for (size_t i = 0; i < scan_step_buckets_.size(); ++i) {
    if (scan_step_buckets_[i] != 0) {
      last = i + 1;
    }
  }
  for (size_t i = 0; i < last; ++i) {
    json->Uint(scan_step_buckets_[i]);
  }
  json->EndArray();
  json->Key("read_keys");
  WriteKeys(reads_, json);
  json->Key("written_keys");
  WriteKeys(writes_, json);
  json->EndObject();
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
