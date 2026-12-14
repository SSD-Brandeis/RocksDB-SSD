#pragma once

#include <array>
#include <cstdint>
#include <string>
#include <unordered_map>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

class JsonWriter;

// What one window's requests looked like: the mix of operations, key and
// value sizes, how often reads found their key, scan lengths and how skewed
// the keys were. Kept while recording, so it costs no second pass. Not
// thread-safe; the recorder calls it under its own lock.
class Profile {
 public:
  enum Kind : uint8_t {
    kPut,
    kDelete,
    kSingleDelete,
    kMerge,
    kDeleteRange,
    kGet,
    kScan,
    kKinds,
  };

  static const char* KindName(Kind kind);

  void AddWrite(Kind kind, const Slice& key, uint64_t value_size);
  // Every operation of a write batch, given its representation.
  Status AddBatch(const Slice& rep);
  void AddGet(const Slice& key, bool found, uint64_t value_size);
  void AddScan(const Slice& start);
  // An iterator opened. `total_order` when its read options keep it in key
  // order whatever the prefix extractor (auto_prefix_mode or total_order_seek,
  // without prefix_same_as_start).
  void AddIterator(bool total_order);
  // Next or Prev calls of one scan, counted when the scan ends.
  void AddScanSteps(uint64_t steps);
  void Touch(uint64_t micros);

  uint64_t count(Kind kind) const { return counts_[kind]; }
  uint64_t iterators() const { return iterators_; }
  // Iterators whose results could change with the prefix extractor.
  uint64_t prefix_iterators() const { return prefix_iterators_; }
  uint64_t operations() const;
  uint64_t span_micros() const;
  void WriteJson(JsonWriter* json) const;

 private:
  struct Keys {
    std::unordered_map<std::string, uint64_t> sampled;
    uint64_t accesses = 0;
  };

  void Sample(Keys* keys, const Slice& key);
  static void WriteKeys(const Keys& keys, JsonWriter* json);

  std::array<uint64_t, kKinds> counts_{};
  uint64_t key_bytes_ = 0;
  uint64_t key_max_ = 0;
  uint64_t value_bytes_ = 0;
  uint64_t value_max_ = 0;
  uint64_t values_ = 0;
  uint64_t gets_found_ = 0;
  uint64_t get_value_bytes_ = 0;
  uint64_t iterators_ = 0;
  uint64_t prefix_iterators_ = 0;
  uint64_t scans_ended_ = 0;
  uint64_t scan_steps_ = 0;
  std::array<uint64_t, 65> scan_step_buckets_{};
  uint64_t first_micros_ = UINT64_MAX;
  uint64_t last_micros_ = 0;
  Keys reads_;
  Keys writes_;
};

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
