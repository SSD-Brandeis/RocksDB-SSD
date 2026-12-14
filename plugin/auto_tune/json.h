#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// Builds one JSON value: objects and arrays nest, Key() names the next value
// inside an object. Doubles that are not finite are written as null.
class JsonWriter {
 public:
  JsonWriter& BeginObject();
  JsonWriter& EndObject();
  JsonWriter& BeginArray();
  JsonWriter& EndArray();
  JsonWriter& Key(const Slice& key);
  JsonWriter& String(const Slice& value);
  JsonWriter& Uint(uint64_t value);
  JsonWriter& Int(int64_t value);
  JsonWriter& Double(double value);
  JsonWriter& Bool(bool value);
  JsonWriter& Null();
  // A value that is already JSON.
  JsonWriter& Raw(const Slice& json);

  const std::string& str() const { return out_; }

 private:
  void BeforeValue();
  void Quote(const Slice& text);

  std::string out_;
  std::vector<bool> first_;
  bool after_key_ = false;
};

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
