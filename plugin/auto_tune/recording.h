#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "plugin/auto_tune/profile.h"
#include "rocksdb/file_system.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// A recording holds one window of an application's requests, in the order
// they reached the database, so a replay on a copy of the database as it was
// when the window started does what the application did.
//
// File format (little endian):
//   header  "ATUNEREC" | fixed32 version | fixed32 flags | fixed64 start
//           (unix micros) | fixed32 masked crc32c of the 24 bytes before it
//   blocks  fixed32 payload size | fixed32 masked crc32c of the payload |
//           payload of whole records
//   records type byte | varint64 micros since the window started | fields
//           of the type; the last record is kEnd with the request count, so
//           a recording cut short is detected
// Consecutive Next (or Prev) calls on one iterator are one record with the
// number of calls.
enum class RecordType : uint8_t {
  kPut = 1,
  kDelete = 2,
  kSingleDelete = 3,
  kMerge = 4,
  kDeleteRange = 5,
  kWrite = 6,
  kGet = 7,
  kMultiGet = 8,
  kIteratorNew = 9,
  kSeek = 10,
  kSeekForPrev = 11,
  kSeekToFirst = 12,
  kSeekToLast = 13,
  kNext = 14,
  kPrev = 15,
  kIteratorDelete = 16,
  kEnd = 17,
};

const char* RecordTypeName(RecordType type);

// The read options of an iterator that change what it returns.
struct IteratorFlags {
  static constexpr uint8_t kLowerBound = 1;
  static constexpr uint8_t kUpperBound = 2;
  static constexpr uint8_t kAutoPrefixMode = 4;
  static constexpr uint8_t kTotalOrderSeek = 8;
  static constexpr uint8_t kPrefixSameAsStart = 16;
};

// One request as read back. Which fields are set depends on the type.
struct Record {
  uint64_t micros = 0;
  uint64_t iterator = 0;
  // Steps of a Next or Prev record; requests in the recording for kEnd.
  uint64_t count = 0;
  // Length of a written value, or of the value a Get found.
  uint64_t value_size = 0;
  // Key; start of a range; lower bound; or a write batch's representation.
  std::string key;
  // Value (when values are recorded); end of a range; or upper bound.
  std::string value;
  // MultiGet: one entry per key.
  std::vector<std::string> keys;
  std::vector<uint32_t> column_families;
  std::vector<uint8_t> founds;
  uint32_t column_family = 0;
  RecordType type = RecordType::kEnd;
  uint8_t flags = 0;
  bool found = false;
};

// Writes a recording. Thread-safe: requests from many threads are written in
// the order the calls take its lock. Keeps the window's profile on the way.
class RecordingWriter {
 public:
  static constexpr uint32_t kVersion = 1;

  static Status Create(const std::shared_ptr<FileSystem>& fs,
                       const std::string& path, bool record_values,
                       uint64_t start_unix_micros,
                       std::unique_ptr<RecordingWriter>* writer);

  RecordingWriter(const RecordingWriter&) = delete;
  RecordingWriter& operator=(const RecordingWriter&) = delete;
  ~RecordingWriter();

  void Put(uint64_t micros, uint32_t cf, const Slice& key, const Slice& value);
  void Merge(uint64_t micros, uint32_t cf, const Slice& key,
             const Slice& value);
  void Delete(uint64_t micros, uint32_t cf, const Slice& key);
  void SingleDelete(uint64_t micros, uint32_t cf, const Slice& key);
  void DeleteRange(uint64_t micros, uint32_t cf, const Slice& begin,
                   const Slice& end);
  void Write(uint64_t micros, const Slice& batch_rep);
  void Get(uint64_t micros, uint32_t cf, const Slice& key, bool found,
           uint64_t value_size);
  void MultiGet(uint64_t micros, size_t num_keys, const uint32_t* cfs,
                const Slice* keys, const bool* found);
  void IteratorNew(uint64_t micros, uint64_t id, uint32_t cf, uint8_t flags,
                   const Slice& lower, const Slice& upper);
  void Seek(uint64_t micros, uint64_t id, const Slice& target);
  void SeekForPrev(uint64_t micros, uint64_t id, const Slice& target);
  void SeekToFirst(uint64_t micros, uint64_t id);
  void SeekToLast(uint64_t micros, uint64_t id);
  void Next(uint64_t micros, uint64_t id);
  void Prev(uint64_t micros, uint64_t id);
  void IteratorDelete(uint64_t micros, uint64_t id);

  // Writes what is buffered and the end record, and closes the file. Returns
  // the first error, if writing failed at any point.
  Status Finish();

  uint64_t requests() const {
    return requests_.load(std::memory_order_relaxed);
  }
  uint64_t bytes() const { return bytes_.load(std::memory_order_relaxed); }
  // Complete once Finish returned.
  const Profile& profile() const { return profile_; }

 private:
  RecordingWriter(std::unique_ptr<FSWritableFile> file, bool record_values);

  void Begin(RecordType type, uint64_t micros);
  void End();
  void Step(RecordType type, uint64_t micros, uint64_t id);
  void FlushSteps();
  void ScanStarted(uint64_t id, const Slice& start);
  void ScanEnded(uint64_t id);
  void WriteBlock();

  std::mutex mutex_;
  std::unique_ptr<FSWritableFile> file_;
  std::string block_;
  Status status_;
  Profile profile_;
  // Steps since each open iterator's last seek, for the profile.
  std::unordered_map<uint64_t, uint64_t> scan_steps_;
  std::atomic<uint64_t> requests_{0};
  std::atomic<uint64_t> bytes_{0};
  uint64_t last_micros_ = 0;
  uint64_t pending_id_ = 0;
  uint64_t pending_steps_ = 0;
  uint64_t pending_micros_ = 0;
  RecordType pending_type_ = RecordType::kEnd;
  bool record_values_;
  bool finished_ = false;
};

// Reads a recording back, checking every block's checksum.
class RecordingReader {
 public:
  static Status Open(const std::shared_ptr<FileSystem>& fs,
                     const std::string& path,
                     std::unique_ptr<RecordingReader>* reader);

  RecordingReader(const RecordingReader&) = delete;
  RecordingReader& operator=(const RecordingReader&) = delete;
  ~RecordingReader() { status_.PermitUncheckedError(); }

  bool record_values() const { return record_values_; }
  uint64_t start_unix_micros() const { return start_unix_micros_; }

  // Reads the next request. Returns false at the end of the recording or on
  // an error; status() tells which. The end record is not returned.
  bool Next(Record* record);
  const Status& status() const { return status_; }

 private:
  explicit RecordingReader(std::unique_ptr<FSSequentialFile> file)
      : file_(std::move(file)) {}

  Status ReadExactly(size_t size, std::string* out, bool* at_end);
  Status Decode(Slice* input, Record* record);

  std::unique_ptr<FSSequentialFile> file_;
  std::string block_;
  Slice rest_;
  Status status_;
  uint64_t start_unix_micros_ = 0;
  uint64_t requests_ = 0;
  bool record_values_ = false;
  bool ended_ = false;
};

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
