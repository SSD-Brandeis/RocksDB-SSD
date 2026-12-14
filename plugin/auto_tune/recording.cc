#include "plugin/auto_tune/recording.h"

#include <algorithm>

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr char kMagic[] = "ATUNEREC";
constexpr size_t kMagicSize = 8;
constexpr size_t kHeaderSize = kMagicSize + 4 + 4 + 8 + 4;
constexpr size_t kBlockHeaderSize = 8;
constexpr size_t kBlockSize = 64 << 10;
constexpr uint32_t kFlagValues = 1;

uint32_t Checksum(const Slice& data) {
  return crc32c::Mask(crc32c::Value(data.data(), data.size()));
}

bool IsStep(RecordType type) {
  return type == RecordType::kNext || type == RecordType::kPrev;
}

}  // namespace

const char* RecordTypeName(RecordType type) {
  switch (type) {
    case RecordType::kPut:
      return "put";
    case RecordType::kDelete:
      return "delete";
    case RecordType::kSingleDelete:
      return "single_delete";
    case RecordType::kMerge:
      return "merge";
    case RecordType::kDeleteRange:
      return "delete_range";
    case RecordType::kWrite:
      return "write";
    case RecordType::kGet:
      return "get";
    case RecordType::kMultiGet:
      return "multi_get";
    case RecordType::kIteratorNew:
      return "iterator_new";
    case RecordType::kSeek:
      return "seek";
    case RecordType::kSeekForPrev:
      return "seek_for_prev";
    case RecordType::kSeekToFirst:
      return "seek_to_first";
    case RecordType::kSeekToLast:
      return "seek_to_last";
    case RecordType::kNext:
      return "next";
    case RecordType::kPrev:
      return "prev";
    case RecordType::kIteratorDelete:
      return "iterator_delete";
    case RecordType::kEnd:
      return "end";
  }
  return "unknown";
}

Status RecordingWriter::Create(const std::shared_ptr<FileSystem>& fs,
                               const std::string& path, bool record_values,
                               uint64_t start_unix_micros,
                               std::unique_ptr<RecordingWriter>* writer) {
  std::unique_ptr<FSWritableFile> file;
  IOStatus io = fs->NewWritableFile(path, FileOptions(), &file, nullptr);
  if (!io.ok()) {
    return io;
  }
  std::string header(kMagic, kMagicSize);
  PutFixed32(&header, kVersion);
  PutFixed32(&header, record_values ? kFlagValues : 0);
  PutFixed64(&header, start_unix_micros);
  PutFixed32(&header, Checksum(header));
  io = file->Append(header, IOOptions(), nullptr);
  if (!io.ok()) {
    return io;
  }
  writer->reset(new RecordingWriter(std::move(file), record_values));
  (*writer)->bytes_.store(header.size(), std::memory_order_relaxed);
  return Status::OK();
}

RecordingWriter::RecordingWriter(std::unique_ptr<FSWritableFile> file,
                                 bool record_values)
    : file_(std::move(file)), record_values_(record_values) {
  block_.reserve(kBlockSize + 4096);
}

RecordingWriter::~RecordingWriter() { Finish().PermitUncheckedError(); }

void RecordingWriter::Begin(RecordType type, uint64_t micros) {
  FlushSteps();
  block_.push_back(static_cast<char>(type));
  PutVarint64(&block_, micros);
  last_micros_ = std::max(last_micros_, micros);
  profile_.Touch(micros);
  requests_.fetch_add(1, std::memory_order_relaxed);
}

void RecordingWriter::End() {
  if (block_.size() >= kBlockSize) {
    WriteBlock();
  }
}

void RecordingWriter::Step(RecordType type, uint64_t micros, uint64_t id) {
  requests_.fetch_add(1, std::memory_order_relaxed);
  last_micros_ = std::max(last_micros_, micros);
  profile_.Touch(micros);
  const std::unordered_map<uint64_t, uint64_t>::iterator scan =
      scan_steps_.find(id);
  if (scan != scan_steps_.end()) {
    ++scan->second;
  }
  if (pending_steps_ > 0 && pending_type_ == type && pending_id_ == id) {
    ++pending_steps_;
    return;
  }
  FlushSteps();
  pending_type_ = type;
  pending_id_ = id;
  pending_steps_ = 1;
  pending_micros_ = micros;
}

void RecordingWriter::FlushSteps() {
  if (pending_steps_ == 0) {
    return;
  }
  block_.push_back(static_cast<char>(pending_type_));
  PutVarint64(&block_, pending_micros_);
  PutVarint64(&block_, pending_id_);
  PutVarint64(&block_, pending_steps_);
  pending_steps_ = 0;
  End();
}

void RecordingWriter::ScanStarted(uint64_t id, const Slice& start) {
  ScanEnded(id);
  scan_steps_.emplace(id, 0);
  profile_.AddScan(start);
}

void RecordingWriter::ScanEnded(uint64_t id) {
  const std::unordered_map<uint64_t, uint64_t>::iterator scan =
      scan_steps_.find(id);
  if (scan != scan_steps_.end()) {
    profile_.AddScanSteps(scan->second);
    scan_steps_.erase(scan);
  }
}

void RecordingWriter::WriteBlock() {
  if (block_.empty()) {
    return;
  }
  if (status_.ok()) {
    std::string header;
    PutFixed32(&header, static_cast<uint32_t>(block_.size()));
    PutFixed32(&header, Checksum(block_));
    IOStatus io = file_->Append(header, IOOptions(), nullptr);
    if (io.ok()) {
      io = file_->Append(block_, IOOptions(), nullptr);
    }
    if (io.ok()) {
      bytes_.fetch_add(header.size() + block_.size(),
                       std::memory_order_relaxed);
    } else {
      status_ = io;
    }
  }
  block_.clear();
}

void RecordingWriter::Put(uint64_t micros, uint32_t cf, const Slice& key,
                          const Slice& value) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kPut, micros);
  PutVarint32(&block_, cf);
  PutLengthPrefixedSlice(&block_, key);
  if (record_values_) {
    PutLengthPrefixedSlice(&block_, value);
  } else {
    PutVarint64(&block_, value.size());
  }
  profile_.AddWrite(Profile::kPut, key, value.size());
  End();
}

void RecordingWriter::Merge(uint64_t micros, uint32_t cf, const Slice& key,
                            const Slice& value) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kMerge, micros);
  PutVarint32(&block_, cf);
  PutLengthPrefixedSlice(&block_, key);
  if (record_values_) {
    PutLengthPrefixedSlice(&block_, value);
  } else {
    PutVarint64(&block_, value.size());
  }
  profile_.AddWrite(Profile::kMerge, key, value.size());
  End();
}

void RecordingWriter::Delete(uint64_t micros, uint32_t cf, const Slice& key) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kDelete, micros);
  PutVarint32(&block_, cf);
  PutLengthPrefixedSlice(&block_, key);
  profile_.AddWrite(Profile::kDelete, key, 0);
  End();
}

void RecordingWriter::SingleDelete(uint64_t micros, uint32_t cf,
                                   const Slice& key) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kSingleDelete, micros);
  PutVarint32(&block_, cf);
  PutLengthPrefixedSlice(&block_, key);
  profile_.AddWrite(Profile::kSingleDelete, key, 0);
  End();
}

void RecordingWriter::DeleteRange(uint64_t micros, uint32_t cf,
                                  const Slice& begin, const Slice& end) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kDeleteRange, micros);
  PutVarint32(&block_, cf);
  PutLengthPrefixedSlice(&block_, begin);
  PutLengthPrefixedSlice(&block_, end);
  profile_.AddWrite(Profile::kDeleteRange, begin, 0);
  End();
}

void RecordingWriter::Write(uint64_t micros, const Slice& batch_rep) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kWrite, micros);
  PutLengthPrefixedSlice(&block_, batch_rep);
  profile_.AddBatch(batch_rep).PermitUncheckedError();
  End();
}

void RecordingWriter::Get(uint64_t micros, uint32_t cf, const Slice& key,
                          bool found, uint64_t value_size) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kGet, micros);
  PutVarint32(&block_, cf);
  PutLengthPrefixedSlice(&block_, key);
  block_.push_back(found ? 1 : 0);
  PutVarint64(&block_, value_size);
  profile_.AddGet(key, found, value_size);
  End();
}

void RecordingWriter::MultiGet(uint64_t micros, size_t num_keys,
                               const uint32_t* cfs, const Slice* keys,
                               const bool* found) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kMultiGet, micros);
  PutVarint64(&block_, num_keys);
  for (size_t i = 0; i < num_keys; ++i) {
    PutVarint32(&block_, cfs[i]);
    PutLengthPrefixedSlice(&block_, keys[i]);
    block_.push_back(found[i] ? 1 : 0);
    profile_.AddGet(keys[i], found[i], 0);
  }
  End();
}

void RecordingWriter::IteratorNew(uint64_t micros, uint64_t id, uint32_t cf,
                                  uint8_t flags, const Slice& lower,
                                  const Slice& upper) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kIteratorNew, micros);
  PutVarint64(&block_, id);
  PutVarint32(&block_, cf);
  block_.push_back(static_cast<char>(flags));
  if (flags & IteratorFlags::kLowerBound) {
    PutLengthPrefixedSlice(&block_, lower);
  }
  if (flags & IteratorFlags::kUpperBound) {
    PutLengthPrefixedSlice(&block_, upper);
  }
  const bool total_order =
      (flags & (IteratorFlags::kAutoPrefixMode |
                IteratorFlags::kTotalOrderSeek)) != 0 &&
      (flags & IteratorFlags::kPrefixSameAsStart) == 0;
  profile_.AddIterator(total_order);
  End();
}

void RecordingWriter::Seek(uint64_t micros, uint64_t id, const Slice& target) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kSeek, micros);
  PutVarint64(&block_, id);
  PutLengthPrefixedSlice(&block_, target);
  ScanStarted(id, target);
  End();
}

void RecordingWriter::SeekForPrev(uint64_t micros, uint64_t id,
                                  const Slice& target) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kSeekForPrev, micros);
  PutVarint64(&block_, id);
  PutLengthPrefixedSlice(&block_, target);
  ScanStarted(id, target);
  End();
}

void RecordingWriter::SeekToFirst(uint64_t micros, uint64_t id) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kSeekToFirst, micros);
  PutVarint64(&block_, id);
  ScanStarted(id, Slice());
  End();
}

void RecordingWriter::SeekToLast(uint64_t micros, uint64_t id) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kSeekToLast, micros);
  PutVarint64(&block_, id);
  ScanStarted(id, Slice());
  End();
}

void RecordingWriter::Next(uint64_t micros, uint64_t id) {
  std::lock_guard<std::mutex> lock(mutex_);
  Step(RecordType::kNext, micros, id);
}

void RecordingWriter::Prev(uint64_t micros, uint64_t id) {
  std::lock_guard<std::mutex> lock(mutex_);
  Step(RecordType::kPrev, micros, id);
}

void RecordingWriter::IteratorDelete(uint64_t micros, uint64_t id) {
  std::lock_guard<std::mutex> lock(mutex_);
  Begin(RecordType::kIteratorDelete, micros);
  PutVarint64(&block_, id);
  ScanEnded(id);
  End();
}

Status RecordingWriter::Finish() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (finished_) {
    return status_;
  }
  finished_ = true;
  FlushSteps();
  for (const std::pair<const uint64_t, uint64_t>& scan : scan_steps_) {
    profile_.AddScanSteps(scan.second);
  }
  scan_steps_.clear();
  block_.push_back(static_cast<char>(RecordType::kEnd));
  PutVarint64(&block_, last_micros_);
  PutVarint64(&block_, requests_.load(std::memory_order_relaxed));
  WriteBlock();
  if (status_.ok()) {
    status_ = file_->Flush(IOOptions(), nullptr);
  }
  const IOStatus closed = file_->Close(IOOptions(), nullptr);
  if (status_.ok()) {
    status_ = closed;
  }
  return status_;
}

Status RecordingReader::Open(const std::shared_ptr<FileSystem>& fs,
                             const std::string& path,
                             std::unique_ptr<RecordingReader>* reader) {
  std::unique_ptr<FSSequentialFile> file;
  const IOStatus io = fs->NewSequentialFile(path, FileOptions(), &file, nullptr);
  if (!io.ok()) {
    return io;
  }
  std::unique_ptr<RecordingReader> opened(new RecordingReader(std::move(file)));
  std::string header;
  bool at_end = false;
  Status s = opened->ReadExactly(kHeaderSize, &header, &at_end);
  if (!s.ok()) {
    return s;
  }
  if (at_end || header.compare(0, kMagicSize, kMagic, kMagicSize) != 0) {
    return Status::Corruption("not an auto-tune recording", path);
  }
  if (Checksum(Slice(header.data(), kHeaderSize - 4)) !=
      DecodeFixed32(header.data() + kHeaderSize - 4)) {
    return Status::Corruption("recording header checksum mismatch", path);
  }
  const uint32_t version = DecodeFixed32(header.data() + kMagicSize);
  if (version != RecordingWriter::kVersion) {
    return Status::NotSupported("unknown recording version",
                                std::to_string(version));
  }
  const uint32_t flags = DecodeFixed32(header.data() + kMagicSize + 4);
  opened->record_values_ = (flags & kFlagValues) != 0;
  opened->start_unix_micros_ = DecodeFixed64(header.data() + kMagicSize + 8);
  *reader = std::move(opened);
  return Status::OK();
}

Status RecordingReader::ReadExactly(size_t size, std::string* out,
                                    bool* at_end) {
  out->resize(size);
  size_t got = 0;
  *at_end = false;
  while (got < size) {
    Slice result;
    const IOStatus io = file_->Read(size - got, IOOptions(), &result,
                                    &(*out)[got], nullptr);
    if (!io.ok()) {
      return io;
    }
    if (result.empty()) {
      if (got == 0) {
        *at_end = true;
        return Status::OK();
      }
      return Status::Corruption("recording cut short");
    }
    if (result.data() != out->data() + got) {
      std::copy(result.data(), result.data() + result.size(), &(*out)[got]);
    }
    got += result.size();
  }
  return Status::OK();
}

bool RecordingReader::Next(Record* record) {
  while (status_.ok() && !ended_) {
    if (rest_.empty()) {
      std::string header;
      bool at_end = false;
      status_ = ReadExactly(kBlockHeaderSize, &header, &at_end);
      if (!status_.ok()) {
        return false;
      }
      if (at_end) {
        status_ = Status::Corruption("recording ends before its end record");
        return false;
      }
      const uint32_t size = DecodeFixed32(header.data());
      const uint32_t checksum = DecodeFixed32(header.data() + 4);
      status_ = ReadExactly(size, &block_, &at_end);
      if (status_.ok() && (at_end || size == 0)) {
        status_ = Status::Corruption("empty recording block");
      }
      if (status_.ok() && Checksum(block_) != checksum) {
        status_ = Status::Corruption("recording block checksum mismatch");
      }
      if (!status_.ok()) {
        return false;
      }
      rest_ = Slice(block_);
    }
    status_ = Decode(&rest_, record);
    if (!status_.ok()) {
      return false;
    }
    if (record->type == RecordType::kEnd) {
      ended_ = true;
      if (record->count != requests_) {
        status_ = Status::Corruption("recording holds " +
                                     std::to_string(requests_) +
                                     " requests, its end record says " +
                                     std::to_string(record->count));
      }
      return false;
    }
    requests_ += IsStep(record->type) ? record->count : 1;
    return true;
  }
  return false;
}

Status RecordingReader::Decode(Slice* input, Record* record) {
  if (input->empty()) {
    return Status::Corruption("empty record");
  }
  const uint8_t type = static_cast<uint8_t>((*input)[0]);
  input->remove_prefix(1);
  if (type < static_cast<uint8_t>(RecordType::kPut) ||
      type > static_cast<uint8_t>(RecordType::kEnd)) {
    return Status::Corruption("unknown record type", std::to_string(type));
  }
  record->type = static_cast<RecordType>(type);
  record->column_family = 0;
  record->iterator = 0;
  record->count = 0;
  record->value_size = 0;
  record->flags = 0;
  record->found = false;
  record->key.clear();
  record->value.clear();
  record->keys.clear();
  record->column_families.clear();
  record->founds.clear();

  Slice key;
  Slice value;
  bool ok = GetVarint64(input, &record->micros);
  switch (record->type) {
    case RecordType::kPut:
    case RecordType::kMerge:
      ok = ok && GetVarint32(input, &record->column_family) &&
           GetLengthPrefixedSlice(input, &key);
      if (record_values_) {
        ok = ok && GetLengthPrefixedSlice(input, &value);
        record->value_size = value.size();
      } else {
        ok = ok && GetVarint64(input, &record->value_size);
      }
      break;
    case RecordType::kDelete:
    case RecordType::kSingleDelete:
      ok = ok && GetVarint32(input, &record->column_family) &&
           GetLengthPrefixedSlice(input, &key);
      break;
    case RecordType::kDeleteRange:
      ok = ok && GetVarint32(input, &record->column_family) &&
           GetLengthPrefixedSlice(input, &key) &&
           GetLengthPrefixedSlice(input, &value);
      break;
    case RecordType::kWrite:
      ok = ok && GetLengthPrefixedSlice(input, &key);
      break;
    case RecordType::kGet:
      ok = ok && GetVarint32(input, &record->column_family) &&
           GetLengthPrefixedSlice(input, &key) && !input->empty();
      if (ok) {
        record->found = (*input)[0] != 0;
        input->remove_prefix(1);
        ok = GetVarint64(input, &record->value_size);
      }
      break;
    case RecordType::kMultiGet: {
      uint64_t num_keys = 0;
      ok = ok && GetVarint64(input, &num_keys) && num_keys <= input->size();
      for (uint64_t i = 0; ok && i < num_keys; ++i) {
        uint32_t cf = 0;
        Slice one;
        ok = GetVarint32(input, &cf) && GetLengthPrefixedSlice(input, &one) &&
             !input->empty();
        if (ok) {
          record->column_families.push_back(cf);
          record->keys.push_back(one.ToString());
          record->founds.push_back((*input)[0] != 0 ? 1 : 0);
          input->remove_prefix(1);
        }
      }
      break;
    }
    case RecordType::kIteratorNew:
      ok = ok && GetVarint64(input, &record->iterator) &&
           GetVarint32(input, &record->column_family) && !input->empty();
      if (ok) {
        record->flags = static_cast<uint8_t>((*input)[0]);
        input->remove_prefix(1);
      }
      if (ok && (record->flags & IteratorFlags::kLowerBound)) {
        ok = GetLengthPrefixedSlice(input, &key);
      }
      if (ok && (record->flags & IteratorFlags::kUpperBound)) {
        ok = GetLengthPrefixedSlice(input, &value);
      }
      break;
    case RecordType::kSeek:
    case RecordType::kSeekForPrev:
      ok = ok && GetVarint64(input, &record->iterator) &&
           GetLengthPrefixedSlice(input, &key);
      break;
    case RecordType::kSeekToFirst:
    case RecordType::kSeekToLast:
    case RecordType::kIteratorDelete:
      ok = ok && GetVarint64(input, &record->iterator);
      break;
    case RecordType::kNext:
    case RecordType::kPrev:
      ok = ok && GetVarint64(input, &record->iterator) &&
           GetVarint64(input, &record->count);
      break;
    case RecordType::kEnd:
      ok = ok && GetVarint64(input, &record->count);
      break;
  }
  if (!ok) {
    return Status::Corruption("truncated record",
                              RecordTypeName(record->type));
  }
  record->key.assign(key.data(), key.size());
  record->value.assign(value.data(), value.size());
  return Status::OK();
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
