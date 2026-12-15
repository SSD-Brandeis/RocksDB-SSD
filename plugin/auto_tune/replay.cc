#include "plugin/auto_tune/replay.h"

#include <memory>
#include <unordered_map>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

using Clock = std::chrono::steady_clock;

constexpr uint64_t kCheckEvery = 256;

// Values recorded by length only are cut from this buffer, at an offset
// taken from the key so the same key always gets the same value.
const std::string& Filler() {
  static const std::string filler = [] {
    std::string text(1 << 20, 'a');
    uint64_t state = 0x9e3779b97f4a7c15ull;
    for (char& c : text) {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      c = static_cast<char>('a' + state % 26);
    }
    return text;
  }();
  return filler;
}

void FillValue(const Slice& key, uint64_t size, std::string* value) {
  const std::string& filler = Filler();
  value->clear();
  uint64_t hash = 1469598103934665603ull;
  for (size_t i = 0; i < key.size(); ++i) {
    hash = (hash ^ static_cast<unsigned char>(key[i])) * 1099511628211ull;
  }
  size_t offset = static_cast<size_t>(hash % filler.size());
  while (value->size() < size) {
    const size_t take = static_cast<size_t>(
        std::min<uint64_t>(size - value->size(), filler.size() - offset));
    value->append(filler, offset, take);
    offset = 0;
  }
}

struct OpenIterator {
  std::unique_ptr<Iterator> iterator;
  std::string lower;
  std::string upper;
  Slice lower_slice;
  Slice upper_slice;
};

class Replayer {
 public:
  Replayer(DB* db, const ReplayOptions& options, ReplayResult* result)
      : db_(db), options_(options), result_(result) {}

  Status Run(RecordingReader* reader) {
    const Clock::time_point start = Clock::now();
    const Clock::time_point deadline = options_.limit.count() > 0
                                           ? start + options_.limit
                                           : Clock::time_point::max();
    Record record;
    Status s;
    uint64_t next_check = 0;
    while (reader->Next(&record)) {
      if (result_->requests >= next_check) {
        next_check = result_->requests + kCheckEvery;
        if (options_.cancel != nullptr && options_.cancel->load()) {
          result_->cancelled = true;
          break;
        }
        if (Clock::now() >= deadline || Stopped()) {
          result_->truncated = true;
          break;
        }
      }
      if (options_.time_kinds) {
        const Clock::time_point before = Clock::now();
        s = Apply(record, reader->record_values());
        *KindNanos(record.type) += static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                Clock::now() - before)
                .count());
      } else {
        s = Apply(record, reader->record_values());
      }
      if (!s.ok()) {
        if (Stopped()) {
          result_->truncated = true;
          s = Status::OK();
        }
        break;
      }
    }
    iterators_.clear();
    result_->nanos = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                             start)
            .count());
    if (s.ok() && !result_->truncated && !result_->cancelled) {
      s = reader->status();
    }
    return s;
  }

 private:
  bool Stopped() const {
    return options_.stop != nullptr && options_.stop->load();
  }

  Status Family(uint32_t id) const {
    return id == 0 ? Status::OK()
                   : Status::NotSupported(
                         "replay supports only the default column family");
  }

  uint64_t* KindNanos(RecordType type) {
    switch (type) {
      case RecordType::kGet:
      case RecordType::kMultiGet:
        return &result_->read_nanos;
      case RecordType::kIteratorNew:
      case RecordType::kSeek:
      case RecordType::kSeekForPrev:
      case RecordType::kSeekToFirst:
      case RecordType::kSeekToLast:
      case RecordType::kNext:
      case RecordType::kPrev:
      case RecordType::kIteratorDelete:
        return &result_->scan_nanos;
      default:
        return &result_->write_nanos;
    }
  }

  Status Apply(const Record& record, bool record_values) {
    switch (record.type) {
      case RecordType::kPut:
      case RecordType::kMerge: {
        Status s = Family(record.column_family);
        if (!s.ok()) {
          return s;
        }
        Slice value(record.value);
        if (!record_values) {
          FillValue(record.key, record.value_size, &filler_);
          value = Slice(filler_);
        }
        s = record.type == RecordType::kPut
                ? db_->Put(write_, record.key, value)
                : db_->Merge(write_, db_->DefaultColumnFamily(), record.key,
                             value);
        Count(1);
        return s;
      }
      case RecordType::kDelete:
      case RecordType::kSingleDelete: {
        Status s = Family(record.column_family);
        if (s.ok()) {
          s = record.type == RecordType::kDelete
                  ? db_->Delete(write_, record.key)
                  : db_->SingleDelete(write_, record.key);
        }
        Count(1);
        return s;
      }
      case RecordType::kDeleteRange: {
        Status s = Family(record.column_family);
        if (s.ok()) {
          s = db_->DeleteRange(write_, db_->DefaultColumnFamily(), record.key,
                               record.value);
        }
        Count(1);
        return s;
      }
      case RecordType::kWrite: {
        WriteBatch batch(record.key);
        ++result_->requests;
        result_->operations += batch.Count();
        return db_->Write(write_, &batch);
      }
      case RecordType::kGet: {
        Status s = Family(record.column_family);
        if (!s.ok()) {
          return s;
        }
        value_.Reset();
        s = db_->Get(read_, db_->DefaultColumnFamily(), record.key, &value_);
        Count(1);
        if (!s.ok() && !s.IsNotFound()) {
          return s;
        }
        if (s.ok() != record.found) {
          ++result_->mismatches;
        }
        return Status::OK();
      }
      case RecordType::kMultiGet: {
        const size_t n = record.keys.size();
        std::vector<Slice> keys(record.keys.begin(), record.keys.end());
        std::vector<PinnableSlice> values(n);
        std::vector<Status> statuses(n);
        for (uint32_t cf : record.column_families) {
          Status s = Family(cf);
          if (!s.ok()) {
            return s;
          }
        }
        db_->MultiGet(read_, db_->DefaultColumnFamily(), n, keys.data(),
                      values.data(), statuses.data());
        Count(1);
        for (size_t i = 0; i < n; ++i) {
          if (!statuses[i].ok() && !statuses[i].IsNotFound()) {
            return statuses[i];
          }
          if (statuses[i].ok() != (record.founds[i] != 0)) {
            ++result_->mismatches;
          }
        }
        return Status::OK();
      }
      case RecordType::kIteratorNew:
        return NewIterator(record);
      case RecordType::kIteratorDelete:
        iterators_.erase(record.iterator);
        Count(1);
        return Status::OK();
      case RecordType::kSeek:
      case RecordType::kSeekForPrev:
      case RecordType::kSeekToFirst:
      case RecordType::kSeekToLast:
      case RecordType::kNext:
      case RecordType::kPrev:
        return Move(record);
      case RecordType::kEnd:
        break;
    }
    return Status::Corruption("unexpected record",
                              RecordTypeName(record.type));
  }

  Status NewIterator(const Record& record) {
    Status s = Family(record.column_family);
    if (!s.ok()) {
      return s;
    }
    std::unique_ptr<OpenIterator> open(new OpenIterator());
    ReadOptions options;
    if (record.flags & IteratorFlags::kLowerBound) {
      open->lower = record.key;
      open->lower_slice = Slice(open->lower);
      options.iterate_lower_bound = &open->lower_slice;
    }
    if (record.flags & IteratorFlags::kUpperBound) {
      open->upper = record.value;
      open->upper_slice = Slice(open->upper);
      options.iterate_upper_bound = &open->upper_slice;
    }
    options.auto_prefix_mode = record.flags & IteratorFlags::kAutoPrefixMode;
    options.total_order_seek = record.flags & IteratorFlags::kTotalOrderSeek;
    options.prefix_same_as_start =
        record.flags & IteratorFlags::kPrefixSameAsStart;
    open->iterator.reset(db_->NewIterator(options));
    iterators_[record.iterator] = std::move(open);
    Count(1);
    return Status::OK();
  }

  Status Move(const Record& record) {
    const std::unordered_map<uint64_t, std::unique_ptr<OpenIterator>>::iterator
        found = iterators_.find(record.iterator);
    if (found == iterators_.end()) {
      return Status::Corruption("recording uses an iterator it did not open");
    }
    Iterator* it = found->second->iterator.get();
    switch (record.type) {
      case RecordType::kSeek:
        it->Seek(record.key);
        Count(1);
        break;
      case RecordType::kSeekForPrev:
        it->SeekForPrev(record.key);
        Count(1);
        break;
      case RecordType::kSeekToFirst:
        it->SeekToFirst();
        Count(1);
        break;
      case RecordType::kSeekToLast:
        it->SeekToLast();
        Count(1);
        break;
      default:
        for (uint64_t i = 0; i < record.count && it->Valid(); ++i) {
          if (record.type == RecordType::kNext) {
            it->Next();
          } else {
            it->Prev();
          }
        }
        Count(record.count);
        break;
    }
    return it->status();
  }

  void Count(uint64_t requests) {
    result_->requests += requests;
    result_->operations += requests;
  }

  DB* db_;
  const ReplayOptions& options_;
  ReplayResult* result_;
  WriteOptions write_;
  ReadOptions read_;
  PinnableSlice value_;
  std::string filler_;
  std::unordered_map<uint64_t, std::unique_ptr<OpenIterator>> iterators_;
};

}  // namespace

double ReplayResult::throughput() const {
  return nanos == 0 ? 0.0
                    : static_cast<double>(operations) * 1e9 /
                          static_cast<double>(nanos);
}

Status Replay(DB* db, RecordingReader* reader, const ReplayOptions& options,
              ReplayResult* result) {
  *result = ReplayResult();
  Replayer replayer(db, options, result);
  return replayer.Run(reader);
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
