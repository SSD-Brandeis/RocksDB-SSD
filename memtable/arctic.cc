#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "arctic.h"

#include "db/memtable.h"
#include "memory/arena.h"
#include "rocksdb/memtablerep.h"
#include "util/coding.h"


namespace ROCKSDB_NAMESPACE {
namespace {

inline void PutEscaped(std::string* out, unsigned char c) {
  if (c < 2) {
    out->push_back(1);
    out->push_back(static_cast<char>(c + 2));
  } else {
    out->push_back(static_cast<char>(c));
  }
}

void EncodeInternalKey(const Slice& ikey, std::string* out) {
  out->clear();
  const size_t n = ikey.size() - 8;
  const unsigned char* p = reinterpret_cast<const unsigned char*>(ikey.data());
  for (size_t i = 0; i < n; ++i) {
    PutEscaped(out, p[i]);
  }
  out->push_back(1);
  out->push_back(1);
  const uint64_t inverted = ~DecodeFixed64(ikey.data() + n);
  for (int shift = 56; shift >= 0; shift -= 8) {
    PutEscaped(out, static_cast<unsigned char>(inverted >> shift));
  }
}

thread_local std::string tls_key;

class ArcticRep : public MemTableRep {
 public:
  explicit ArcticRep(Allocator* allocator)
      : MemTableRep(allocator), map_(arctic_new()) {}

  ~ArcticRep() override { arctic_destroy(map_); }

  void Insert(KeyHandle handle) override { InsertKey(handle); }

  bool InsertKey(KeyHandle handle) override {
    const char* entry = static_cast<const char*>(handle);
    EncodeInternalKey(GetLengthPrefixedSlice(entry), &tls_key);
    return arctic_insert(map_, tls_key.data(), tls_key.size(), entry);
  }

  void InsertConcurrently(KeyHandle handle) override { InsertKey(handle); }

  bool InsertKeyConcurrently(KeyHandle handle) override {
    return InsertKey(handle);
  }

  bool Contains(const char* key) const override {
    std::string k;
    EncodeInternalKey(GetLengthPrefixedSlice(key), &k);
    return arctic_contains(map_, k.data(), k.size());
  }

  size_t ApproximateMemoryUsage() override {
    const int64_t bytes = arctic_memory(map_);
    return bytes > 0 ? static_cast<size_t>(bytes) : 0;
  }

  void Get(const LookupKey& k, void* callback_args,
           bool (*callback_func)(void* arg, const char* entry)) override {
    EncodeInternalKey(k.internal_key(), &tls_key);
    arctic_get(map_, tls_key.data(), tls_key.size(), callback_args,
                   callback_func);
  }

  class Iterator : public MemTableRep::Iterator {
   public:
    explicit Iterator(const void* map) : cursor_(arctic_iter(map)) {}

    ~Iterator() override { arctic_iter_destroy(cursor_); }

    bool Valid() const override { return current_ != nullptr; }

    const char* key() const override { return current_; }

    void Next() override {
      if (!forward_) {
        Reposition(true);
      }
      current_ = arctic_iter_next(cursor_);
    }

    void Prev() override {
      if (forward_) {
        Reposition(false);
      }
      current_ = arctic_iter_next(cursor_);
    }

    void Seek(const Slice& internal_key, const char* memtable_key) override {
      Encode(internal_key, memtable_key);
      forward_ = true;
      current_ = arctic_iter_seek(cursor_, key_.data(), key_.size());
    }

    void SeekForPrev(const Slice& internal_key,
                     const char* memtable_key) override {
      Encode(internal_key, memtable_key);
      forward_ = false;
      current_ = arctic_iter_seek_for_prev(cursor_, key_.data(), key_.size());
    }

    void SeekToFirst() override {
      forward_ = true;
      current_ = arctic_iter_first(cursor_);
    }

    void SeekToLast() override {
      forward_ = false;
      current_ = arctic_iter_last(cursor_);
    }

   private:
    void Encode(const Slice& internal_key, const char* memtable_key) {
      EncodeInternalKey(memtable_key != nullptr
                            ? GetLengthPrefixedSlice(memtable_key)
                            : internal_key,
                        &key_);
    }

    void Reposition(bool forward) {
      EncodeInternalKey(GetLengthPrefixedSlice(current_), &key_);
      forward_ = forward;
      if (forward) {
        arctic_iter_seek(cursor_, key_.data(), key_.size());
      } else {
        arctic_iter_seek_for_prev(cursor_, key_.data(), key_.size());
      }
    }

    void* cursor_;
    const char* current_ = nullptr;
    bool forward_ = true;
    std::string key_;
  };

  MemTableRep::Iterator* GetIterator(Arena* arena) override {
    if (arena != nullptr) {
      void* mem = arena->AllocateAligned(sizeof(Iterator));
      return new (mem) Iterator(map_);
    }
    return new Iterator(map_);
  }

 private:
  void* map_;
};


}  // namespace

MemTableRep* ArcticRepFactory::CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                               Allocator* allocator, const SliceTransform*,
                               Logger*) {
  const auto* mcmp = dynamic_cast<const MemTable::KeyComparator*>(&cmp);
  if (mcmp == nullptr ||
      strcmp(mcmp->comparator.user_comparator()->Name(),
             BytewiseComparator()->Name()) != 0) {
    fprintf(stderr,
            "ArcticRepFactory supports only the bytewise comparator\n");
    abort();
  }
  return new ArcticRep(allocator);
}

}  // namespace ROCKSDB_NAMESPACE
