#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

#include "plugin/auto_tune/recording.h"
#include "rocksdb/db.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

struct ReplayOptions {
  // Stop once the replay has run this long. Zero means no limit.
  std::chrono::nanoseconds limit{0};
  // Stop as soon as this becomes true. May be nullptr.
  const std::atomic<bool>* cancel = nullptr;
  // Stop as soon as this becomes true, as at the time limit; a request that
  // fails once it is true ends the replay without an error. May be nullptr.
  const std::atomic<bool>* stop = nullptr;
  // Time every request and add it to its kind (point reads, iterator calls,
  // writes). Costs two clock reads per request.
  bool time_kinds = false;
};

struct ReplayResult {
  // Requests replayed; every Next or Prev call counts as one.
  uint64_t requests = 0;
  // Requests, with every operation of a write batch counted.
  uint64_t operations = 0;
  uint64_t nanos = 0;
  // Gets and MultiGet keys whose outcome (found or not) differs from what the
  // application saw. Zero when the replay runs on an exact copy.
  uint64_t mismatches = 0;
  // With time_kinds: time in Get and MultiGet, in iterator calls (opening,
  // seeking, stepping, closing) and in writes.
  uint64_t read_nanos = 0;
  uint64_t scan_nanos = 0;
  uint64_t write_nanos = 0;
  bool truncated = false;
  bool cancelled = false;

  double throughput() const;
};

// Runs a recording against `db` on one thread, as fast as it can, in the
// recorded order. Values recorded only by length are written as filler of
// that length. Only the default column family is supported. Returns the
// first error of a write, of an iterator, or of reading the recording.
Status Replay(DB* db, RecordingReader* reader, const ReplayOptions& options,
              ReplayResult* result);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
