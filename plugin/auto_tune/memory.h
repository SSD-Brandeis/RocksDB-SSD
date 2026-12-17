#pragma once

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// The memory the process holds now (its resident set); zero where unknown.
uint64_t ResidentBytes();

// What the process holds now and where it comes from; zero where unknown.
struct ProcessMemory {
  uint64_t resident_bytes = 0;
  // The resident set's anonymous pages (heap, thread stacks, anonymous maps)
  // and file-backed pages (Linux only).
  uint64_t anonymous_bytes = 0;
  uint64_t file_bytes = 0;
  // Bytes the process's allocations hold, and freed bytes the allocator keeps
  // (glibc's mallinfo2 over all arenas, macOS's malloc zones).
  uint64_t heap_bytes = 0;
  uint64_t heap_free_bytes = 0;
  uint64_t threads = 0;
};

ProcessMemory ReadProcessMemory();

// Returns heap memory the process freed to the system, where the allocator
// can (glibc's malloc_trim); elsewhere does nothing.
void ReleaseFreeMemory();

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
