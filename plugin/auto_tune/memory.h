#pragma once

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// The memory the process holds now (its resident set); zero where unknown.
uint64_t ResidentBytes();

// The bytes the process's allocations hold (glibc's mallinfo2, macOS's
// malloc zones); zero where unknown. Unlike ResidentBytes, it leaves out
// memory the allocator keeps after it was freed.
uint64_t HeapBytes();

// Returns heap memory the process freed to the system, where the allocator
// can (glibc's malloc_trim); elsewhere does nothing.
void ReleaseFreeMemory();

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
