#include "plugin/auto_tune/memory.h"

#if defined(OS_LINUX)
#include <unistd.h>

#include <fstream>
#include <sstream>
#include <string>
#endif
#if defined(OS_MACOSX)
#include <mach/mach.h>
#include <malloc/malloc.h>
#endif
#if defined(__GLIBC__)
#include <malloc.h>
#endif

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

uint64_t ResidentBytes() {
#if defined(OS_LINUX)
  uint64_t size = 0;
  uint64_t resident = 0;
  std::ifstream statm("/proc/self/statm");
  if (!(statm >> size >> resident)) {
    return 0;
  }
  const long page = sysconf(_SC_PAGESIZE);
  return page > 0 ? resident * static_cast<uint64_t>(page) : 0;
#elif defined(OS_MACOSX)
  mach_task_basic_info_data_t info;
  mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
  if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                reinterpret_cast<task_info_t>(&info), &count) != KERN_SUCCESS) {
    return 0;
  }
  return info.resident_size;
#else
  return 0;
#endif
}

namespace {

#if defined(OS_LINUX)
void ReadStatus(ProcessMemory* memory) {
  std::ifstream status("/proc/self/status");
  std::string line;
  while (std::getline(status, line)) {
    std::istringstream fields(line);
    std::string field;
    uint64_t value = 0;
    if (!(fields >> field >> value)) {
      continue;
    }
    if (field == "RssAnon:") {
      memory->anonymous_bytes = value << 10;
    } else if (field == "RssFile:") {
      memory->file_bytes = value << 10;
    } else if (field == "Threads:") {
      memory->threads = value;
    }
  }
}
#elif defined(OS_MACOSX)
uint64_t ThreadCount() {
  thread_act_array_t threads = nullptr;
  mach_msg_type_number_t count = 0;
  if (task_threads(mach_task_self(), &threads, &count) != KERN_SUCCESS) {
    return 0;
  }
  for (mach_msg_type_number_t i = 0; i < count; ++i) {
    mach_port_deallocate(mach_task_self(), threads[i]);
  }
  vm_deallocate(mach_task_self(), reinterpret_cast<vm_address_t>(threads),
                count * sizeof(thread_act_t));
  return count;
}
#endif

void ReadHeap(ProcessMemory* memory) {
#if defined(__GLIBC__) && \
    (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
  const struct mallinfo2 info = mallinfo2();
  memory->heap_bytes = info.uordblks + info.hblkhd;
  memory->heap_free_bytes = info.fordblks;
#elif defined(OS_MACOSX)
  malloc_statistics_t stats;
  malloc_zone_statistics(nullptr, &stats);
  memory->heap_bytes = stats.size_in_use;
  memory->heap_free_bytes = stats.size_allocated > stats.size_in_use
                                ? stats.size_allocated - stats.size_in_use
                                : 0;
#else
  (void)memory;
#endif
}

}  // namespace

ProcessMemory ReadProcessMemory() {
  ProcessMemory memory;
  memory.resident_bytes = ResidentBytes();
#if defined(OS_LINUX)
  ReadStatus(&memory);
#elif defined(OS_MACOSX)
  memory.threads = ThreadCount();
#endif
  ReadHeap(&memory);
  return memory;
}

void ReleaseFreeMemory() {
#if defined(__GLIBC__)
  malloc_trim(0);
#endif
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
