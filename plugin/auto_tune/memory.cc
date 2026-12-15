#include "plugin/auto_tune/memory.h"

#if defined(OS_LINUX)
#include <unistd.h>

#include <fstream>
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

uint64_t HeapBytes() {
#if defined(__GLIBC__) && \
    (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
  const struct mallinfo2 info = mallinfo2();
  return info.uordblks + info.hblkhd;
#elif defined(OS_MACOSX)
  malloc_statistics_t stats;
  malloc_zone_statistics(nullptr, &stats);
  return stats.size_in_use;
#else
  return 0;
#endif
}

void ReleaseFreeMemory() {
#if defined(__GLIBC__)
  malloc_trim(0);
#endif
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
