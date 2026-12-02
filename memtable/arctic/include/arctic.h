#include <cstddef>
#include <cstdint>

#ifndef ARCTIC_H
#define ARCTIC_H

extern "C" void* arctic_new();

extern "C" void arctic_destroy(void* map);

extern "C" bool arctic_insert(const void* map, const char* kbuf, std::size_t klen,
                              const char* handle);

extern "C" bool arctic_contains(const void* map, const char* kbuf,
                                std::size_t klen);

extern "C" int64_t arctic_memory(const void* map);

extern "C" void arctic_get(const void* map, const char* kbuf, std::size_t klen,
                           void* arg, bool (*callback)(void*, const char*));

extern "C" void* arctic_iter(const void* map);

extern "C" void arctic_iter_destroy(void* iter);

extern "C" const char* arctic_iter_seek(void* iter, const char* kbuf,
                                        std::size_t klen);

extern "C" const char* arctic_iter_seek_for_prev(void* iter, const char* kbuf,
                                                 std::size_t klen);

extern "C" const char* arctic_iter_first(void* iter);

extern "C" const char* arctic_iter_last(void* iter);

extern "C" const char* arctic_iter_next(void* iter);

#endif
