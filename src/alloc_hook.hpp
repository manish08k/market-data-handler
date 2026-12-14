// alloc_hook.hpp - interposes malloc/calloc/realloc/memalign in THIS executable so the benchmark can PROVE
// the hot path performs zero heap allocations (operator new -> malloc is counted too).
#pragma once
#include <cstdlib>
#include <cstddef>
namespace fh { inline unsigned long long g_alloc_calls = 0; inline constexpr bool g_alloc_counting =
#if defined(__GLIBC__) && !defined(FH_PORTABLE)
  true; }
#include <malloc.h>
extern "C" { void* __libc_malloc(size_t); void* __libc_calloc(size_t, size_t); void* __libc_realloc(void*, size_t); void __libc_free(void*); void* __libc_memalign(size_t, size_t); }
extern "C" {
void* malloc(size_t n) noexcept { ++fh::g_alloc_calls; return __libc_malloc(n); }
void* calloc(size_t a, size_t b) noexcept { ++fh::g_alloc_calls; return __libc_calloc(a, b); }
void* realloc(void* p, size_t n) noexcept { ++fh::g_alloc_calls; return __libc_realloc(p, n); }
void* memalign(size_t al, size_t n) noexcept { ++fh::g_alloc_calls; return __libc_memalign(al, n); }
void* aligned_alloc(size_t al, size_t n) noexcept { ++fh::g_alloc_calls; return __libc_memalign(al, n); }
int posix_memalign(void** r, size_t al, size_t n) noexcept { ++fh::g_alloc_calls; *r = __libc_memalign(al, n); return *r ? 0 : 12; }
void free(void* p) noexcept { __libc_free(p); }
}
#else
  false; }   // allocation counting needs glibc; not available on this platform
#endif
