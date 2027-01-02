// Strong x86_64 `memchr` and `strlen`, overriding musl's generic C versions in
// the static link (musl ships x86_64 assembly only for memcpy/memmove/memset;
// LLVM-libc's are byte and word loops). glibc uses EVEX/AVX2 assembly for both,
// and the CSV parser showed musl's word-at-a-time `memchr` taking twice the
// samples.
//
// Two tiers from one body (str_functions_impl.h, instantiated by
// str_functions_tiers.h): the build's baseline (AVX2 at
// x86-64-v3, SSE2 in the compat build) and an AVX-512BW clone with 64-byte
// vectors and mask registers, selected at runtime by a branch on the CPU
// level, detected by a constructor; calls before it take the baseline. The
// 64-byte tier is what matches glibc's `__memchr_evex512` above 4 KiB; 32-byte
// vectors cap at 1.6x its time because of load width. Measured against glibc,
// musl, LLVM-libc, FreeBSD, bionic and StringZilla in libc-func-bench
// (2026-10-21, Zen 5).
//
// Not built under sanitizers: their interceptors define strong `memchr` /
// `strlen` and the wrapped libc versions carry the range checks. The unit test
// still exercises every tier there, through the uninstrumented, separately
// named copies in str_functions_test_candidates.cpp.

#if defined(__x86_64__)

// The build's baseline tier: AVX2 at x86-64-v3 and up, SSE2 in the compat build.
#if defined(__AVX2__)
#define CHSTR_AVX2_ATTR CH_NO_SSP
#define BASELINE(name) name##_avx2
#else
#define CHSTR_SSE2_ATTR CH_NO_SSP
#define BASELINE(name) name##_sse2
#endif
#include "str_functions_tiers.h"

namespace {

__attribute__((constructor(101))) void init_cpu_level() { detect_cpu_level(); }

CH_NO_SSP __attribute__((always_inline)) inline void *
memchr_dispatch(const void *s, int c, size_t n) noexcept {
  if (__atomic_load_n(&cpu_level_storage, __ATOMIC_RELAXED) == CPU_AVX512)
    return memchr_avx512(s, c, n);
  return BASELINE(memchr)(s, c, n);
}

CH_NO_SSP __attribute__((always_inline)) inline size_t
strlen_dispatch(const char *s) noexcept {
  if (__atomic_load_n(&cpu_level_storage, __ATOMIC_RELAXED) == CPU_AVX512)
    return strlen_avx512(s);
  return BASELINE(strlen)(s);
}

} // namespace

extern "C" CH_NO_SSP void *memchr(const void *s, int c, size_t n) noexcept {
  return memchr_dispatch(s, c, n);
}

extern "C" CH_NO_SSP size_t strlen(const char *s) noexcept {
  return strlen_dispatch(s);
}

#endif // __x86_64__
