// Exported x86_64 `memcmp` and `bcmp`: see x86_64_cmp_impl.h. Included from
// mem_functions.cpp, which makes the symbols weak. The tier is selected by a
// branch on the CPU level that the constructor in x86_64_mem_functions.cpp
// detects: AVX-512 where the CPU has it, otherwise the AVX2 tier in the
// x86-64-v3 build. The compat build (SSE2 baseline) also takes the AVX2 tier
// on CPUs with AVX2, and the SSE2 tier on the others and before the
// constructor runs.

#include "src/__support/common.h"
#include "src/__support/macros/config.h"
#include "src/__support/macros/null_check.h"
#include "src/string/memcmp.h"
#include "src/strings/bcmp.h"

#include "x86_64_cmp_impl.h"
#include "x86_cpu_dispatch.h"

namespace LIBC_NAMESPACE_DECL {

#define CH_CMP_ATTRS                                                           \
  __attribute__((no_stack_protector,                                           \
                 no_sanitize("address", "hwaddress", "memory", "thread")))

CH_CMP_ATTRS LLVM_LIBC_FUNCTION(int, memcmp,
                                (const void *lhs, const void *rhs,
                                 size_t count)) {
  if (count) {
    LIBC_CRASH_ON_NULLPTR(lhs);
    LIBC_CRASH_ON_NULLPTR(rhs);
  }
  const uint32_t level = __atomic_load_n(&cpu_level_storage, __ATOMIC_RELAXED);
  if (level == CPU_AVX512)
    [[clang::musttail]] return ch_x86_cmp::memcmp_avx512(lhs, rhs, count);
#if defined(__AVX2__)
  return ch_x86_cmp::memcmp_avx2(lhs, rhs, count);
#else
  if (level == CPU_AVX2)
    [[clang::musttail]] return ch_x86_cmp::memcmp_avx2_outlined(lhs, rhs, count);
  [[clang::musttail]] return ch_x86_cmp::memcmp_sse2(lhs, rhs, count);
#endif
}

CH_CMP_ATTRS LLVM_LIBC_FUNCTION(int, bcmp,
                                (const void *lhs, const void *rhs,
                                 size_t count)) {
  if (count) {
    LIBC_CRASH_ON_NULLPTR(lhs);
    LIBC_CRASH_ON_NULLPTR(rhs);
  }
  const uint32_t level = __atomic_load_n(&cpu_level_storage, __ATOMIC_RELAXED);
  if (level == CPU_AVX512)
    [[clang::musttail]] return ch_x86_cmp::bcmp_avx512(lhs, rhs, count);
#if defined(__AVX2__)
  return ch_x86_cmp::bcmp_avx2(lhs, rhs, count);
#else
  if (level == CPU_AVX2)
    [[clang::musttail]] return ch_x86_cmp::bcmp_avx2_outlined(lhs, rhs, count);
  [[clang::musttail]] return ch_x86_cmp::bcmp_sse2(lhs, rhs, count);
#endif
}

#undef CH_CMP_ATTRS

} // namespace LIBC_NAMESPACE_DECL
