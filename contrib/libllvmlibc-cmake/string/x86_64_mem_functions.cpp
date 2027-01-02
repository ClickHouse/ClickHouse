// x86_64 `memcpy`/`memmove`/`memset` with runtime AVX-512 dispatch.
//
// The binary baseline is x86-64-v3 (raising it to v4 costs 2-4x elsewhere — see
// PR #97452), so the AVX-512 variants are v4-attributed clones selected at
// runtime by a constructor that runs cpuid. `memcpy` and `memset` compare the
// size with a threshold it sets, `memmove` checks the CPU level it stores, and
// each tail-calls the clone or the baseline directly: an indirect call would be
// checked by CFI and go through its jump table. Calls before the constructor
// take the baseline. `musttail` makes LLVM tail-call from the v3 function into
// the v4 clone, and `used` keeps it from specializing the tiers for the sizes
// it sees at the calls.

#include "src/__support/common.h"
#include "src/__support/macros/config.h"
#include "src/__support/macros/null_check.h"
#include "src/string/memcpy.h"
#include "src/string/memmove.h"
#include "src/string/memset.h"
#include "src/string/memory_utils/inline_memmove.h" // is_disjoint
#include "src/string/memory_utils/op_builtin.h"
#include "src/string/memory_utils/op_generic.h"
#include "src/string/memory_utils/op_x86.h"
#include "src/string/memory_utils/utils.h"
// Upstream baseline (non-AVX-512) building blocks.
#include "src/string/memory_utils/x86_64/inline_memcpy.h"
#include "src/string/memory_utils/x86_64/inline_memmove.h"
#include "src/string/memory_utils/x86_64/inline_memset.h"

#include "x86_cpu_dispatch.h"

#include <stddef.h>
#include <stdint.h>

namespace LIBC_NAMESPACE_DECL {

// Sizes above these take the AVX-512 tier; SIZE_MAX disables it. `memset` takes
// it for every non-empty size: its masked store handles up to 64 bytes.
static size_t memcpy_avx512_above = SIZE_MAX;
static size_t memset_avx512_above = SIZE_MAX;

__attribute__((constructor(101))) static void init_avx512_thresholds() {
  if (detect_cpu_level() != CPU_AVX512)
    return;
  __atomic_store_n(&memcpy_avx512_above, 63, __ATOMIC_RELAXED);
  __atomic_store_n(&memset_avx512_above, 0, __ATOMIC_RELAXED);
}

// ============================================================================
// memcpy
// ============================================================================

// AVX-512 (ZMM): 64-byte head-tail tiers up to 512 bytes, then a
// 64-byte-aligned 256-byte-per-iteration main loop (align DST, like glibc).
CH_AVX512_CLONE __attribute__((used)) static void *
memcpy_ge64_avx512(void *__restrict dst_v, const void *__restrict src_v,
                   size_t count) {
  void *const ret = dst_v;
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  CPtr src = reinterpret_cast<CPtr>(src_v);
  if (count <= 128) {
    builtin::Memcpy<64>::head_tail(dst, src, count);
    return ret;
  }
  if (count <= 256) {
    builtin::Memcpy<128>::head_tail(dst, src, count);
    return ret;
  }
  if (count < 512) {
    builtin::Memcpy<256>::head_tail(dst, src, count);
    return ret;
  }
  builtin::Memcpy<64>::block(dst, src);
  align_to_next_boundary<64, Arg::Dst>(dst, src, count);
  builtin::Memcpy<256>::loop_and_tail(dst, src, count);
  return ret;
}

// Baseline: upstream YMM (or SSE2) implementation.
CH_NO_SSP __attribute__((noinline, used)) static void *
memcpy_ge64_baseline(void *__restrict dst_v, const void *__restrict src_v,
                     size_t count) {
  void *const ret = dst_v;
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  CPtr src = reinterpret_cast<CPtr>(src_v);
  if constexpr (x86::K_AVX)
    inline_memcpy_x86_avx_ge64(dst, src, count);
  else
    inline_memcpy_x86_sse2_ge64(dst, src, count);
  return ret;
}

// The >=64 B check comes first: calls reaching the libc symbol are dominated by
// runtime-sized bulk copies (compilers inline small fixed-size memcpy).
CH_NO_SSP LLVM_LIBC_FUNCTION(void *, memcpy,
                             (void *__restrict dst_v,
                              const void *__restrict src_v, size_t count)) {
  if (count) {
    LIBC_CRASH_ON_NULLPTR(dst_v);
    LIBC_CRASH_ON_NULLPTR(src_v);
  }
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  CPtr src = reinterpret_cast<CPtr>(src_v);
  if (count > __atomic_load_n(&memcpy_avx512_above, __ATOMIC_RELAXED))
    [[clang::musttail]] return memcpy_ge64_avx512(dst_v, src_v, count);
  if (count >= 64)
    [[clang::musttail]] return memcpy_ge64_baseline(dst_v, src_v, count);
  if (count == 0)
    return dst_v;
  if (count == 1) {
    builtin::Memcpy<1>::block(dst, src);
    return dst_v;
  }
  if (count == 2) {
    builtin::Memcpy<2>::block(dst, src);
    return dst_v;
  }
  if (count == 3) {
    builtin::Memcpy<3>::block(dst, src);
    return dst_v;
  }
  if (count == 4) {
    builtin::Memcpy<4>::block(dst, src);
    return dst_v;
  }
  if (count < 8) {
    builtin::Memcpy<4>::head_tail(dst, src, count);
    return dst_v;
  }
  if (count < 16) {
    builtin::Memcpy<8>::head_tail(dst, src, count);
    return dst_v;
  }
  if (count < 32) {
    builtin::Memcpy<16>::head_tail(dst, src, count);
    return dst_v;
  }
  builtin::Memcpy<32>::head_tail(dst, src, count);
  return dst_v;
}

// ============================================================================
// memset
// ============================================================================

// Baseline: upstream 32-byte-aligned YMM loop.
CH_NO_SSP __attribute__((noinline, used)) static void *
memset_gt128_baseline(void *dst_v, int value_v, size_t count) {
  void *const ret = dst_v;
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  const uint8_t value = static_cast<uint8_t>(value_v);
  generic::Memset<uint256_t>::block(dst, value);
  align_to_next_boundary<32>(dst, count);
  generic::Memset<uint256_t>::loop_and_tail(dst, value, count);
  return ret;
}

// Sizes up to 128 bytes: a tree of size checks before the head-tail stores,
// instead of a chain of `count == 1`, `count == 2`, ... tests.
__attribute__((always_inline)) LIBC_INLINE void
memset_le128(Ptr dst, uint8_t value, size_t count) {
  if (count <= 16) {
    if (count >= 4) {
      if (count >= 8)
        generic::Memset<uint64_t>::head_tail(dst, value, count);
      else
        generic::Memset<uint32_t>::head_tail(dst, value, count);
      return;
    }
    if (count >= 2) {
      generic::Memset<uint16_t>::head_tail(dst, value, count);
      return;
    }
    if (count)
      generic::Memset<uint8_t>::block(dst, value);
    return;
  }
  if (count <= 64) {
    if (count <= 32)
      generic::Memset<generic_v128>::head_tail(dst, value, count);
    else
      generic::Memset<generic_v256>::head_tail(dst, value, count);
    return;
  }
  if (count <= 128) {
    generic::Memset<generic_v512>::head_tail(dst, value, count);
    return;
  }
}

// AVX-512: up to 64 bytes, a single masked store, which writes nothing at or
// after dst + count, unless the store would reach into the next page, where a
// masked-off part costs a fault-suppression assist (the same as glibc's
// `__memset_avx512_unaligned_erms`); then the head-tail tree of the baseline.
CH_AVX512_CLONE __attribute__((used)) static void *
memset_avx512(void *dst_v, int value_v, size_t count) {
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  const uint8_t value = static_cast<uint8_t>(value_v);
  if (count <= 64) {
    if (__builtin_expect((reinterpret_cast<uintptr_t>(dst) & 4095) <= 4096 - 64, 1)) {
      using v64u8 = uint8_t __attribute__((ext_vector_type(64)));
      using v64b = bool __attribute__((ext_vector_type(64)));
      const uint64_t bits = count >= 64 ? ~uint64_t{0} : (uint64_t{1} << count) - 1;
      __builtin_masked_store(__builtin_bit_cast(v64b, bits), v64u8(value),
                             reinterpret_cast<uint8_t *>(dst));
      return dst_v;
    }
    memset_le128(dst, value, count);
    return dst_v;
  }
  if (count <= 128) {
    builtin::Memset<64>::head_tail(dst, value, count);
    return dst_v;
  }
  builtin::Memset<64>::block(dst, value);
  align_to_next_boundary<64>(dst, count);
  if (count <= 256) {
    builtin::Memset<64>::loop_and_tail(dst, value, count);
    return dst_v;
  }
  builtin::Memset<256>::loop_and_tail(dst, value, count);
  return dst_v;
}

CH_NO_SSP LLVM_LIBC_FUNCTION(void *, memset,
                             (void *dst_v, int value_v, size_t count)) {
  if (count)
    LIBC_CRASH_ON_NULLPTR(dst_v);
  // CPUs with AVX-512 take every non-empty memset to memset_avx512.
  if (count > __atomic_load_n(&memset_avx512_above, __ATOMIC_RELAXED))
    [[clang::musttail]] return memset_avx512(dst_v, value_v, count);
  if (__builtin_expect(count > 128, 0))
    [[clang::musttail]] return memset_gt128_baseline(dst_v, value_v, count);
  memset_le128(reinterpret_cast<Ptr>(dst_v), static_cast<uint8_t>(value_v), count);
  return dst_v;
}

// ============================================================================
// memmove
// ============================================================================

// AVX-512 overlapping move, aligning DST. The alignment type must be the
// smaller generic_v256: aligning with the 64-byte type can consume enough of
// count to leave the generic_v512 loop with count < SIZE and corrupt the tail.
CH_AVX512_CLONE __attribute__((used)) static void *
memmove_overlap_avx512(void *dst_v, const void *src_v, size_t count) {
  void *const ret = dst_v;
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  CPtr src = reinterpret_cast<CPtr>(src_v);
  if (dst < src) {
    generic::Memmove<generic_v256>::align_forward<Arg::Dst>(dst, src, count);
    generic::Memmove<generic_v512>::loop_and_tail_forward(dst, src, count);
  } else {
    generic::Memmove<generic_v256>::align_backward<Arg::Dst>(dst, src, count);
    generic::Memmove<generic_v512>::loop_and_tail_backward(dst, src, count);
  }
  return ret;
}

// Baseline: upstream YMM implementation.
CH_NO_SSP __attribute__((noinline, used)) static void *
memmove_overlap_baseline(void *dst_v, const void *src_v, size_t count) {
  void *const ret = dst_v;
  Ptr dst = reinterpret_cast<Ptr>(dst_v);
  CPtr src = reinterpret_cast<CPtr>(src_v);
  inline_memmove_follow_up_x86(dst, src, count);
  return ret;
}

CH_NO_SSP LLVM_LIBC_FUNCTION(void *, memmove,
                             (void *dst, const void *src, size_t count)) {
  if (count) {
    LIBC_CRASH_ON_NULLPTR(dst);
    LIBC_CRASH_ON_NULLPTR(src);
  }
  Ptr dst_p = reinterpret_cast<Ptr>(dst);
  CPtr src_p = reinterpret_cast<CPtr>(src);
  // Sizes up to 16 B fall through to a chain of checks, larger sizes take a
  // tree.
  if (__builtin_expect(count > 16, 0)) {
    if (count > 128) {
      // Disjoint buffers take the plain copy path (count > 128 satisfies its
      // >=64 B requirement).
      const bool avx512 =
          __atomic_load_n(&cpu_level_storage, __ATOMIC_RELAXED) == CPU_AVX512;
      if (is_disjoint(dst, src, count)) {
        if (avx512)
          [[clang::musttail]] return memcpy_ge64_avx512(dst, src, count);
        [[clang::musttail]] return memcpy_ge64_baseline(dst, src, count);
      }
      if (avx512)
        [[clang::musttail]] return memmove_overlap_avx512(dst, src, count);
      [[clang::musttail]] return memmove_overlap_baseline(dst, src, count);
    }
    // Sizes <= 128 B: overlap-safe head-tail tiers using native vector types
    // (the upstream cpp::array<v256, 2> temporaries spill; generic_v512 stays
    // in regs).
    if (count > 32) {
      if (count > 64)
        generic::Memmove<generic_v512>::head_tail(dst_p, src_p, count);
      else
        generic::Memmove<generic_v256>::head_tail(dst_p, src_p, count);
    } else {
      generic::Memmove<generic_v128>::head_tail(dst_p, src_p, count);
    }
    return dst;
  }
  if (count == 0)
    return dst;
  if (count == 1) {
    generic::Memmove<uint8_t>::block(dst_p, src_p);
    return dst;
  }
  if (count <= 4) {
    generic::Memmove<uint16_t>::head_tail(dst_p, src_p, count);
    return dst;
  }
  if (count <= 8) {
    generic::Memmove<uint32_t>::head_tail(dst_p, src_p, count);
    return dst;
  }
  generic::Memmove<uint64_t>::head_tail(dst_p, src_p, count);
  return dst;
}

} // namespace LIBC_NAMESPACE_DECL
