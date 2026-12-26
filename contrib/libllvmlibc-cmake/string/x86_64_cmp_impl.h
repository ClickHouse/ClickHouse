// x86_64 `memcmp` and `bcmp` for the AVX2 baseline (x86-64-v3), shared by the
// exported functions in x86_64_cmp_functions.cpp and the copies the unit tests
// call (str_functions_test_candidates.cpp).
//
// LLVM-libc's versions test the size against 1, 2, ..., 8 one at a time and then
// compare 16-byte halves with a branch per block. On random sizes that is a long
// chain of hard-to-predict branches: in libcBench (2026-12-22) they took 1.6-1.9x
// glibc's `__memcmp_evex_movbe` on the Google fleet distributions, on Zen 5 and on
// Granite Rapids, and 2x on fixed sizes from 256 bytes up.
//
// Sizes 1..32 take one 32-byte compare when neither buffer is within 32 bytes of the
// end of a page (the bytes past `count` are read but masked out of the result, and a
// load that does not cross a page cannot fault), then a branch on the mask. Larger
// sizes compare 32-byte vectors head and tail, and above 128 bytes a loop does four
// vectors per iteration and finishes with the last 128 bytes, overlapping.
//
// Over-reading is invisible to the program, but not to the sanitizers, so the
// functions are not instrumented. Under ASan, TSan and MSan the interceptors define
// strong `memcmp` and `bcmp`, so these weak definitions are not used there anyway.

#pragma once

#include <stddef.h>
#include <stdint.h>

// Every function names its target, so that the header also builds for the SSE2
// baseline of the compat build, which selects the tiers at runtime. The AVX2
// tier asks for AVX2 alone, which is all that `detect_cpu_level` checks before
// selecting it; in the x86-64-v3 build it is inlined and gets BMI2 and MOVBE
// from the baseline. Not instrumented: the 32-byte compares read past `count`
// (see above).
#define CHCMP_ATTRS(...)                                                       \
  __attribute__((target(__VA_ARGS__), no_stack_protector,                      \
                 no_sanitize("address", "hwaddress", "memory", "thread")))
#define CHCMP_AVX2 CHCMP_ATTRS("avx2,tune=haswell")
#define CHCMP_INLINE inline __attribute__((always_inline)) CHCMP_AVX2
#define CHCMP_ENTRY static CHCMP_INLINE
// The SSE2 tier and the scalar and 16-byte helpers that every tier shares take
// the baseline of the translation unit.
#define CHCMP_BASE                                                             \
  __attribute__((no_stack_protector,                                           \
                 no_sanitize("address", "hwaddress", "memory", "thread")))
#define CHCMP_BASE_INLINE inline __attribute__((always_inline)) CHCMP_BASE

namespace ch_x86_cmp {

using v32 = uint8_t __attribute__((vector_size(32), aligned(1)));
using v16 = uint8_t __attribute__((vector_size(16), aligned(1)));
using b32 = bool __attribute__((ext_vector_type(32)));
using b16 = bool __attribute__((ext_vector_type(16)));
// `__builtin_masked_load` takes and returns ext_vector_type vectors.
using e32 = uint8_t __attribute__((ext_vector_type(32)));

constexpr uintptr_t kPageSize = 4096;

// Scalars and 16-byte vectors.
template <typename T> CHCMP_BASE_INLINE T load(const uint8_t * p) {
  T v;
  __builtin_memcpy(&v, p, sizeof(T));
  return v;
}

// Bit i is set where the i-th bytes differ.
CHCMP_BASE_INLINE uint32_t ne_mask(v16 a, v16 b) {
  return __builtin_bit_cast(uint16_t, __builtin_convertvector(a != b, b16));
}
CHCMP_BASE_INLINE uint32_t ne_mask16_at(const uint8_t * p1, const uint8_t * p2, size_t offset) {
  return ne_mask(load<v16>(p1 + offset), load<v16>(p2 + offset));
}
CHCMP_BASE_INLINE bool any(v16 x) {
  return ne_mask(x, v16{}) != 0;
}
CHCMP_BASE_INLINE v16 diff16_at(const uint8_t * p1, const uint8_t * p2, size_t offset) {
  return load<v16>(p1 + offset) ^ load<v16>(p2 + offset);
}

// 32-byte vectors, for the AVX2 and AVX-512 tiers.
CHCMP_INLINE v32 load32(const uint8_t * p) {
  v32 v;
  __builtin_memcpy(&v, p, sizeof(v));
  return v;
}
CHCMP_INLINE uint32_t ne_mask(v32 a, v32 b) {
  return __builtin_bit_cast(uint32_t, __builtin_convertvector(a != b, b32));
}
CHCMP_INLINE uint32_t ne_mask_at(const uint8_t * p1, const uint8_t * p2, size_t offset) {
  return ne_mask(load32(p1 + offset), load32(p2 + offset));
}
CHCMP_INLINE bool any(v32 x) {
  return ne_mask(x, v32{}) != 0;
}
CHCMP_INLINE v32 diff_at(const uint8_t * p1, const uint8_t * p2, size_t offset) {
  return load32(p1 + offset) ^ load32(p2 + offset);
}

// Whether a `width`-byte load at p1 or at p2 reaches the next page: exactly when
// bit 12 of the address changes over the load. Testing each pointer exactly keeps
// the slow path at 1.5% of random offsets for 32 bytes; or-ing the page offsets
// would take it for 13%.
template <size_t width>
CHCMP_BASE_INLINE bool may_cross_page(const uint8_t * p1, const uint8_t * p2) {
  const uintptr_t a = reinterpret_cast<uintptr_t>(p1);
  const uintptr_t b = reinterpret_cast<uintptr_t>(p2);
  return (((a ^ (a + width - 1)) | (b ^ (b + width - 1))) & kPageSize) != 0;
}

// The low `count` bits, for 1 <= count <= 32.
CHCMP_BASE_INLINE uint32_t low_bits(size_t count) {
  return ~uint32_t{0} >> (32 - count);
}

// Bit i is set where the i-th bytes differ, for i < count <= 32; reads nothing
// at or after p + count. Lowered to masked loads where AVX-512BW/VL is enabled.
CHCMP_INLINE uint32_t masked_ne_mask(const uint8_t * p1, const uint8_t * p2, size_t count) {
  const auto bits = static_cast<uint32_t>((uint64_t{1} << count) - 1);
  const b32 mask = __builtin_bit_cast(b32, bits);
  const e32 a = __builtin_masked_load(mask, p1, e32{});
  const e32 b = __builtin_masked_load(mask, p2, e32{});
  return __builtin_bit_cast(uint32_t, __builtin_convertvector(a != b, b32));
}

CHCMP_BASE_INLINE int byte_diff(const uint8_t * p1, const uint8_t * p2, size_t i) {
  return static_cast<int>(p1[i]) - static_cast<int>(p2[i]);
}

CHCMP_BASE_INLINE int cmp_u64(uint64_t a, uint64_t b) {
  return static_cast<int>(a > b) - static_cast<int>(a < b);
}

// memcmp of 1..32 bytes near a page end, without reading past the buffers.
__attribute__((noinline)) CHCMP_BASE static int
memcmp_le32_page_cross(const uint8_t * p1, const uint8_t * p2, size_t count) {
  if (count >= 16) {
    if (uint32_t m = ne_mask(load<v16>(p1), load<v16>(p2)))
      return byte_diff(p1, p2, __builtin_ctz(m));
    const size_t tail = count - 16;
    if (uint32_t m = ne_mask(load<v16>(p1 + tail), load<v16>(p2 + tail)))
      return byte_diff(p1, p2, tail + __builtin_ctz(m));
    return 0;
  }
  if (count >= 8) {
    const uint64_t a = __builtin_bswap64(load<uint64_t>(p1));
    const uint64_t b = __builtin_bswap64(load<uint64_t>(p2));
    if (a != b)
      return cmp_u64(a, b);
    return cmp_u64(__builtin_bswap64(load<uint64_t>(p1 + count - 8)),
                   __builtin_bswap64(load<uint64_t>(p2 + count - 8)));
  }
  if (count >= 4) {
    const uint64_t a =
        (uint64_t{__builtin_bswap32(load<uint32_t>(p1))} << 32) |
        __builtin_bswap32(load<uint32_t>(p1 + count - 4));
    const uint64_t b =
        (uint64_t{__builtin_bswap32(load<uint32_t>(p2))} << 32) |
        __builtin_bswap32(load<uint32_t>(p2 + count - 4));
    return cmp_u64(a, b);
  }
  // 1..3 bytes: the first, middle and last byte cover them all.
  const int32_t a = (p1[0] << 16) | (p1[count >> 1] << 8) | p1[count - 1];
  const int32_t b = (p2[0] << 16) | (p2[count >> 1] << 8) | p2[count - 1];
  return a - b;
}

// bcmp of 1..32 bytes near a page end, without reading past the buffers.
__attribute__((noinline)) CHCMP_BASE static int
bcmp_le32_page_cross(const uint8_t * p1, const uint8_t * p2, size_t count) {
  if (count >= 16)
    return (ne_mask(load<v16>(p1), load<v16>(p2)) |
            ne_mask(load<v16>(p1 + count - 16), load<v16>(p2 + count - 16))) != 0;
  if (count >= 8)
    return ((load<uint64_t>(p1) ^ load<uint64_t>(p2)) |
            (load<uint64_t>(p1 + count - 8) ^ load<uint64_t>(p2 + count - 8))) != 0;
  if (count >= 4)
    return ((load<uint32_t>(p1) ^ load<uint32_t>(p2)) |
            (load<uint32_t>(p1 + count - 4) ^ load<uint32_t>(p2 + count - 4))) != 0;
  return ((p1[0] ^ p2[0]) | (p1[count >> 1] ^ p2[count >> 1]) |
          (p1[count - 1] ^ p2[count - 1])) != 0;
}

// memcmp of more than 128 bytes. After the first 32 bytes, the loop reads p1 at
// 32-byte aligned addresses, so only the loads from p2 may split cache lines.
__attribute__((noinline)) CHCMP_AVX2 static int
memcmp_gt128(const uint8_t * p1, const uint8_t * p2, size_t count) {
  if (uint32_t m = ne_mask_at(p1, p2, 0))
    return byte_diff(p1, p2, __builtin_ctz(m));
  size_t offset = 32 - (reinterpret_cast<uintptr_t>(p1) & 31);
  for (; offset + 128 < count; offset += 128) {
    if (__builtin_expect(any(diff_at(p1, p2, offset) | diff_at(p1, p2, offset + 32) |
                             diff_at(p1, p2, offset + 64) | diff_at(p1, p2, offset + 96)),
                         0))
      break;
  }
  // Either a mismatch is within [offset, offset + 128), or the loop ran to the end
  // and the last 128 bytes are left; compare those then, overlapping.
  if (offset + 128 > count)
    offset = count - 128;
  for (size_t i = 0; i < 128; i += 32)
    if (uint32_t m = ne_mask_at(p1, p2, offset + i))
      return byte_diff(p1, p2, offset + i + __builtin_ctz(m));
  return 0;
}

// bcmp of more than 128 bytes, reading p1 at aligned addresses as memcmp_gt128 does.
__attribute__((noinline)) CHCMP_AVX2 static int
bcmp_gt128(const uint8_t * p1, const uint8_t * p2, size_t count) {
  if (any(diff_at(p1, p2, 0)))
    return 1;
  size_t offset = 32 - (reinterpret_cast<uintptr_t>(p1) & 31);
  for (; offset + 128 < count; offset += 128)
    if (any(diff_at(p1, p2, offset) | diff_at(p1, p2, offset + 32) |
            diff_at(p1, p2, offset + 64) | diff_at(p1, p2, offset + 96)))
      return 1;
  const size_t tail = count - 128;
  return any(diff_at(p1, p2, tail) | diff_at(p1, p2, tail + 32) |
             diff_at(p1, p2, tail + 64) | diff_at(p1, p2, tail + 96));
}

template <bool masked>
CHCMP_INLINE int memcmp_impl(const void *lhs, const void *rhs, size_t count) {
  const uint8_t * p1 = static_cast<const uint8_t *>(lhs);
  const uint8_t * p2 = static_cast<const uint8_t *>(rhs);
  if constexpr (masked) {
    if (count <= 32) {
      const uint32_t m = masked_ne_mask(p1, p2, count);
      if (!m)
        return 0;
      return byte_diff(p1, p2, __builtin_ctz(m));
    }
  } else {
    // count - 1 < 32 is 1 <= count <= 32; count == 0 must not load at all.
    if (count - 1 < 32) {
      if (__builtin_expect(may_cross_page<32>(p1, p2), 0))
        return memcmp_le32_page_cross(p1, p2, count);
      const uint32_t m = ne_mask_at(p1, p2, 0) & low_bits(count);
      if (!m)
        return 0;
      return byte_diff(p1, p2, __builtin_ctz(m));
    }
    if (count == 0)
      return 0;
  }
  if (count <= 64) {
    if (uint32_t m = ne_mask_at(p1, p2, 0))
      return byte_diff(p1, p2, __builtin_ctz(m));
    if (uint32_t m = ne_mask_at(p1, p2, count - 32))
      return byte_diff(p1, p2, count - 32 + __builtin_ctz(m));
    return 0;
  }
  if (count <= 128) {
    if (uint32_t m = ne_mask_at(p1, p2, 0))
      return byte_diff(p1, p2, __builtin_ctz(m));
    if (uint32_t m = ne_mask_at(p1, p2, 32))
      return byte_diff(p1, p2, 32 + __builtin_ctz(m));
    if (uint32_t m = ne_mask_at(p1, p2, count - 64))
      return byte_diff(p1, p2, count - 64 + __builtin_ctz(m));
    if (uint32_t m = ne_mask_at(p1, p2, count - 32))
      return byte_diff(p1, p2, count - 32 + __builtin_ctz(m));
    return 0;
  }
  return memcmp_gt128(p1, p2, count);
}

template <bool masked>
CHCMP_INLINE int bcmp_impl(const void *lhs, const void *rhs, size_t count) {
  const uint8_t * p1 = static_cast<const uint8_t *>(lhs);
  const uint8_t * p2 = static_cast<const uint8_t *>(rhs);
  if constexpr (masked) {
    if (count <= 32)
      return masked_ne_mask(p1, p2, count) != 0;
  } else {
    if (count - 1 < 32) {
      if (__builtin_expect(may_cross_page<32>(p1, p2), 0))
        return bcmp_le32_page_cross(p1, p2, count);
      return (ne_mask_at(p1, p2, 0) & low_bits(count)) != 0;
    }
    if (count == 0)
      return 0;
  }
  if (count <= 64)
    return any(diff_at(p1, p2, 0) | diff_at(p1, p2, count - 32));
  if (count <= 128)
    return any(diff_at(p1, p2, 0) | diff_at(p1, p2, 32) |
               diff_at(p1, p2, count - 64) | diff_at(p1, p2, count - 32));
  return bcmp_gt128(p1, p2, count);
}

CHCMP_ENTRY int memcmp_avx2(const void *lhs, const void *rhs, size_t count) {
  return memcmp_impl<false>(lhs, rhs, count);
}

CHCMP_ENTRY int bcmp_avx2(const void *lhs, const void *rhs, size_t count) {
  return bcmp_impl<false>(lhs, rhs, count);
}

// The AVX2 tier out of line, for the compat build, which reaches it by a
// tail call when the CPU has AVX2.
[[maybe_unused]] __attribute__((noinline)) CHCMP_AVX2 static int
memcmp_avx2_outlined(const void *lhs, const void *rhs, size_t count) {
  return memcmp_impl<false>(lhs, rhs, count);
}

[[maybe_unused]] __attribute__((noinline)) CHCMP_AVX2 static int
bcmp_avx2_outlined(const void *lhs, const void *rhs, size_t count) {
  return bcmp_impl<false>(lhs, rhs, count);
}

// The AVX-512 tier, for CPUs with AVX-512BW/VL: sizes 0..32 load only the bytes
// below `count` with a masked load, which cannot fault on the masked-off bytes, so
// it needs neither the page check nor the zero-size branch. The same as glibc's
// `__memcmp_evex_movbe`. Not inlinable into the AVX2 callers: they tail-call it.
#define CHCMP_ENTRY_AVX512                                                     \
  __attribute__((noinline)) CHCMP_ATTRS("arch=x86-64-v4") static

CHCMP_ENTRY_AVX512 int memcmp_avx512(const void *lhs, const void *rhs,
                                     size_t count) {
  return memcmp_impl<true>(lhs, rhs, count);
}

CHCMP_ENTRY_AVX512 int bcmp_avx512(const void *lhs, const void *rhs,
                                   size_t count) {
  return bcmp_impl<true>(lhs, rhs, count);
}

// The SSE2 tier, for the compat build on CPUs without AVX2: the same structure
// with 16-byte vectors, and a loop of four of them.
__attribute__((noinline)) CHCMP_BASE static int
memcmp_gt64_sse2(const uint8_t * p1, const uint8_t * p2, size_t count) {
  if (uint32_t m = ne_mask16_at(p1, p2, 0))
    return byte_diff(p1, p2, __builtin_ctz(m));
  size_t offset = 16 - (reinterpret_cast<uintptr_t>(p1) & 15);
  for (; offset + 64 < count; offset += 64)
    if (__builtin_expect(any(diff16_at(p1, p2, offset) | diff16_at(p1, p2, offset + 16) |
                             diff16_at(p1, p2, offset + 32) | diff16_at(p1, p2, offset + 48)),
                         0))
      break;
  if (offset + 64 > count)
    offset = count - 64;
  for (size_t i = 0; i < 64; i += 16)
    if (uint32_t m = ne_mask16_at(p1, p2, offset + i))
      return byte_diff(p1, p2, offset + i + __builtin_ctz(m));
  return 0;
}

__attribute__((noinline)) CHCMP_BASE static int
bcmp_gt64_sse2(const uint8_t * p1, const uint8_t * p2, size_t count) {
  if (any(diff16_at(p1, p2, 0)))
    return 1;
  size_t offset = 16 - (reinterpret_cast<uintptr_t>(p1) & 15);
  for (; offset + 64 < count; offset += 64)
    if (any(diff16_at(p1, p2, offset) | diff16_at(p1, p2, offset + 16) |
            diff16_at(p1, p2, offset + 32) | diff16_at(p1, p2, offset + 48)))
      return 1;
  const size_t tail = count - 64;
  return any(diff16_at(p1, p2, tail) | diff16_at(p1, p2, tail + 16) |
             diff16_at(p1, p2, tail + 32) | diff16_at(p1, p2, tail + 48));
}

[[maybe_unused]] __attribute__((noinline)) CHCMP_BASE static int
memcmp_sse2(const void *lhs, const void *rhs, size_t count) {
  const uint8_t * p1 = static_cast<const uint8_t *>(lhs);
  const uint8_t * p2 = static_cast<const uint8_t *>(rhs);
  if (count - 1 < 16) {
    if (__builtin_expect(may_cross_page<16>(p1, p2), 0))
      return memcmp_le32_page_cross(p1, p2, count);
    const uint32_t m = ne_mask16_at(p1, p2, 0) & low_bits(count);
    if (!m)
      return 0;
    return byte_diff(p1, p2, __builtin_ctz(m));
  }
  if (count == 0)
    return 0;
  if (count <= 32) {
    if (uint32_t m = ne_mask16_at(p1, p2, 0))
      return byte_diff(p1, p2, __builtin_ctz(m));
    if (uint32_t m = ne_mask16_at(p1, p2, count - 16))
      return byte_diff(p1, p2, count - 16 + __builtin_ctz(m));
    return 0;
  }
  if (count <= 64) {
    const size_t offsets[] = {0, 16, count - 32, count - 16};
    for (size_t offset : offsets)
      if (uint32_t m = ne_mask16_at(p1, p2, offset))
        return byte_diff(p1, p2, offset + __builtin_ctz(m));
    return 0;
  }
  return memcmp_gt64_sse2(p1, p2, count);
}

[[maybe_unused]] __attribute__((noinline)) CHCMP_BASE static int
bcmp_sse2(const void *lhs, const void *rhs, size_t count) {
  const uint8_t * p1 = static_cast<const uint8_t *>(lhs);
  const uint8_t * p2 = static_cast<const uint8_t *>(rhs);
  if (count - 1 < 16) {
    if (__builtin_expect(may_cross_page<16>(p1, p2), 0))
      return bcmp_le32_page_cross(p1, p2, count);
    return (ne_mask16_at(p1, p2, 0) & low_bits(count)) != 0;
  }
  if (count == 0)
    return 0;
  if (count <= 32)
    return any(diff16_at(p1, p2, 0) | diff16_at(p1, p2, count - 16));
  if (count <= 64)
    return any(diff16_at(p1, p2, 0) | diff16_at(p1, p2, 16) |
               diff16_at(p1, p2, count - 32) | diff16_at(p1, p2, count - 16));
  return bcmp_gt64_sse2(p1, p2, count);
}

} // namespace ch_x86_cmp
