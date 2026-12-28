/** This file is derived from the `minlz` crate, the implementation of MinLZ in Rust
  * (https://github.com/minio/minlz-rs), whose files have this notice:
  *
  * Copyright 2026 MinIO Inc.
  *
  * Licensed under the Apache License, Version 2.0 (the "License");
  * you may not use this file except in compliance with the License.
  * You may obtain a copy of the License at
  *
  *     http://www.apache.org/licenses/LICENSE-2.0
  *
  * Unless required by applicable law or agreed to in writing, software
  * distributed under the License is distributed on an "AS IS" BASIS,
  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  * See the License for the specific language governing permissions and
  * limitations under the License.
  *
  * The code was ported to C++ and changed for ClickHouse.
  */

#include <Compression/MinLZPivco.h>

#include <Common/TargetSpecific.h>
#include <base/MemorySanitizer.h>
#include <base/defines.h>
#include <base/simd.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>

/// `MINLZ_FORCE_GENERIC_KERNELS` is for the tests only: it builds the portable kernels on every architecture.
#if CH_SIMD_ARM && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <arm_neon.h>
#    define MINLZ_PIVCO_NEON 1
#else
#    define MINLZ_PIVCO_NEON 0
#endif

/// The kernel for x86-64 needs AVX2, which the usual build for x86-64 has (its baseline is x86-64-v3).
/// A build for older CPUs gets the portable kernel: the kernel is chosen when the code is compiled.
#if defined(__AVX2__) && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <immintrin.h>
#    define MINLZ_PIVCO_AVX2 1
#else
#    define MINLZ_PIVCO_AVX2 0
#endif

/// The kernel with AVX-512 is compiled for the CPUs that have it, whatever the baseline of the build is,
/// and it is chosen when the code runs: see `execute`.
#if USE_X86_64_MULTITARGET_CODE && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <immintrin.h>
#    define MINLZ_PIVCO_AVX512 1
#else
#    define MINLZ_PIVCO_AVX512 0
#endif

/** The decoder of pivco blocks, a port of the decoder of the `minlz` crate ("the reference"):
  * `pivco/decode.rs`, `pivco/kernel/generic_exec.rs` and the decoders of `pivco/kernel/neon.rs`,
  * `pivco/kernel/avx2.rs` and `pivco/kernel/avx512.rs`.
  *
  * A block is decoded in two passes. The planner walks the coding tree and the regions of the block together,
  * checks everything that does not need the values (the sizes of the regions, the counts, the padding bits),
  * and writes down one step per node that holds values: where its bitmap or its codes are, and where its values
  * and the values of its children go. Then a kernel runs the steps in that order, which is from the leaves to the root,
  * so every step finds the values of its children ready. The kernel is the only code that depends on the CPU.
  *
  * The values of the root go to the destination. The values of the other nodes live in the arena: every node
  * gets a place for its values and a partner place of the same size, the larger child of a node decodes in place
  * into the tail of the node's own place (the merge reads it from there while it writes the place from its start),
  * and the smaller child decodes into the partner place, with the node's own place as its partner.
  */
namespace DB::MinLZ::Pivco
{

namespace
{

/// The kernels load up to this many bytes past the values of a child in the arena (the merges of the NEON and AVX2
/// kernels load 15 more, the merges of the kernel with AVX-512 load 63 more).
constexpr size_t ARENA_SLACK = 128;

/// The most steps of a block: one for every record, of which there are at most 255, and two more for each
/// subtree of codes of 2 to 7 bits, which has at least 4 values, so there are at most 64 of them.
constexpr size_t MAX_STEPS = 384;

enum class StepKind : UInt8
{
    /// out[j] = bit j of the bitmap ? the next value of the right child : the next value of the left child.
    MERGE,
    /// out[j] = bit j ? the next value of the right child : `left_value`.
    MERGE_WITH_VALUE,
    /// out[j] = bit j ? `right_value` : `left_value`.
    SELECT,
    /// Codes of `depth` bits in blocks of 512 codes in 64 lanes; `count` is a multiple of 512.
    VERTICAL_512,
    /// Codes of `depth` bits in blocks of 128 codes in 16 lanes; `count` is a multiple of 128.
    VERTICAL_128,
    /// Codes of `depth` bits one after another, the lowest bit first.
    NATURAL,
    /// Codes of 8 bits: they are the values.
    COPY,
};

/// One step of the decoder: the reference calls it an operation of the program.
struct Step
{
    StepKind kind;
    /// The size of a code, 2 to 7 (`VERTICAL_512`, `VERTICAL_128`, `NATURAL`).
    UInt8 depth;
    /// The value of the left leaf (`MERGE_WITH_VALUE`, `SELECT`).
    UInt8 left_value;
    /// The value of the right leaf (`SELECT`).
    UInt8 right_value;
    /// The number of values to write.
    UInt32 count;
    /// The number of set bits that the bitmap must have (`MERGE`, `MERGE_WITH_VALUE`).
    UInt32 right_count;
    /// Where the values go: the destination for the root, the arena otherwise. Exactly `count` bytes are written.
    UInt8 * out;
    /// The bitmap or the codes, in the block.
    const UInt8 * input;
    /// The values of the left child, in the arena (`MERGE`).
    const UInt8 * left;
    /// The values of the right child, in the arena (`MERGE`, `MERGE_WITH_VALUE`).
    const UInt8 * right;
    /// The values of the codes: the table from ranks to values from the first rank of the subtree.
    /// It is readable for 64 bytes, and for 128 bytes when `depth` is 7.
    const UInt8 * values;
};

/** What a kernel runs. This is the whole interface between the planner and the kernels:
  * a kernel is a function `bool (const Program &)` that runs the steps in order and returns false
  * if the bitmap of a merge does not have exactly `right_count` set bits.
  *
  * What a kernel may rely on, for every step:
  * - `out` is writable for `count` bytes, and nothing after them may be written when `out` is the destination;
  * - a bitmap has (count + 7) / 8 bytes and the codes have (count * depth + 7) / 8 bytes, all inside the block,
  *   and the block may be read up to `input_end`, also past the region of a step, but not further;
  * - `left` and `right` point into the arena and are readable for `count + ARENA_SLACK` bytes,
  *   whatever the bitmap is, although a child has fewer values;
  * - a place in the arena that a step writes never overlaps the values that the step has yet to read,
  *   as long as it reads the values of its children before it writes the outputs made of them
  *   (the kernels with vectors do it for 16, 32 or 64 outputs at a time).
  */
struct Program
{
    const Step * steps;
    size_t num_steps;
    const UInt8 * input_end;
};

/// The numbers of the format are little-endian, and the kernels take the bytes of a word as lanes: the byte i
/// of the memory is the bits from 8 * i of the word. So every word is loaded and stored as little-endian,
/// which is a plain load or store where the CPU is little-endian, and the code is the same for a big-endian one.
ALWAYS_INLINE UInt64 load64(const UInt8 * p) { return unalignedLoadLittleEndian<UInt64>(p); }
ALWAYS_INLINE void store64(UInt8 * p, UInt64 v) { unalignedStoreLittleEndian<UInt64>(p, v); }

constexpr UInt64 ONES = 0x0101010101010101ULL;


/// The portable kernel.

/// Writes out[j] = bit j ? right[r++] : left[l++] for `count` values, and returns how many came from the right.
/// Both children are read before every byte is written (the fast paths of 8 values load them first), and the cursors
/// never pass the output position, so the reads stay inside `count` bytes of each child.
size_t mergeGeneric(UInt8 * out, size_t count, const UInt8 * bitmap, const UInt8 * left, const UInt8 * right)
{
    size_t from_left = 0;
    size_t from_right = 0;
    for (size_t position = 0; position < count; position += 8)
    {
        const UInt8 bits = bitmap[position >> 3];
        const size_t remaining = count - position;
        if (remaining >= 8)
        {
            if (bits == 0)
            {
                store64(out + position, load64(left + from_left));
                from_left += 8;
                continue;
            }
            if (bits == 0xFF)
            {
                store64(out + position, load64(right + from_right));
                from_right += 8;
                continue;
            }
        }
        const size_t end = std::min<size_t>(remaining, 8);
        for (size_t i = 0; i < end; ++i)
        {
            const size_t bit = (bits >> i) & 1;
            const UInt8 x = left[from_left];
            const UInt8 y = right[from_right];
            out[position + i] = bit ? y : x;
            from_right += bit;
            from_left += bit ^ 1;
        }
    }
    return from_right;
}

/// Writes out[j] = bit j ? right[r++] : value, and returns how many came from the right.
size_t mergeWithValueGeneric(UInt8 * out, size_t count, const UInt8 * bitmap, const UInt8 * right, UInt8 value)
{
    const UInt64 values = static_cast<UInt64>(value) * ONES;
    size_t from_right = 0;
    for (size_t position = 0; position < count; position += 8)
    {
        const UInt8 bits = bitmap[position >> 3];
        const size_t remaining = count - position;
        if (remaining >= 8)
        {
            if (bits == 0)
            {
                store64(out + position, values);
                continue;
            }
            if (bits == 0xFF)
            {
                store64(out + position, load64(right + from_right));
                from_right += 8;
                continue;
            }
        }
        const size_t end = std::min<size_t>(remaining, 8);
        for (size_t i = 0; i < end; ++i)
        {
            const size_t bit = (bits >> i) & 1;
            const UInt8 x = right[from_right];
            out[position + i] = bit ? x : value;
            from_right += bit;
        }
    }
    return from_right;
}

/// Writes out[j] = bit j ? right_value : left_value.
void selectGeneric(UInt8 * out, size_t count, const UInt8 * bitmap, UInt8 left_value, UInt8 right_value)
{
    const UInt64 left_values = static_cast<UInt64>(left_value) * ONES;
    const UInt64 right_values = static_cast<UInt64>(right_value) * ONES;
    size_t position = 0;
    for (; position + 8 <= count; position += 8)
    {
        /// Bit i of the byte goes to byte i of the word, then every byte that is not zero becomes 0xFF:
        /// the addition carries into its top bit.
        const UInt64 spread = (static_cast<UInt64>(bitmap[position >> 3]) * ONES) & 0x8040201008040201ULL;
        const UInt64 mask = (((spread + 0x7F7F7F7F7F7F7F7FULL) >> 7) & ONES) * 0xFF;
        store64(out + position, (left_values & ~mask) | (right_values & mask));
    }
    if (position < count)
    {
        const UInt8 bits = bitmap[position >> 3];
        for (size_t i = 0; position + i < count; ++i)
            out[position + i] = ((bits >> i) & 1) ? right_value : left_value;
    }
}

/// The codes of `depth` bits in blocks of LANES lanes: lane l of a block holds the codes l, LANES + l, ...,
/// 7 * LANES + l of the block as one number of 8 * depth bits, whose byte j is the byte j * LANES + l of the block.
template <size_t LANES>
void unpackVerticalGeneric(UInt8 * out, const UInt8 * codes, size_t count, size_t depth, const UInt8 * values)
{
    const UInt64 mask = (1ULL << depth) - 1;
    for (; count != 0; count -= 8 * LANES)
    {
        for (size_t lane = 0; lane < LANES; ++lane)
        {
            UInt64 word = 0;
            for (size_t j = 0; j < depth; ++j)
                word |= static_cast<UInt64>(codes[j * LANES + lane]) << (8 * j);
            for (size_t i = 0; i < 8; ++i)
                out[i * LANES + lane] = values[(word >> (i * depth)) & mask];
        }
        out += 8 * LANES;
        codes += depth * LANES;
    }
}

/// The codes of `depth` bits one after another. Only the (count * depth + 7) / 8 bytes of the codes are read.
void unpackNaturalGeneric(UInt8 * out, const UInt8 * codes, size_t count, size_t depth, const UInt8 * values)
{
    const UInt64 mask = (1ULL << depth) - 1;
    const UInt8 * const end = codes + ((count * depth + 7) >> 3);
    while (true)
    {
        /// Eight codes are `depth` bytes.
        const size_t available = static_cast<size_t>(end - codes);
        UInt64 word = 0;
        if (available >= 8)
        {
            word = load64(codes);
        }
        else
        {
            for (size_t j = 0; j < available; ++j)
                word |= static_cast<UInt64>(codes[j]) << (8 * j);
        }
        const size_t in_word = std::min<size_t>(count, 8);
        for (size_t i = 0; i < in_word; ++i)
            out[i] = values[(word >> (i * depth)) & mask];
        if (count <= 8)
            break;
        out += 8;
        codes += depth;
        count -= 8;
    }
}

[[maybe_unused]] bool executeGeneric(const Program & program)
{
    for (size_t i = 0; i < program.num_steps; ++i)
    {
        const Step & step = program.steps[i];
        switch (step.kind)
        {
            case StepKind::MERGE:
                if (mergeGeneric(step.out, step.count, step.input, step.left, step.right) != step.right_count)
                    return false;
                break;
            case StepKind::MERGE_WITH_VALUE:
                if (mergeWithValueGeneric(step.out, step.count, step.input, step.right, step.left_value) != step.right_count)
                    return false;
                break;
            case StepKind::SELECT:
                selectGeneric(step.out, step.count, step.input, step.left_value, step.right_value);
                break;
            case StepKind::VERTICAL_512:
                unpackVerticalGeneric<64>(step.out, step.input, step.count, step.depth, step.values);
                break;
            case StepKind::VERTICAL_128:
                unpackVerticalGeneric<16>(step.out, step.input, step.count, step.depth, step.values);
                break;
            case StepKind::NATURAL:
                unpackNaturalGeneric(step.out, step.input, step.count, step.depth, step.values);
                break;
            case StepKind::COPY:
                memcpy(step.out, step.input, step.count);
                break;
        }
    }
    return true;
}


#if MINLZ_PIVCO_NEON || MINLZ_PIVCO_AVX2

/// What the kernels with vectors share: the tables of their lookups, and the ends of the buffers,
/// which are read and written exactly.

/// The index vectors of a merge of 16 values. For the bitmap `low | high << 8`, `low[low] - high[high]` has,
/// in the lanes that take a value of the right child, the number of the right values before the lane (0 to 15),
/// and in the lanes that take a left value, 240 minus the number of the left values before the lane.
/// So one table lookup with the index takes the right values, and one lookup with 240 minus the index takes
/// the left values: in the other lanes such an index is 225 or more, which is out of range for the lookups of NEON
/// and has the top bit for the lookup of x86-64, and both give zero there (or keep what the lane had).
struct MergeIndexes
{
    alignas(64) UInt8 low[256][16];
    alignas(64) UInt8 high[256][16];
};

constexpr MergeIndexes MERGE_INDEXES = []
{
    MergeIndexes result{};
    for (size_t bits = 0; bits < 256; ++bits)
    {
        size_t from_right = 0;
        for (size_t lane = 0; lane < 8; ++lane)
        {
            if ((bits >> lane) & 1)
            {
                result.low[bits][lane] = static_cast<UInt8>(from_right);
                /// Subtracted from the count of the low byte, which `low` has in the upper lanes.
                result.high[bits][lane + 8] = static_cast<UInt8>((256 - from_right) & 0xFF);
                ++from_right;
            }
            else
            {
                /// 240 minus the left values before the lane, which are `lane - from_right`.
                const size_t index = 240 + from_right - lane;
                result.low[bits][lane] = static_cast<UInt8>(index);
                /// The lane is 8 further, and the count of the low byte is added by `low`.
                result.high[bits][lane + 8] = static_cast<UInt8>((256 + 8 - index) & 0xFF);
            }
        }
        for (size_t lane = 8; lane < 16; ++lane)
            result.low[bits][lane] = static_cast<UInt8>(from_right);
    }
    return result;
}();

/// The bits of a bitmap below `count` (1 to 15), reading exactly (count + 7) / 8 bytes.
ALWAYS_INLINE UInt64 tailBits(const UInt8 * bitmap, size_t count)
{
    const UInt64 low = bitmap[0];
    const UInt64 high = bitmap[count > 8 ? 1 : 0];
    return (low | (high << 8)) & ((1ULL << count) - 1);
}

/// The 16 bytes of a vector as two numbers: the ends of the buffers are read and written through them.
struct Halves
{
    UInt64 low = 0;
    UInt64 high = 0;
};

/// Stores the lower `count` (0 to 15) bytes of 16.
ALWAYS_INLINE void storeTail(UInt8 * out, size_t count, Halves halves)
{
    UInt64 word = halves.low;
    if (count & 8)
    {
        unalignedStoreLittleEndian<UInt64>(out, word);
        out += 8;
        word = halves.high;
    }
    if (count & 4)
    {
        unalignedStoreLittleEndian<UInt32>(out, static_cast<UInt32>(word));
        out += 4;
        word >>= 32;
    }
    if (count & 2)
    {
        unalignedStoreLittleEndian<UInt16>(out, static_cast<UInt16>(word));
        out += 2;
        word >>= 16;
    }
    if (count & 1)
        *out = static_cast<UInt8>(word);
}

/// The `count` (1 to 14) bytes at `p` as the lower bytes of 16, with zeros in the other bytes.
ALWAYS_INLINE Halves loadExactly(const UInt8 * p, size_t count)
{
    UInt64 low = 0;
    if (count & 8)
    {
        low = load64(p);
        p += 8;
    }
    /// The bytes after the first 8.
    UInt64 high = 0;
    UInt32 shift = 0;
    if (count & 4)
    {
        high = unalignedLoadLittleEndian<UInt32>(p);
        p += 4;
        shift = 32;
    }
    if (count & 2)
    {
        high |= static_cast<UInt64>(unalignedLoadLittleEndian<UInt16>(p)) << shift;
        p += 2;
        shift += 16;
    }
    if (count & 1)
        high |= static_cast<UInt64>(*p) << shift;
    if (!(count & 8))
    {
        low = high;
        high = 0;
    }
    return Halves{.low = low, .high = high};
}

/// For 16 codes of `depth` bits one after another: the two bytes that hold each of the codes 0 to 7
/// and 8 to 15 (as indexes for a table lookup that gathers them into lanes of 16 bits), and what brings a code
/// down to the start of its lane. For NEON it is a shift to the right (as the negative count of a shift
/// to the left). x86-64 has no shift with a count for every lane: there the lane is multiplied, which moves the code
/// to its top and drops the bits above the code, and then all the lanes are shifted by 16 minus `depth`.
struct NaturalIndexes
{
    alignas(16) UInt8 bytes[2][16];
    alignas(16) UInt8 shifts[16];
    /// Numbers of 16 bits.
    alignas(16) UInt8 multipliers[16];
};

constexpr auto NATURAL_INDEXES = []
{
    struct
    {
        NaturalIndexes of_depth[8];
    } result{};
    for (size_t depth = 2; depth <= 7; ++depth)
    {
        for (size_t code = 0; code < 16; ++code)
        {
            const size_t byte = code * depth / 8;
            const size_t shift = code * depth % 8;
            result.of_depth[depth].bytes[code / 8][code % 8 * 2] = static_cast<UInt8>(byte);
            result.of_depth[depth].bytes[code / 8][code % 8 * 2 + 1] = static_cast<UInt8>(byte + 1);
            /// The same for the codes i and i + 8: 8 codes are a whole number of bytes.
            result.of_depth[depth].shifts[code % 8 * 2] = static_cast<UInt8>((256 - shift) & 0xFF);
            const size_t multiplier = size_t(1) << (16 - depth - shift);
            result.of_depth[depth].multipliers[code % 8 * 2] = static_cast<UInt8>(multiplier & 0xFF);
            result.of_depth[depth].multipliers[code % 8 * 2 + 1] = static_cast<UInt8>(multiplier >> 8);
        }
    }
    return result;
}();

#endif


#if MINLZ_PIVCO_NEON

/// The NEON kernel. Its writes are exact, its reads of the block stay inside the block (only the natural codes
/// are read past their region), and its merges load up to 15 bytes past the values of a child.

ALWAYS_INLINE uint8x16_t loadVector(const UInt8 * p) { return vld1q_u8(reinterpret_cast<const uint8_t *>(p)); }
ALWAYS_INLINE void storeVector(UInt8 * p, uint8x16_t v) { vst1q_u8(reinterpret_cast<uint8_t *>(p), v); }

/// A multiplication that keeps the lower 64 bits on purpose: sums of the bytes of a word.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 multiplyWithWraparound(UInt64 a, UInt64 b) { return a * b; }

ALWAYS_INLINE Halves halvesOf(uint8x16_t vector)
{
    const uint64x2_t words = vreinterpretq_u64_u8(vector);
    return Halves{.low = vgetq_lane_u64(words, 0), .high = vgetq_lane_u64(words, 1)};
}

ALWAYS_INLINE uint8x16_t vectorOf(Halves halves)
{
    return vreinterpretq_u8_u64(vcombine_u64(vcreate_u64(halves.low), vcreate_u64(halves.high)));
}

ALWAYS_INLINE uint8x16_t mergeIndex(UInt64 bits)
{
    return vsubq_u8(loadVector(MERGE_INDEXES.low[bits & 0xFF]), loadVector(MERGE_INDEXES.high[(bits >> 8) & 0xFF]));
}

/// The merge of two children (`TWO_CHILDREN`), or of the right child and the value of the left leaf.
/// Returns false if the bitmap does not have `right_count` set bits. In that case the last `count % 16` values
/// are not written.
///
/// The 16 values of each child at its cursor are loaded before the 16 outputs are stored, which keeps a child
/// that lies in the tail of the output safe. The cursors are at most the output position, which is below `count`
/// at every load, so a load ends at most 15 bytes past `count` bytes of the child.
template <bool TWO_CHILDREN>
ALWAYS_INLINE bool mergeNEON(
    UInt8 * out, size_t count, const UInt8 * bitmap, const UInt8 * left, const UInt8 * right, UInt8 left_value, size_t right_count)
{
    const uint8x16_t left_values = vdupq_n_u8(left_value);
    const uint8x16_t base = vdupq_n_u8(240);

    auto merge16 = [&](UInt64 bits, size_t from_left, size_t from_right) ALWAYS_INLINE
    {
        const uint8x16_t index = mergeIndex(bits);
        uint8x16_t result = left_values;
        if (TWO_CHILDREN)
            result = vqtbl1q_u8(loadVector(left + from_left), vsubq_u8(base, index));
        return vqtbx1q_u8(result, loadVector(right + from_right), index);
    };

    size_t position = 0;
    size_t from_right = 0;
    while (count - position >= 64)
    {
        const UInt64 bits = load64(bitmap);
        /// Byte i: the number of set bits in the bytes 0 to i of the bitmap word.
        const UInt64 sums = multiplyWithWraparound(vget_lane_u64(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(bits))), 0), ONES);
        /// Byte 2 * i: the number of set bits before the group i of 16 values.
        const UInt64 before = sums << 8;
        for (size_t group = 0; group < 4; ++group)
        {
            const size_t right_before = (before >> (16 * group)) & 0xFF;
            storeVector(
                out + position + 16 * group,
                merge16(bits >> (16 * group), position - from_right + 16 * group - right_before, from_right + right_before));
        }
        position += 64;
        from_right += sums >> 56;
        bitmap += 8;
    }
    while (count - position >= 16)
    {
        const UInt64 bits = unalignedLoadLittleEndian<UInt16>(bitmap);
        storeVector(out + position, merge16(bits, position - from_right, from_right));
        position += 16;
        from_right += static_cast<size_t>(std::popcount(bits));
        bitmap += 2;
    }
    uint8x16_t tail = vdupq_n_u8(0);
    if (position < count)
    {
        const UInt64 bits = tailBits(bitmap, count - position);
        tail = merge16(bits, position - from_right, from_right);
        from_right += static_cast<size_t>(std::popcount(bits));
    }
    if (from_right != right_count)
        return false;
    storeTail(out + position, count - position, halvesOf(tail));
    return true;
}

/// out[j] = bit j ? right_value : left_value: every bit of the bitmap is spread to its byte.
ALWAYS_INLINE void selectNEON(UInt8 * out, size_t count, const UInt8 * bitmap, UInt8 left_value, UInt8 right_value)
{
    const uint8x16_t left_values = vdupq_n_u8(left_value);
    const uint8x16_t right_values = vdupq_n_u8(right_value);
    /// The weights 1, 2, ..., 128 of the bits in each half.
    const uint8x16_t weights = vreinterpretq_u8_u64(vdupq_n_u64(0x8040201008040201ULL));
    /// The first byte of the bitmap to the lower 8 lanes, the second one to the upper 8 lanes.
    const uint8x16_t halves = vcombine_u8(vdup_n_u8(0), vdup_n_u8(1));

    auto spread = [&](UInt16 bits) ALWAYS_INLINE
    {
        const uint8x16_t bytes = vqtbl1q_u8(vreinterpretq_u8_u16(vdupq_n_u16(bits)), halves);
        return vbslq_u8(vtstq_u8(bytes, weights), right_values, left_values);
    };

    size_t position = 0;
    for (; count - position >= 16; position += 16)
        storeVector(out + position, spread(unalignedLoadLittleEndian<UInt16>(bitmap + position / 8)));
    if (position < count)
        storeTail(
            out + position, count - position, halvesOf(spread(static_cast<UInt16>(tailBits(bitmap + position / 8, count - position)))));
}

/// The table from codes to values in registers: 64 bytes, and 64 more for the codes of 7 bits.
template <size_t DEPTH>
struct ValuesOfCodes
{
    uint8x16x4_t low;
    uint8x16x4_t high;

    ALWAYS_INLINE explicit ValuesOfCodes(const UInt8 * values)
        : low(vld1q_u8_x4(reinterpret_cast<const uint8_t *>(values)))
        , high(DEPTH == 7 ? vld1q_u8_x4(reinterpret_cast<const uint8_t *>(values + 64)) : low)
    {
    }

    /// For 7 bits, two independent lookups (of the code and of the code minus 64) and an OR
    /// instead of a lookup that extends the first one and has to wait for it.
    [[nodiscard]] ALWAYS_INLINE uint8x16_t map(uint8x16_t codes) const
    {
        if (DEPTH <= 4)
            return vqtbl1q_u8(low.val[0], codes);
        if (DEPTH == 5)
            return vqtbl2q_u8(uint8x16x2_t{{low.val[0], low.val[1]}}, codes);
        if (DEPTH == 6)
            return vqtbl4q_u8(low, codes);
        return vorrq_u8(vqtbl4q_u8(high, vsubq_u8(codes, vdupq_n_u8(64))), vqtbl4q_u8(low, codes));
    }
};

/// The pieces of the vertical layout: the code at the bit SHIFT of a column, which continues in the next column
/// when it crosses the end of the byte.
ALWAYS_INLINE uint8x16_t codeAtStart(uint8x16_t column, uint8x16_t mask) { return vandq_u8(column, mask); }

template <int SHIFT>
ALWAYS_INLINE uint8x16_t codeInside(uint8x16_t column, uint8x16_t mask) { return vandq_u8(vshrq_n_u8(column, SHIFT), mask); }

template <int SHIFT>
ALWAYS_INLINE uint8x16_t codeAtEnd(uint8x16_t column) { return vshrq_n_u8(column, SHIFT); }

template <int SHIFT>
ALWAYS_INLINE uint8x16_t codeAcross(uint8x16_t column, uint8x16_t next, uint8x16_t mask)
{
    return vandq_u8(vsliq_n_u8(vshrq_n_u8(column, SHIFT), next, 8 - SHIFT), mask);
}

/// Cuts the 8 codes of every lane out of the DEPTH columns of a group of 16 lanes.
template <size_t DEPTH>
ALWAYS_INLINE void cutColumns(const uint8x16_t * c, uint8x16_t m, uint8x16_t * codes)
{
    if constexpr (DEPTH == 2)
    {
        codes[0] = codeAtStart(c[0], m);
        codes[1] = codeInside<2>(c[0], m);
        codes[2] = codeInside<4>(c[0], m);
        codes[3] = codeAtEnd<6>(c[0]);
        codes[4] = codeAtStart(c[1], m);
        codes[5] = codeInside<2>(c[1], m);
        codes[6] = codeInside<4>(c[1], m);
        codes[7] = codeAtEnd<6>(c[1]);
    }
    else if constexpr (DEPTH == 3)
    {
        codes[0] = codeAtStart(c[0], m);
        codes[1] = codeInside<3>(c[0], m);
        codes[2] = codeAcross<6>(c[0], c[1], m);
        codes[3] = codeInside<1>(c[1], m);
        codes[4] = codeInside<4>(c[1], m);
        codes[5] = codeAcross<7>(c[1], c[2], m);
        codes[6] = codeInside<2>(c[2], m);
        codes[7] = codeAtEnd<5>(c[2]);
    }
    else if constexpr (DEPTH == 4)
    {
        codes[0] = codeAtStart(c[0], m);
        codes[1] = codeAtEnd<4>(c[0]);
        codes[2] = codeAtStart(c[1], m);
        codes[3] = codeAtEnd<4>(c[1]);
        codes[4] = codeAtStart(c[2], m);
        codes[5] = codeAtEnd<4>(c[2]);
        codes[6] = codeAtStart(c[3], m);
        codes[7] = codeAtEnd<4>(c[3]);
    }
    else if constexpr (DEPTH == 5)
    {
        codes[0] = codeAtStart(c[0], m);
        codes[1] = codeAcross<5>(c[0], c[1], m);
        codes[2] = codeInside<2>(c[1], m);
        codes[3] = codeAcross<7>(c[1], c[2], m);
        codes[4] = codeAcross<4>(c[2], c[3], m);
        codes[5] = codeInside<1>(c[3], m);
        codes[6] = codeAcross<6>(c[3], c[4], m);
        codes[7] = codeAtEnd<3>(c[4]);
    }
    else if constexpr (DEPTH == 6)
    {
        codes[0] = codeAtStart(c[0], m);
        codes[1] = codeAcross<6>(c[0], c[1], m);
        codes[2] = codeAcross<4>(c[1], c[2], m);
        codes[3] = codeAtEnd<2>(c[2]);
        codes[4] = codeAtStart(c[3], m);
        codes[5] = codeAcross<6>(c[3], c[4], m);
        codes[6] = codeAcross<4>(c[4], c[5], m);
        codes[7] = codeAtEnd<2>(c[5]);
    }
    else
    {
        codes[0] = codeAtStart(c[0], m);
        codes[1] = codeAcross<7>(c[0], c[1], m);
        codes[2] = codeAcross<6>(c[1], c[2], m);
        codes[3] = codeAcross<5>(c[2], c[3], m);
        codes[4] = codeAcross<4>(c[3], c[4], m);
        codes[5] = codeAcross<3>(c[4], c[5], m);
        codes[6] = codeAcross<2>(c[5], c[6], m);
        codes[7] = codeAtEnd<1>(c[6]);
    }
}

/// The codes of DEPTH bits in blocks of `lanes` lanes (64 or 16), 16 lanes at a time: the column j of a group
/// is at the distance j * lanes from its first column, and so are its 8 outputs from each other.
/// A block reads its DEPTH * lanes bytes and writes its 8 * lanes values; `count` is a multiple of 8 * lanes.
template <size_t DEPTH>
ALWAYS_INLINE void unpackVerticalNEON(UInt8 * out, const UInt8 * input, size_t count, size_t lanes, const UInt8 * values)
{
    const ValuesOfCodes<DEPTH> values_of_codes(values);
    const uint8x16_t mask = vdupq_n_u8((1 << DEPTH) - 1);
    for (; count != 0; count -= 8 * lanes)
    {
        for (size_t group = 0; group < lanes; group += 16)
        {
            uint8x16_t columns[DEPTH];
            for (size_t j = 0; j < DEPTH; ++j)
                columns[j] = loadVector(input + group + j * lanes);
            uint8x16_t codes[8];
            cutColumns<DEPTH>(columns, mask, codes);
            for (size_t i = 0; i < 8; ++i)
                storeVector(out + group + i * lanes, values_of_codes.map(codes[i]));
        }
        out += 8 * lanes;
        input += DEPTH * lanes;
    }
}

/// The codes of DEPTH bits one after another, 16 at a time: they take 2 * DEPTH bytes, which are loaded as
/// a window of 16 bytes (8 when the codes are at most 4 bits) while the window is inside the block,
/// which has `available` bytes from `input`, and as exactly the bytes of the codes otherwise.
template <size_t DEPTH>
ALWAYS_INLINE void unpackNaturalNEON(UInt8 * out, const UInt8 * input, size_t available, size_t count, const UInt8 * values)
{
    const NaturalIndexes & indexes = NATURAL_INDEXES.of_depth[DEPTH];
    const uint8x16_t first_bytes = loadVector(indexes.bytes[0]);
    const uint8x16_t second_bytes = loadVector(indexes.bytes[1]);
    const int16x8_t shifts = vreinterpretq_s16_u8(loadVector(indexes.shifts));
    const uint8x16_t mask = vdupq_n_u8((1 << DEPTH) - 1);
    const ValuesOfCodes<DEPTH> values_of_codes(values);

    auto decode16 = [&](uint8x16_t window) ALWAYS_INLINE
    {
        const uint16x8_t first = vshlq_u16(vreinterpretq_u16_u8(vqtbl1q_u8(window, first_bytes)), shifts);
        const uint16x8_t second = vshlq_u16(vreinterpretq_u16_u8(vqtbl1q_u8(window, second_bytes)), shifts);
        const uint8x16_t codes = vuzp1q_u8(vreinterpretq_u8_u16(first), vreinterpretq_u8_u16(second));
        return values_of_codes.map(vandq_u8(codes, mask));
    };

    const size_t window_size = DEPTH <= 4 ? 8 : 16;
    while (count >= 16 && available >= window_size)
    {
        const uint8x16_t window
            = DEPTH <= 4 ? vcombine_u8(vld1_u8(reinterpret_cast<const uint8_t *>(input)), vdup_n_u8(0)) : loadVector(input);
        storeVector(out, decode16(window));
        out += 16;
        input += 2 * DEPTH;
        available -= 2 * DEPTH;
        count -= 16;
    }
    /// The last codes, and the groups whose window would pass the end of the block.
    while (count != 0)
    {
        const uint8x16_t window
            = available >= 16 ? loadVector(input) : vectorOf(loadExactly(input, (std::min<size_t>(count, 16) * DEPTH + 7) >> 3));
        const uint8x16_t result = decode16(window);
        if (count < 16)
        {
            storeTail(out, count, halvesOf(result));
            return;
        }
        storeVector(out, result);
        out += 16;
        input += 2 * DEPTH;
        available -= 2 * DEPTH;
        count -= 16;
    }
}

ALWAYS_INLINE void unpackVerticalNEON(const Step & step, size_t lanes)
{
    switch (step.depth)
    {
        case 2: unpackVerticalNEON<2>(step.out, step.input, step.count, lanes, step.values); break;
        case 3: unpackVerticalNEON<3>(step.out, step.input, step.count, lanes, step.values); break;
        case 4: unpackVerticalNEON<4>(step.out, step.input, step.count, lanes, step.values); break;
        case 5: unpackVerticalNEON<5>(step.out, step.input, step.count, lanes, step.values); break;
        case 6: unpackVerticalNEON<6>(step.out, step.input, step.count, lanes, step.values); break;
        default: unpackVerticalNEON<7>(step.out, step.input, step.count, lanes, step.values); break;
    }
}

ALWAYS_INLINE void unpackNaturalNEON(const Step & step, const UInt8 * input_end)
{
    const size_t available = static_cast<size_t>(input_end - step.input);
    switch (step.depth)
    {
        case 2: unpackNaturalNEON<2>(step.out, step.input, available, step.count, step.values); break;
        case 3: unpackNaturalNEON<3>(step.out, step.input, available, step.count, step.values); break;
        case 4: unpackNaturalNEON<4>(step.out, step.input, available, step.count, step.values); break;
        case 5: unpackNaturalNEON<5>(step.out, step.input, available, step.count, step.values); break;
        case 6: unpackNaturalNEON<6>(step.out, step.input, available, step.count, step.values); break;
        default: unpackNaturalNEON<7>(step.out, step.input, available, step.count, step.values); break;
    }
}

bool executeNEON(const Program & program)
{
    for (size_t i = 0; i < program.num_steps; ++i)
    {
        const Step & step = program.steps[i];
        switch (step.kind)
        {
            case StepKind::MERGE:
                if (!mergeNEON<true>(step.out, step.count, step.input, step.left, step.right, 0, step.right_count))
                    return false;
                break;
            case StepKind::MERGE_WITH_VALUE:
                if (!mergeNEON<false>(step.out, step.count, step.input, step.right, step.right, step.left_value, step.right_count))
                    return false;
                break;
            case StepKind::SELECT:
                selectNEON(step.out, step.count, step.input, step.left_value, step.right_value);
                break;
            case StepKind::VERTICAL_512:
                unpackVerticalNEON(step, 64);
                break;
            case StepKind::VERTICAL_128:
                unpackVerticalNEON(step, 16);
                break;
            case StepKind::NATURAL:
                unpackNaturalNEON(step, program.input_end);
                break;
            case StepKind::COPY:
                memcpy(step.out, step.input, step.count);
                break;
        }
    }
    return true;
}

#endif


#if MINLZ_PIVCO_AVX2

/// The kernel for x86-64 with AVX2. It does what the NEON kernel does, with the same tables, on vectors of 32 bytes
/// used as `pivco/kernel/avx2.rs` uses them: the table lookup of x86-64 (`pshufb`) looks inside each half of 16 bytes,
/// so the two halves of a vector do the work of two vectors of NEON side by side. A merge puts two groups of 16 values
/// into the halves, a subtree of codes has its table of values in both halves.
/// Its accesses are those of the NEON kernel: the writes are exact, the reads of the block stay inside the block,
/// and the merges load up to 15 bytes past the values of a child.
/// The instructions `pdep` and `pext` are not used: they are slow on AMD Zen 1 and Zen 2.

ALWAYS_INLINE __m128i load128(const UInt8 * p) { return _mm_loadu_si128(reinterpret_cast<const __m128i_u *>(p)); }
ALWAYS_INLINE __m256i load256(const UInt8 * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i_u *>(p)); }
ALWAYS_INLINE void store128(UInt8 * p, __m128i v) { _mm_storeu_si128(reinterpret_cast<__m128i_u *>(p), v); }
ALWAYS_INLINE void store256(UInt8 * p, __m256i v) { _mm256_storeu_si256(reinterpret_cast<__m256i_u *>(p), v); }

/// The 16 bytes at `low` in the lower half of a vector and the 16 bytes at `high` in its upper half.
ALWAYS_INLINE __m256i loadHalves(const UInt8 * low, const UInt8 * high)
{
    return _mm256_inserti128_si256(_mm256_castsi128_si256(load128(low)), load128(high), 1);
}

/// The 16 bytes at `p` in both halves of a vector.
ALWAYS_INLINE __m256i loadIntoBothHalves(const UInt8 * p) { return _mm256_broadcastsi128_si256(load128(p)); }

ALWAYS_INLINE __m128i lowerHalf(__m256i v) { return _mm256_castsi256_si128(v); }

ALWAYS_INLINE __m256i repeatByte(UInt8 value) { return _mm256_set1_epi8(static_cast<char>(value)); }

ALWAYS_INLINE Halves halvesOf(__m128i vector)
{
    return Halves{.low = static_cast<UInt64>(_mm_cvtsi128_si64(vector)), .high = static_cast<UInt64>(_mm_extract_epi64(vector, 1))};
}

ALWAYS_INLINE __m128i vectorOf(Halves halves)
{
    return _mm_set_epi64x(static_cast<Int64>(halves.high), static_cast<Int64>(halves.low));
}

ALWAYS_INLINE size_t countBits(UInt64 x) { return static_cast<size_t>(std::popcount(x)); }

ALWAYS_INLINE __m128i mergeIndex(UInt64 bits)
{
    return _mm_sub_epi8(load128(MERGE_INDEXES.low[bits & 0xFF]), load128(MERGE_INDEXES.high[(bits >> 8) & 0xFF]));
}

/// The merge of two children (`TWO_CHILDREN`), or of the right child and the value of the left leaf.
/// Returns false if the bitmap does not have `right_count` set bits. In that case the last `count % 16` values
/// are not written.
///
/// The values of the children that a store is made of (32 or 16 outputs) are loaded before the store, which keeps
/// a child that lies in the tail of the output safe. The cursors are at most the output position, and the cursor
/// of the upper half of a vector is at most 16 further, so a load ends at most 15 bytes past `count` bytes of the child.
template <bool TWO_CHILDREN>
ALWAYS_INLINE bool mergeAVX2(
    UInt8 * out, size_t count, const UInt8 * bitmap, const UInt8 * left, const UInt8 * right, UInt8 left_value, size_t right_count)
{
    const __m256i left_values = repeatByte(left_value);
    const __m256i base = repeatByte(240);

    /// 16 values for the lower 16 bits of `bits`, from the cursors of the children.
    auto merge16 = [&](UInt64 bits, size_t from_left, size_t from_right) ALWAYS_INLINE
    {
        const __m128i index = mergeIndex(bits);
        const __m128i from_the_right = _mm_shuffle_epi8(load128(right + from_right), index);
        if (TWO_CHILDREN)
        {
            const __m128i from_the_left = _mm_shuffle_epi8(load128(left + from_left), _mm_sub_epi8(lowerHalf(base), index));
            return _mm_or_si128(from_the_right, from_the_left);
        }
        /// The index of a lane that takes the left value has the top bit.
        return _mm_blendv_epi8(from_the_right, lowerHalf(left_values), index);
    };

    /// 32 values for the lower 32 bits of `bits`, as two groups of 16 in the halves of a vector. The second group
    /// continues each child where the first group leaves it, which is known from the number of the set bits
    /// of the first group, `right_in_first`.
    auto merge32 = [&](UInt64 bits, size_t from_left, size_t from_right, size_t right_in_first) ALWAYS_INLINE
    {
        const __m256i index = _mm256_inserti128_si256(_mm256_castsi128_si256(mergeIndex(bits)), mergeIndex(bits >> 16), 1);
        const __m256i from_the_right
            = _mm256_shuffle_epi8(loadHalves(right + from_right, right + from_right + right_in_first), index);
        if (TWO_CHILDREN)
        {
            const __m256i values = loadHalves(left + from_left, left + from_left + 16 - right_in_first);
            return _mm256_or_si256(from_the_right, _mm256_shuffle_epi8(values, _mm256_sub_epi8(base, index)));
        }
        return _mm256_blendv_epi8(from_the_right, left_values, index);
    };

    size_t position = 0;
    size_t from_right = 0;
    while (count - position >= 64)
    {
        const UInt64 bits = load64(bitmap);
        /// The numbers of the set bits of the first group of 16 values, of the first two groups, and of the third one.
        const size_t first = countBits(bits & 0xFFFF);
        const size_t half = countBits(bits & 0xFFFFFFFF);
        const size_t third = countBits((bits >> 32) & 0xFFFF);
        store256(out + position, merge32(bits, position - from_right, from_right, first));
        store256(out + position + 32, merge32(bits >> 32, position + 32 - from_right - half, from_right + half, third));
        position += 64;
        from_right += countBits(bits);
        bitmap += 8;
    }
    if (count - position >= 32)
    {
        const UInt64 bits = unalignedLoadLittleEndian<UInt32>(bitmap);
        store256(out + position, merge32(bits, position - from_right, from_right, countBits(bits & 0xFFFF)));
        position += 32;
        from_right += countBits(bits);
        bitmap += 4;
    }
    if (count - position >= 16)
    {
        const UInt64 bits = unalignedLoadLittleEndian<UInt16>(bitmap);
        store128(out + position, merge16(bits, position - from_right, from_right));
        position += 16;
        from_right += countBits(bits);
        bitmap += 2;
    }
    __m128i tail = _mm_setzero_si128();
    if (position < count)
    {
        const UInt64 bits = tailBits(bitmap, count - position);
        tail = merge16(bits, position - from_right, from_right);
        from_right += countBits(bits);
    }
    if (from_right != right_count)
        return false;
    storeTail(out + position, count - position, halvesOf(tail));
    return true;
}

/// out[j] = bit j ? right_value : left_value: every bit of the bitmap is spread to its byte.
ALWAYS_INLINE void selectAVX2(UInt8 * out, size_t count, const UInt8 * bitmap, UInt8 left_value, UInt8 right_value)
{
    const __m256i left_values = repeatByte(left_value);
    const __m256i right_values = repeatByte(right_value);
    /// The weights 1, 2, ..., 128 of the bits in every 8 lanes.
    const __m256i weights = _mm256_set1_epi64x(static_cast<Int64>(0x8040201008040201ULL));
    /// The byte k of the bitmap to the 8 lanes from the lane 8 * k: every half of the vector holds
    /// all four bytes, and takes its two.
    const __m256i bytes_of_lanes = _mm256_setr_epi64x(
        0, static_cast<Int64>(ONES), static_cast<Int64>(2 * ONES), static_cast<Int64>(3 * ONES));

    auto spread = [&](UInt32 bits) ALWAYS_INLINE
    {
        const __m256i bytes = _mm256_shuffle_epi8(_mm256_set1_epi32(static_cast<Int32>(bits)), bytes_of_lanes);
        const __m256i is_set = _mm256_cmpeq_epi8(_mm256_and_si256(bytes, weights), weights);
        return _mm256_blendv_epi8(left_values, right_values, is_set);
    };

    size_t position = 0;
    for (; count - position >= 32; position += 32)
        store256(out + position, spread(unalignedLoadLittleEndian<UInt32>(bitmap + position / 8)));
    if (count - position >= 16)
    {
        store128(out + position, lowerHalf(spread(unalignedLoadLittleEndian<UInt16>(bitmap + position / 8))));
        position += 16;
    }
    if (position < count)
    {
        const UInt32 bits = static_cast<UInt32>(tailBits(bitmap + position / 8, count - position));
        storeTail(out + position, count - position, halvesOf(lowerHalf(spread(bits))));
    }
}

/// The table from codes to values in registers, in parts of 16 values, each part in both halves of a vector:
/// one part for the codes of up to 4 bits, and 2, 4 and 8 parts for the codes of 5, 6 and 7 bits.
template <size_t DEPTH>
struct ValuesOfCodes
{
    static constexpr size_t NUM_PARTS = DEPTH <= 4 ? 1 : (size_t(1) << (DEPTH - 4));

    __m256i parts[8] = {};

    ALWAYS_INLINE explicit ValuesOfCodes(const UInt8 * values)
    {
        for (size_t i = 0; i < NUM_PARTS; ++i)
            parts[i] = loadIntoBothHalves(values + 16 * i);
    }

    /// A lookup takes a value of one part by the lower 4 bits of the code. For more bits, the values of two parts
    /// are looked up and one of them is taken by the next bit of the code, and so on up the tree of the parts.
    /// The blend takes by the top bit of a byte, so the bits 4, 5 and 6 of the codes are moved there
    /// (the shifts are of lanes of 16 bits, x86-64 has none of bytes: what a byte gets from its neighbour
    /// is below its top bit).
    [[nodiscard]] ALWAYS_INLINE __m256i map(__m256i codes) const
    {
        if constexpr (DEPTH <= 4)
        {
            return _mm256_shuffle_epi8(parts[0], codes);
        }
        else
        {
            const __m256i bit_4 = _mm256_slli_epi16(codes, 3);
            auto pair = [&](size_t i) ALWAYS_INLINE
            {
                return _mm256_blendv_epi8(_mm256_shuffle_epi8(parts[i], codes), _mm256_shuffle_epi8(parts[i + 1], codes), bit_4);
            };
            if constexpr (DEPTH == 5)
            {
                return pair(0);
            }
            else
            {
                const __m256i bit_5 = _mm256_slli_epi16(codes, 2);
                if constexpr (DEPTH == 6)
                {
                    return _mm256_blendv_epi8(pair(0), pair(2), bit_5);
                }
                else
                {
                    const __m256i bit_6 = _mm256_slli_epi16(codes, 1);
                    const __m256i lower = _mm256_blendv_epi8(pair(0), pair(2), bit_5);
                    const __m256i upper = _mm256_blendv_epi8(pair(4), pair(6), bit_5);
                    return _mm256_blendv_epi8(lower, upper, bit_6);
                }
            }
        }
    }
};

/// The code INDEX (0 to 7) of every lane of the vertical layout: its DEPTH bits start at the bit INDEX * DEPTH
/// of the number of the lane, whose bytes are the columns, and it continues in the next column when it crosses
/// the end of a byte. `column` gives a column by its number. The shifts are of lanes of 16 bits,
/// and the masks drop what a byte gets from its neighbour.
template <size_t DEPTH, size_t INDEX, typename Column>
ALWAYS_INLINE __m256i cutCode(Column && column)
{
    constexpr size_t FIRST = INDEX * DEPTH / 8;
    constexpr int SHIFT = INDEX * DEPTH % 8;
    constexpr UInt8 MASK = (1 << DEPTH) - 1;
    if constexpr (SHIFT == 0)
    {
        return _mm256_and_si256(column(FIRST), repeatByte(MASK));
    }
    else if constexpr (SHIFT + DEPTH <= 8)
    {
        return _mm256_and_si256(_mm256_srli_epi16(column(FIRST), SHIFT), repeatByte(MASK));
    }
    else
    {
        const __m256i lower_bits = _mm256_and_si256(_mm256_srli_epi16(column(FIRST), SHIFT), repeatByte(0xFF >> SHIFT));
        const __m256i upper_bits
            = _mm256_and_si256(_mm256_slli_epi16(column(FIRST + 1), 8 - SHIFT), repeatByte((0xFF << (8 - SHIFT)) & MASK));
        return _mm256_or_si256(lower_bits, upper_bits);
    }
}

/// The codes of DEPTH bits in blocks of LANES lanes (64 or 16): 64 lanes are two whole vectors, 16 lanes are
/// the lower half of one (its upper half is not loaded and not stored). The column j of a group of lanes
/// is at the distance j * LANES from its first column, and so are its 8 outputs from each other.
/// A block reads its DEPTH * LANES bytes and writes its 8 * LANES values; `count` is a multiple of 8 * LANES.
template <size_t DEPTH, size_t LANES>
ALWAYS_INLINE void unpackVerticalAVX2(UInt8 * out, const UInt8 * input, size_t count, const UInt8 * values)
{
    constexpr size_t WIDTH = LANES == 64 ? 32 : 16;
    /// With 6 or 7 columns, and as many parts of the table, the registers are too few: the columns
    /// are loaded where they are used.
    constexpr bool COLUMNS_IN_REGISTERS = DEPTH < 6;
    const ValuesOfCodes<DEPTH> values_of_codes(values);
    for (; count != 0; count -= 8 * LANES)
    {
        for (size_t group = 0; group < LANES; group += WIDTH)
        {
            auto loadColumn = [&](size_t j) ALWAYS_INLINE
            {
                const UInt8 * const from = input + group + j * LANES;
                return WIDTH == 32 ? load256(from) : _mm256_castsi128_si256(load128(from));
            };
            __m256i columns[8] = {};
            if (COLUMNS_IN_REGISTERS)
                for (size_t j = 0; j < DEPTH; ++j)
                    columns[j] = loadColumn(j);
            auto column = [&](size_t j) ALWAYS_INLINE { return COLUMNS_IN_REGISTERS ? columns[j] : loadColumn(j); };
            auto store = [&](size_t i, __m256i codes) ALWAYS_INLINE
            {
                UInt8 * const to = out + group + i * LANES;
                const __m256i result = values_of_codes.map(codes);
                if (WIDTH == 32)
                    store256(to, result);
                else
                    store128(to, lowerHalf(result));
            };
            store(0, cutCode<DEPTH, 0>(column));
            store(1, cutCode<DEPTH, 1>(column));
            store(2, cutCode<DEPTH, 2>(column));
            store(3, cutCode<DEPTH, 3>(column));
            store(4, cutCode<DEPTH, 4>(column));
            store(5, cutCode<DEPTH, 5>(column));
            store(6, cutCode<DEPTH, 6>(column));
            store(7, cutCode<DEPTH, 7>(column));
        }
        out += 8 * LANES;
        input += DEPTH * LANES;
    }
}

/// The codes of DEPTH bits one after another. 16 codes take 2 * DEPTH bytes, which are loaded as a window
/// of 16 bytes (8 when the codes are at most 4 bits) while the window is inside the block, which has `available`
/// bytes from `input`, and as exactly the bytes of the codes otherwise. Two windows in the halves of a vector
/// give 32 codes at a time.
/// `multipliers` are the multipliers of `NATURAL_INDEXES` for this depth in both halves of a vector. They come
/// as an argument that the caller loads from the table by the depth of the step: with their numbers in sight
/// the compiler replaces the multiplication and the shift by a longer sequence.
template <size_t DEPTH>
ALWAYS_INLINE void unpackNaturalAVX2(
    UInt8 * out, const UInt8 * input, size_t available, size_t count, const UInt8 * values, __m256i multipliers)
{
    const NaturalIndexes & indexes = NATURAL_INDEXES.of_depth[DEPTH];
    const __m256i first_bytes = loadIntoBothHalves(indexes.bytes[0]);
    const __m256i second_bytes = loadIntoBothHalves(indexes.bytes[1]);
    const ValuesOfCodes<DEPTH> values_of_codes(values);

    /// The 16 codes of the window in each half of the vector.
    auto decode = [&](__m256i windows) ALWAYS_INLINE
    {
        const __m256i first
            = _mm256_srli_epi16(_mm256_mullo_epi16(_mm256_shuffle_epi8(windows, first_bytes), multipliers), 16 - DEPTH);
        const __m256i second
            = _mm256_srli_epi16(_mm256_mullo_epi16(_mm256_shuffle_epi8(windows, second_bytes), multipliers), 16 - DEPTH);
        /// The lower bytes of the lanes of 16 bits; the upper bytes are zero.
        return values_of_codes.map(_mm256_packus_epi16(first, second));
    };

    constexpr size_t WINDOW_SIZE = DEPTH <= 4 ? 8 : 16;
    auto loadWindow = [&](const UInt8 * from) ALWAYS_INLINE
    {
        return DEPTH <= 4 ? _mm_loadl_epi64(reinterpret_cast<const __m128i_u *>(from)) : load128(from);
    };

    while (count >= 32 && available >= 2 * DEPTH + WINDOW_SIZE)
    {
        const __m256i windows
            = _mm256_inserti128_si256(_mm256_castsi128_si256(loadWindow(input)), loadWindow(input + 2 * DEPTH), 1);
        store256(out, decode(windows));
        out += 32;
        input += 4 * DEPTH;
        available -= 4 * DEPTH;
        count -= 32;
    }
    /// The last codes, and the groups whose window would pass the end of the block.
    while (count != 0)
    {
        const __m128i window = available >= WINDOW_SIZE
            ? loadWindow(input)
            : vectorOf(loadExactly(input, (std::min<size_t>(count, 16) * DEPTH + 7) >> 3));
        const __m128i result = lowerHalf(decode(_mm256_castsi128_si256(window)));
        if (count < 16)
        {
            storeTail(out, count, halvesOf(result));
            return;
        }
        store128(out, result);
        out += 16;
        input += 2 * DEPTH;
        available -= 2 * DEPTH;
        count -= 16;
    }
}

template <size_t LANES>
ALWAYS_INLINE void unpackVerticalAVX2(const Step & step)
{
    switch (step.depth)
    {
        case 2: unpackVerticalAVX2<2, LANES>(step.out, step.input, step.count, step.values); break;
        case 3: unpackVerticalAVX2<3, LANES>(step.out, step.input, step.count, step.values); break;
        case 4: unpackVerticalAVX2<4, LANES>(step.out, step.input, step.count, step.values); break;
        case 5: unpackVerticalAVX2<5, LANES>(step.out, step.input, step.count, step.values); break;
        case 6: unpackVerticalAVX2<6, LANES>(step.out, step.input, step.count, step.values); break;
        default: unpackVerticalAVX2<7, LANES>(step.out, step.input, step.count, step.values); break;
    }
}

ALWAYS_INLINE void unpackNaturalAVX2(const Step & step, const UInt8 * input_end)
{
    const size_t available = static_cast<size_t>(input_end - step.input);
    const __m256i multipliers = loadIntoBothHalves(NATURAL_INDEXES.of_depth[step.depth].multipliers);
    switch (step.depth)
    {
        case 2: unpackNaturalAVX2<2>(step.out, step.input, available, step.count, step.values, multipliers); break;
        case 3: unpackNaturalAVX2<3>(step.out, step.input, available, step.count, step.values, multipliers); break;
        case 4: unpackNaturalAVX2<4>(step.out, step.input, available, step.count, step.values, multipliers); break;
        case 5: unpackNaturalAVX2<5>(step.out, step.input, available, step.count, step.values, multipliers); break;
        case 6: unpackNaturalAVX2<6>(step.out, step.input, available, step.count, step.values, multipliers); break;
        default: unpackNaturalAVX2<7>(step.out, step.input, available, step.count, step.values, multipliers); break;
    }
}

bool executeAVX2(const Program & program)
{
    for (size_t i = 0; i < program.num_steps; ++i)
    {
        const Step & step = program.steps[i];
        switch (step.kind)
        {
            case StepKind::MERGE:
                if (!mergeAVX2<true>(step.out, step.count, step.input, step.left, step.right, 0, step.right_count))
                    return false;
                break;
            case StepKind::MERGE_WITH_VALUE:
                if (!mergeAVX2<false>(step.out, step.count, step.input, step.right, step.right, step.left_value, step.right_count))
                    return false;
                break;
            case StepKind::SELECT:
                selectAVX2(step.out, step.count, step.input, step.left_value, step.right_value);
                break;
            case StepKind::VERTICAL_512:
                unpackVerticalAVX2<64>(step);
                break;
            case StepKind::VERTICAL_128:
                unpackVerticalAVX2<16>(step);
                break;
            case StepKind::NATURAL:
                unpackNaturalAVX2(step, program.input_end);
                break;
            case StepKind::COPY:
                memcpy(step.out, step.input, step.count);
                break;
        }
    }
    return true;
}

#endif


#if MINLZ_PIVCO_AVX512

/// The kernel for x86-64 with AVX-512, a port of the decoder of `pivco/kernel/avx512.rs`. It needs the VBMI
/// and VBMI2 extensions (and BMI2), which the level `x86_64_icelake` has.
/// A merge is one instruction for the 64 values of a child: `vpexpandb` puts the next values of the child into the lanes
/// of its bits of the bitmap. The codes are mapped to values 64 at a time by `vpermb`, a lookup in a table of up to
/// 64 bytes (or of 128 bytes in its form with two tables), and the codes that follow one another are cut out
/// by `vpmultishiftqb`.
/// Its writes are exact, and its reads of the block stay inside the region of the step: the ends are loaded and
/// stored under a mask, which does not touch the other bytes. Its merges load 64 bytes at the cursor of a child,
/// which is up to 63 bytes past the values of the child.

/// The tables of the kernel for the codes that follow one another, for every depth from 2 to 7.
struct IndexesAVX512
{
    /// For 64 codes: the 8 bytes from the byte depth * k of the codes go to the word k,
    /// which then has the codes from 8 * k to 8 * k + 7, the first one from its lowest bit.
    alignas(64) UInt8 natural_bytes[8][64];
    /// The bits of a word where its 8 codes start, a byte for a code: the control of `vpmultishiftqb`.
    UInt64 natural_shifts[8];
};

constexpr IndexesAVX512 INDEXES_AVX512 = []
{
    IndexesAVX512 result{};
    for (size_t depth = 2; depth <= 7; ++depth)
    {
        for (size_t i = 0; i < 64; ++i)
            result.natural_bytes[depth][i] = static_cast<UInt8>(depth * (i / 8) + i % 8);
        for (size_t code = 0; code < 8; ++code)
            result.natural_shifts[depth] |= static_cast<UInt64>(depth * code) << (8 * code);
    }
    return result;
}();

BEGIN_X86_64_ICELAKE_SPECIFIC_CODE

ALWAYS_INLINE __m512i load512(const UInt8 * p) { return _mm512_loadu_si512(p); }
ALWAYS_INLINE void store512(UInt8 * p, __m512i v) { _mm512_storeu_si512(p, v); }

/// The lower `count` (0 to 64) bits of a word: the mask of the lower `count` lanes of a vector.
ALWAYS_INLINE UInt64 lowerBits(size_t count) { return _bzhi_u64(~0ULL, count); }

/// Keeps a vector in a register, by an empty piece of assembly that the compiler does not see through.
/// The operands of `vpexpandb` go through it. Without it the compiler merges the load of the values of a child
/// into the instruction, and replaces the expansion into a zeroed register by the form of the instruction that
/// zeroes the other lanes itself. Both forms are slow on AMD Zen 4 and Zen 5, as the reference measured:
/// the form with a memory operand is slower by itself (a merge took 1.44 times longer),
/// and the zeroing form waits for the previous value of its destination.
ALWAYS_INLINE __m512i keepInRegister(__m512i vector)
{
    __asm__("" : "+v"(vector));
    return vector;
}

/// The bits of a bitmap below `count` (1 to 63), reading exactly its (count + 7) / 8 bytes.
ALWAYS_INLINE UInt64 tailBitsAVX512(const UInt8 * bitmap, size_t count)
{
    const __m128i bytes = _mm_maskz_loadu_epi8(static_cast<__mmask16>(lowerBits((count + 7) >> 3)), bitmap);
    return static_cast<UInt64>(_mm_cvtsi128_si64(bytes)) & lowerBits(count);
}

/// The 64 bytes at the cursor of a child of a merge, which are the values that the child has left and what is
/// in the arena after them: see `mergeAVX512` for the bound.
/// The bytes after the values may never have been written. An expansion does not use them, but MemorySanitizer
/// does not know that: it wants every byte of a vector that goes through `keepInRegister` or into `vpexpandb`
/// to be initialized, whatever the mask is. So under it the 64 bytes are declared initialized before they are loaded.
/// (Loading under a mask only the values that an expansion takes needs no such declaration for a valid block,
/// but a merge was up to 1.4 times slower with it on an Intel Xeon 8488C.)
ALWAYS_INLINE __m512i loadValuesOfChild(const UInt8 * cursor)
{
    __msan_unpoison(cursor, 64);
    return keepInRegister(load512(cursor));
}

/// 64 values of a merge: the next values of the right child in the lanes of `right_lanes`, and in the lanes
/// of `left_lanes` the next values of the left child (`TWO_CHILDREN`) or what `left_values` has there.
/// It loads 64 bytes at `right`, and at `left` if `TWO_CHILDREN`.
template <bool TWO_CHILDREN>
ALWAYS_INLINE __m512i expandAVX512(UInt64 right_lanes, UInt64 left_lanes, const UInt8 * left, const UInt8 * right, __m512i left_values)
{
    __m512i result = left_values;
    if (TWO_CHILDREN)
        result = _mm512_mask_expand_epi8(keepInRegister(_mm512_setzero_si512()), left_lanes, loadValuesOfChild(left));
    return _mm512_mask_expand_epi8(result, right_lanes, loadValuesOfChild(right));
}

/// The merge of two children (`TWO_CHILDREN`), or of the right child and the value of the left leaf.
/// Returns false if the bitmap does not have `right_count` set bits.
///
/// The 64 values of each child at its cursor are loaded before the 64 outputs (or the last `count % 64` ones) are
/// stored, which keeps a child that lies in the tail of the output safe. The cursors are at most the output position,
/// which is below `count` at every load, so a load ends at most 63 bytes past `count` bytes of the child:
/// inside `ARENA_SLACK`. An expansion uses as many of the loaded bytes as its mask has bits, so for a bitmap
/// with the right number of set bits the bytes past the values of the child are not used; for another bitmap
/// they can get into the output, and the merge returns false.
template <bool TWO_CHILDREN>
ALWAYS_INLINE bool mergeAVX512(
    UInt8 * out, size_t count, const UInt8 * bitmap, const UInt8 * left, const UInt8 * right, UInt8 left_value, size_t right_count)
{
    static_assert(ARENA_SLACK >= 63);
    const __m512i left_values = _mm512_set1_epi8(static_cast<char>(left_value));
    const UInt8 * const right_begin = right;

    /// 64 values for the 8 bytes of the bitmap.
    auto merge64 = [&]() ALWAYS_INLINE
    {
        const UInt64 bits = load64(bitmap);
        store512(out, expandAVX512<TWO_CHILDREN>(bits, ~bits, left, right, left_values));
        const size_t from_right = static_cast<size_t>(std::popcount(bits));
        left += 64 - from_right;
        right += from_right;
        out += 64;
        bitmap += 8;
    };

    for (size_t pairs = count >> 7; pairs != 0; --pairs)
    {
        merge64();
        merge64();
    }
    if (count & 64)
        merge64();
    if (const size_t remaining = count & 63)
    {
        const UInt64 lanes = lowerBits(remaining);
        const UInt64 bits = tailBitsAVX512(bitmap, remaining);
        _mm512_mask_storeu_epi8(out, lanes, expandAVX512<TWO_CHILDREN>(bits, ~bits & lanes, left, right, left_values));
        right += std::popcount(bits);
    }
    return static_cast<size_t>(right - right_begin) == right_count;
}

/// out[j] = bit j ? right_value : left_value: the bitmap is the mask of a blend.
ALWAYS_INLINE void selectAVX512(UInt8 * out, size_t count, const UInt8 * bitmap, UInt8 left_value, UInt8 right_value)
{
    const __m512i left_values = _mm512_set1_epi8(static_cast<char>(left_value));
    const __m512i right_values = _mm512_set1_epi8(static_cast<char>(right_value));
    for (; count >= 64; count -= 64)
    {
        store512(out, _mm512_mask_blend_epi8(load64(bitmap), left_values, right_values));
        out += 64;
        bitmap += 8;
    }
    if (count != 0)
        _mm512_mask_storeu_epi8(
            out, lowerBits(count), _mm512_mask_blend_epi8(tailBitsAVX512(bitmap, count), left_values, right_values));
}

/// The table from codes to values in registers. For the codes of up to 5 bits it is the 2^DEPTH values repeated
/// over a vector, for 6 bits it is 64 values, and for 7 bits it is 128 values in two vectors.
/// A lookup takes as many of the lower bits of a byte as the number of the values in its table has,
/// so the codes may have other bits above them. Exactly 2^DEPTH bytes of `values` are read.
template <size_t DEPTH>
struct ValuesOfCodesAVX512
{
    __m512i low;
    __m512i high;

    ALWAYS_INLINE explicit ValuesOfCodesAVX512(const UInt8 * values)
    {
        /// The 4, 8, 16 or 32 values are repeated by the load itself. (The reference loads them under a mask
        /// and repeats them by a lookup: the same vector with more instructions.)
        if constexpr (DEPTH == 2)
            low = _mm512_set1_epi32(static_cast<int>(unalignedLoadLittleEndian<UInt32>(values)));
        else if constexpr (DEPTH == 3)
            low = _mm512_set1_epi64(static_cast<Int64>(unalignedLoadLittleEndian<UInt64>(values)));
        else if constexpr (DEPTH == 4)
            low = _mm512_broadcast_i32x4(_mm_loadu_si128(reinterpret_cast<const __m128i_u *>(values)));
        else if constexpr (DEPTH == 5)
            low = _mm512_broadcast_i64x4(_mm256_loadu_si256(reinterpret_cast<const __m256i_u *>(values)));
        else
            low = load512(values);
        high = DEPTH == 7 ? load512(values + 64) : low;
    }

    [[nodiscard]] ALWAYS_INLINE __m512i map(__m512i codes) const
    {
        if constexpr (DEPTH == 7)
            return _mm512_permutex2var_epi8(low, codes, high);
        else
            return _mm512_permutexvar_epi8(codes, low);
    }

    /// 16 codes: the lookup is as wide as the table needs, 16 bytes for the codes of up to 4 bits and 32 bytes
    /// for 5 bits (the table repeats, so its first bytes are a table too).
    [[nodiscard]] ALWAYS_INLINE __m128i map(__m128i codes) const
    {
        if constexpr (DEPTH >= 6)
            return _mm512_castsi512_si128(map(_mm512_castsi128_si512(codes)));
        else if constexpr (DEPTH == 5)
            return _mm256_castsi256_si128(_mm256_permutexvar_epi8(_mm256_castsi128_si256(codes), _mm512_castsi512_si256(low)));
        else
            return _mm_permutexvar_epi8(codes, _mm512_castsi512_si128(low));
    }
};

/// A row of a block of the vertical layout is a vector: of 64 bytes for the blocks of 64 lanes,
/// of 16 bytes for the blocks of 16 lanes.
template <typename Row>
ALWAYS_INLINE Row loadRow(const UInt8 * p)
{
    if constexpr (sizeof(Row) == 64)
        return _mm512_loadu_si512(p);
    else
        return _mm_loadu_si128(reinterpret_cast<const __m128i_u *>(p));
}

ALWAYS_INLINE void storeRow(UInt8 * p, __m512i row) { _mm512_storeu_si512(p, row); }

ALWAYS_INLINE void storeRow(UInt8 * p, __m128i row)
{
    _mm_storeu_si128(reinterpret_cast<__m128i_u *>(p), row);
    /// Keeps the stores of 16 bytes apart, by an empty piece of assembly that may touch the memory as far as
    /// the compiler knows. Without it the compiler joins the rows of the codes of 5 to 7 bits, which are the lower
    /// parts of wider lookups, into stores of 64 bytes, and the instructions that put the rows together compete
    /// with the lookups for the same port of the CPU: three blocks of such codes took 1.1 to 1.2 times longer.
    __asm__("" : : : "memory");
}

/// The shifts are of lanes of 16 bits, x86-64 has none of bytes: a byte gets bits of its neighbour.
ALWAYS_INLINE __m512i shiftRight16(__m512i row, unsigned shift) { return _mm512_srli_epi16(row, shift); }
ALWAYS_INLINE __m128i shiftRight16(__m128i row, unsigned shift) { return _mm_srli_epi16(row, static_cast<int>(shift)); }
ALWAYS_INLINE __m512i shiftLeft16(__m512i row, unsigned shift) { return _mm512_slli_epi16(row, shift); }
ALWAYS_INLINE __m128i shiftLeft16(__m128i row, unsigned shift) { return _mm_slli_epi16(row, static_cast<int>(shift)); }

/// The bits of `a` where the bits of `mask` (the same in every byte) are set, and the bits of `b` elsewhere.
ALWAYS_INLINE __m512i selectBits(__m512i a, __m512i b, UInt8 mask)
{
    return _mm512_ternarylogic_epi32(a, b, _mm512_set1_epi8(static_cast<char>(mask)), 0xE4);
}

ALWAYS_INLINE __m128i selectBits(__m128i a, __m128i b, UInt8 mask)
{
    return _mm_ternarylogic_epi32(a, b, _mm_set1_epi8(static_cast<char>(mask)), 0xE4);
}

/// The code INDEX (0 to 7) of every lane of the vertical layout, with other bits above it: its DEPTH bits start
/// at the bit INDEX * DEPTH of the number of the lane, whose bytes are the columns, and it continues in the next column
/// when it crosses the end of a byte. Then its lower bits come from the top of one column and its upper bits
/// from the bottom of the next one: the shifts leave bits of the neighbours of the bytes in the other places.
template <size_t DEPTH, size_t INDEX, typename Row>
ALWAYS_INLINE Row cutCodeAVX512(const Row * columns)
{
    constexpr size_t FIRST = INDEX * DEPTH / 8;
    constexpr unsigned SHIFT = INDEX * DEPTH % 8;
    if constexpr (SHIFT == 0)
        return columns[FIRST];
    else if constexpr (SHIFT + DEPTH <= 8)
        return shiftRight16(columns[FIRST], SHIFT);
    else
        return selectBits(shiftRight16(columns[FIRST], SHIFT), shiftLeft16(columns[FIRST + 1], 8 - SHIFT), 0xFF >> SHIFT);
}

/// The codes of DEPTH bits in blocks whose rows are of the type `Row`, of 64 or 16 lanes. The column j of a block
/// is at the distance j * LANES from its first column, and so are its 8 rows of outputs from each other.
/// A block reads its DEPTH * LANES bytes and writes its 8 * LANES values; `count` is a multiple of 8 * LANES.
template <size_t DEPTH, typename Row>
ALWAYS_INLINE void unpackVerticalAVX512(UInt8 * out, const UInt8 * input, size_t count, const UInt8 * values)
{
    constexpr size_t LANES = sizeof(Row);
    const ValuesOfCodesAVX512<DEPTH> values_of_codes(values);
    for (; count != 0; count -= 8 * LANES)
    {
        Row columns[DEPTH];
        for (size_t j = 0; j < DEPTH; ++j)
            columns[j] = loadRow<Row>(input + j * LANES);
        storeRow(out, values_of_codes.map(cutCodeAVX512<DEPTH, 0>(columns)));
        storeRow(out + LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 1>(columns)));
        storeRow(out + 2 * LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 2>(columns)));
        storeRow(out + 3 * LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 3>(columns)));
        storeRow(out + 4 * LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 4>(columns)));
        storeRow(out + 5 * LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 5>(columns)));
        storeRow(out + 6 * LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 6>(columns)));
        storeRow(out + 7 * LANES, values_of_codes.map(cutCodeAVX512<DEPTH, 7>(columns)));
        out += 8 * LANES;
        input += DEPTH * LANES;
    }
}

/// The codes of DEPTH bits one after another, 64 at a time: they are 8 * DEPTH bytes, which are loaded under a mask,
/// as are the (count * DEPTH + 7) / 8 bytes of the last `count` codes, and these values are stored under a mask.
/// So exactly the bytes of the codes are read.
template <size_t DEPTH>
ALWAYS_INLINE void unpackNaturalAVX512(UInt8 * out, const UInt8 * input, size_t count, const UInt8 * values)
{
    const ValuesOfCodesAVX512<DEPTH> values_of_codes(values);
    const __m512i bytes_of_words = load512(INDEXES_AVX512.natural_bytes[DEPTH]);
    const __m512i shifts = _mm512_set1_epi64(static_cast<Int64>(INDEXES_AVX512.natural_shifts[DEPTH]));

    /// The 64 values of the codes in the first 8 * DEPTH bytes of the vector.
    auto decode = [&](__m512i codes) ALWAYS_INLINE
    {
        return values_of_codes.map(_mm512_multishift_epi64_epi8(shifts, _mm512_permutexvar_epi8(bytes_of_words, codes)));
    };

    const UInt64 bytes_of_64_codes = lowerBits(8 * DEPTH);
    for (; count >= 64; count -= 64)
    {
        store512(out, decode(_mm512_maskz_loadu_epi8(bytes_of_64_codes, input)));
        out += 64;
        input += 8 * DEPTH;
    }
    if (count != 0)
        _mm512_mask_storeu_epi8(
            out, lowerBits(count), decode(_mm512_maskz_loadu_epi8(lowerBits((count * DEPTH + 7) >> 3), input)));
}

template <typename Row>
ALWAYS_INLINE void unpackVerticalAVX512(const Step & step)
{
    switch (step.depth)
    {
        case 2: unpackVerticalAVX512<2, Row>(step.out, step.input, step.count, step.values); break;
        case 3: unpackVerticalAVX512<3, Row>(step.out, step.input, step.count, step.values); break;
        case 4: unpackVerticalAVX512<4, Row>(step.out, step.input, step.count, step.values); break;
        case 5: unpackVerticalAVX512<5, Row>(step.out, step.input, step.count, step.values); break;
        case 6: unpackVerticalAVX512<6, Row>(step.out, step.input, step.count, step.values); break;
        default: unpackVerticalAVX512<7, Row>(step.out, step.input, step.count, step.values); break;
    }
}

ALWAYS_INLINE void unpackNaturalAVX512(const Step & step)
{
    switch (step.depth)
    {
        case 2: unpackNaturalAVX512<2>(step.out, step.input, step.count, step.values); break;
        case 3: unpackNaturalAVX512<3>(step.out, step.input, step.count, step.values); break;
        case 4: unpackNaturalAVX512<4>(step.out, step.input, step.count, step.values); break;
        case 5: unpackNaturalAVX512<5>(step.out, step.input, step.count, step.values); break;
        case 6: unpackNaturalAVX512<6>(step.out, step.input, step.count, step.values); break;
        default: unpackNaturalAVX512<7>(step.out, step.input, step.count, step.values); break;
    }
}

bool executeAVX512(const Program & program)
{
    for (size_t i = 0; i < program.num_steps; ++i)
    {
        const Step & step = program.steps[i];
        switch (step.kind)
        {
            case StepKind::MERGE:
                if (!mergeAVX512<true>(step.out, step.count, step.input, step.left, step.right, 0, step.right_count))
                    return false;
                break;
            case StepKind::MERGE_WITH_VALUE:
                if (!mergeAVX512<false>(step.out, step.count, step.input, step.right, step.right, step.left_value, step.right_count))
                    return false;
                break;
            case StepKind::SELECT:
                selectAVX512(step.out, step.count, step.input, step.left_value, step.right_value);
                break;
            case StepKind::VERTICAL_512:
                unpackVerticalAVX512<__m512i>(step);
                break;
            case StepKind::VERTICAL_128:
                unpackVerticalAVX512<__m128i>(step);
                break;
            case StepKind::NATURAL:
                unpackNaturalAVX512(step);
                break;
            case StepKind::COPY:
                memcpy(step.out, step.input, step.count);
                break;
        }
    }
    return true;
}

END_TARGET_SPECIFIC_CODE

#endif


/// The kernel with AVX-512 if the CPU that the code runs on has it, which is one check for a block,
/// and otherwise the kernel of the CPU that the code is compiled for.
ALWAYS_INLINE bool execute(const Program & program)
{
#if MINLZ_PIVCO_AVX512
    if (isArchSupported(TargetArch::x86_64_icelake))
        return executeAVX512(program);
#endif
#if MINLZ_PIVCO_NEON
    return executeNEON(program);
#elif MINLZ_PIVCO_AVX2
    return executeAVX2(program);
#else
    return executeGeneric(program);
#endif
}


/// Checks that the bits of the last byte of a region of `bits` bits that are past its end are zero.
ALWAYS_INLINE bool hasZeroPadding(UInt8 last, size_t bits)
{
    const size_t used = bits & 7;
    return used == 0 || (last >> used) == 0;
}

bool isZero(const UInt8 * data, size_t size)
{
    UInt8 combined = 0;
    for (size_t i = 0; i < size; ++i)
        combined |= data[i];
    return combined == 0;
}

/// Reads and checks a block, and writes its steps.
class Planner
{
public:
    Planner(const Table & table_, const UInt8 * input_, size_t input_size_, Step * steps_, UInt8 * arena_, size_t arena_size_, UInt8 * dst_)
        : table(table_)
        , input(input_)
        , input_size(input_size_)
        , steps(steps_)
        , arena(arena_)
        , arena_size(arena_size_)
        , dst(dst_)
    {
    }

    /// Returns false if the block is not valid. The bitmaps of the merges are not counted here: the kernel does it.
    bool plan(size_t count)
    {
        return node(0, count, 0, 0, true) && position == input_size;
    }

    [[nodiscard]] size_t numSteps() const { return num_steps; }

private:
    const Table & table;
    /// The block and the position of the next region in it.
    const UInt8 * const input;
    const size_t input_size;
    size_t position = 0;
    Step * const steps;
    size_t num_steps = 0;
    /// The arena without its slack: twice the number of values of the block.
    UInt8 * const arena;
    const size_t arena_size;
    UInt8 * const dst;

    /// Whether `count` bytes at the offset are inside the arena.
    [[nodiscard]] bool isInArena(size_t offset, size_t count) const { return offset + count <= arena_size; }

    Step * newStep()
    {
        if (num_steps >= MAX_STEPS)
            return nullptr;
        Step * res = &steps[num_steps];
        ++num_steps;
        return res;
    }

    /// Reads the number of the values that go right.
    bool readRightCount(size_t count, size_t & right_count)
    {
        if (input_size - position < 2)
            return false;
        right_count = unalignedLoadLittleEndian<UInt16>(input + position);
        position += 2;
        return right_count <= count;
    }

    /// Reads a bitmap of `count` bits (at least one). Its set bits are counted when the steps run.
    const UInt8 * readBitmap(size_t count)
    {
        const size_t size = (count + 7) >> 3;
        if (input_size - position < size)
            return nullptr;
        const UInt8 * bitmap = input + position;
        position += size;
        if (!hasZeroPadding(input[position - 1], count))
            return nullptr;
        return bitmap;
    }

    /// The subtree of the record that holds `count` values, which go to the offset `out` of the arena,
    /// with the place at the offset `partner` for the values of its smaller children.
    /// The root writes to the destination and puts its children at the start of the arena.
    ///
    /// A node that is not the root uses the `count` bytes at `out` and at most `count` bytes at `partner`,
    /// both inside the first 2 * n bytes of the arena for a block of n values, and `out + 2 * count <= 2 * n`:
    /// this holds for the children of the root, whose places are (0, larger) and (larger, n), and passes from
    /// a node to its children. So a child, which is at most `count` bytes into the place of its node,
    /// is readable for `count` bytes, as the merges need.
    bool node(size_t record_index, size_t count, size_t out, size_t partner, bool root) /// NOLINT(misc-no-recursion)
    {
        if (count == 0)
            return true;

        const Record & record = table.records[record_index];
        const UInt8 kind = record.kind();
        if (!root && !isInArena(out, count))
            return false;
        UInt8 * const out_begin = root ? dst : arena + out;

        if (kind == KIND_FLAT)
            return flat(record, count, out_begin);

        Step step{};
        step.count = static_cast<UInt32>(count);
        step.out = out_begin;

        if (kind == KIND_BOTH)
        {
            const UInt8 * bitmap = readBitmap(count);
            if (!bitmap)
                return false;
            step.kind = StepKind::SELECT;
            step.input = bitmap;
            step.left_value = table.rank_to_value[record.param];
            step.right_value = table.rank_to_value[static_cast<size_t>(record.param) + 1];
            /// The two leaves have one value only in the table of a single value, and its bitmaps are zeros.
            if (step.left_value == step.right_value && !isZero(bitmap, (count + 7) >> 3))
                return false;
        }
        else
        {
            size_t right_count = 0;
            if (!readRightCount(count, right_count))
                return false;
            const size_t left_count = count - right_count;
            step.right_count = static_cast<UInt32>(right_count);

            if (kind == KIND_LEAF_LEFT)
            {
                /// The right child decodes in place, into the tail of the output.
                const size_t right_out = root ? 0 : out + left_count;
                const size_t right_partner = root ? right_count : partner;
                if (!node(record_index + 1, right_count, right_out, right_partner, false))
                    return false;
                if (!isInArena(right_out, count))
                    return false;
                step.kind = StepKind::MERGE_WITH_VALUE;
                step.left_value = table.rank_to_value[record.param];
                step.right = arena + right_out;
            }
            else
            {
                /// The larger child, which is the first one in the block (the left one if they are equal),
                /// decodes in place into the tail of the output, the smaller one into the partner place.
                const bool right_is_first = right_count > left_count;
                const size_t left_record = record_index + 1;
                const size_t right_record = record_index + record.right;
                const size_t first_count = right_is_first ? right_count : left_count;
                const size_t second_count = count - first_count;
                const size_t first_out = root ? 0 : out + second_count;
                const size_t first_partner = root ? first_count : partner;
                const size_t second_out = root ? first_count : partner;
                const size_t second_partner = root ? count : out;
                if (!node(right_is_first ? right_record : left_record, first_count, first_out, first_partner, false)
                    || !node(right_is_first ? left_record : right_record, second_count, second_out, second_partner, false))
                    return false;
                if (!isInArena(first_out, count) || !isInArena(second_out, count))
                    return false;
                step.kind = StepKind::MERGE;
                step.left = arena + (right_is_first ? second_out : first_out);
                step.right = arena + (right_is_first ? first_out : second_out);
            }

            const UInt8 * bitmap = readBitmap(count);
            if (!bitmap)
                return false;
            step.input = bitmap;
        }

        Step * place = newStep();
        if (!place)
            return false;
        *place = step;
        return true;
    }

    /// Reads the codes of a subtree with all leaves at one depth and writes a step for each part of their layout:
    /// blocks of 512 codes, then blocks of 128 codes, then the rest one after another.
    /// Codes of 8 bits are the values themselves: such a subtree is the whole tree of all 256 values.
    bool flat(const Record & record, size_t count, UInt8 * out)
    {
        const size_t depth = record.flatDepth();
        chassert(depth >= 2 && depth <= 8);
        const size_t size = (count * depth + 7) >> 3;
        if (input_size - position < size)
            return false;
        const UInt8 * codes = input + position;
        position += size;
        if (!hasZeroPadding(input[position - 1], count * depth))
            return false;

        Step step{};
        step.depth = static_cast<UInt8>(depth);
        step.values = table.rank_to_value + record.param;

        if (depth == 8)
        {
            Step * place = newStep();
            if (!place)
                return false;
            step.kind = StepKind::COPY;
            step.count = static_cast<UInt32>(count);
            step.out = out;
            step.input = codes;
            *place = step;
            return true;
        }

        const size_t in_blocks_of_512 = count & ~static_cast<size_t>(511);
        const size_t in_blocks_of_128 = (count - in_blocks_of_512) & ~static_cast<size_t>(127);
        const size_t parts[3] = {in_blocks_of_512, in_blocks_of_128, count - in_blocks_of_512 - in_blocks_of_128};
        static constexpr StepKind KINDS[3] = {StepKind::VERTICAL_512, StepKind::VERTICAL_128, StepKind::NATURAL};
        for (size_t i = 0; i < 3; ++i)
        {
            if (parts[i] == 0)
                continue;
            Step * place = newStep();
            if (!place)
                return false;
            step.kind = KINDS[i];
            step.count = static_cast<UInt32>(parts[i]);
            step.out = out;
            step.input = codes;
            *place = step;
            /// The first two parts are whole bytes.
            codes += parts[i] * depth / 8;
            out += parts[i];
        }
        return true;
    }
};

static_assert(decoderScratchSize(0) == ARENA_SLACK);

}


bool decode(UInt8 * dst, size_t count, const UInt8 * src, size_t src_size, const Table & table, UInt8 * scratch)
{
    if (count == 0 || count > MAX_BLOCK_SIZE || !table.valid())
        return false;

    /// About 21 KB of stack, of which a block uses as many steps as the coding tree has nodes.
    Step steps[MAX_STEPS];
    Planner planner(table, src, src_size, steps, scratch, 2 * count, dst);
    if (!planner.plan(count))
        return false;

    return execute(Program{.steps = steps, .num_steps = planner.numSteps(), .input_end = src + src_size});
}

}
