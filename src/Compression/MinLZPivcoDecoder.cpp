#include <Compression/MinLZPivco.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>

/// `MINLZ_FORCE_GENERIC_KERNELS` is for the tests only: it builds the portable kernels on every architecture.
#if defined(__aarch64__) && defined(__ARM_NEON) && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <arm_neon.h>
#    define MINLZ_PIVCO_NEON 1
#else
#    define MINLZ_PIVCO_NEON 0
#endif

/** The decoder of pivco blocks, a port of the decoder of the `minlz` crate ("the reference"):
  * `pivco/decode.rs`, `pivco/kernel/generic_exec.rs` and the decoder of `pivco/kernel/neon.rs`.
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

/// The kernels load up to this many bytes past the values of a child in the arena (the NEON merges load 15 more,
/// the kernels with wider vectors that may come will load up to 63 more).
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
  *   as long as it reads the 16 (or fewer) values of its children before it writes the outputs made of them.
  */
struct Program
{
    const Step * steps;
    size_t num_steps;
    const UInt8 * input_end;
};

ALWAYS_INLINE UInt64 load64(const UInt8 * p) { return unalignedLoad<UInt64>(p); }
ALWAYS_INLINE void store64(UInt8 * p, UInt64 v) { unalignedStore<UInt64>(p, v); }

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


#if MINLZ_PIVCO_NEON

/// The NEON kernel. Its writes are exact, its reads of the block stay inside the block (only the natural codes
/// are read past their region), and its merges load up to 15 bytes past the values of a child.

/// A multiplication that keeps the lower 64 bits on purpose: sums of the bytes of a word.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 multiplyWithWraparound(UInt64 a, UInt64 b) { return a * b; }

ALWAYS_INLINE uint8x16_t loadVector(const UInt8 * p) { return vld1q_u8(reinterpret_cast<const uint8_t *>(p)); }
ALWAYS_INLINE void storeVector(UInt8 * p, uint8x16_t v) { vst1q_u8(reinterpret_cast<uint8_t *>(p), v); }

/// The index vectors of a merge of 16 values. For the bitmap `low | high << 8`, `low[low] - high[high]` has,
/// in the lanes that take a value of the right child, the number of the right values before the lane (0 to 15),
/// and in the lanes that take a left value, 240 minus the number of the left values before the lane.
/// So one table lookup with the index takes the right values and keeps the other lanes (their indexes are out
/// of range), and one lookup with 240 minus the index takes the left values and gives zero in the other lanes.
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

ALWAYS_INLINE uint8x16_t mergeIndex(UInt64 bits)
{
    return vsubq_u8(loadVector(MERGE_INDEXES.low[bits & 0xFF]), loadVector(MERGE_INDEXES.high[(bits >> 8) & 0xFF]));
}

/// The bits of a bitmap below `count` (1 to 15), reading exactly (count + 7) / 8 bytes.
ALWAYS_INLINE UInt64 tailBits(const UInt8 * bitmap, size_t count)
{
    const UInt64 low = bitmap[0];
    const UInt64 high = bitmap[count > 8 ? 1 : 0];
    return (low | (high << 8)) & ((1ULL << count) - 1);
}

/// Stores the lower `count` (0 to 15) bytes of a vector.
ALWAYS_INLINE void storeTail(UInt8 * out, size_t count, uint8x16_t vector)
{
    const uint64x2_t words = vreinterpretq_u64_u8(vector);
    UInt64 word = vgetq_lane_u64(words, 0);
    if (count & 8)
    {
        unalignedStore<UInt64>(out, word);
        out += 8;
        word = vgetq_lane_u64(words, 1);
    }
    if (count & 4)
    {
        unalignedStore<UInt32>(out, static_cast<UInt32>(word));
        out += 4;
        word >>= 32;
    }
    if (count & 2)
    {
        unalignedStore<UInt16>(out, static_cast<UInt16>(word));
        out += 2;
        word >>= 16;
    }
    if (count & 1)
        *out = static_cast<UInt8>(word);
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
        const UInt64 bits = unalignedLoad<UInt16>(bitmap);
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
    storeTail(out + position, count - position, tail);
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
        storeVector(out + position, spread(unalignedLoad<UInt16>(bitmap + position / 8)));
    if (position < count)
        storeTail(out + position, count - position, spread(static_cast<UInt16>(tailBits(bitmap + position / 8, count - position))));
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

/// For 16 codes of `depth` bits one after another: the two bytes that hold each of the codes 0 to 7
/// and 8 to 15 (as indexes for a table lookup that gathers them into lanes of 16 bits),
/// and the shifts to the right that bring the codes down (as the negative counts of a shift to the left).
struct NaturalIndexes
{
    alignas(16) UInt8 bytes[2][16];
    alignas(16) UInt8 shifts[16];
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
        }
    }
    return result;
}();

/// The `count` (1 to 14) bytes at `p` in the lower lanes of a vector, zeros in the other lanes.
ALWAYS_INLINE uint8x16_t loadExactly(const UInt8 * p, size_t count)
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
        high = unalignedLoad<UInt32>(p);
        p += 4;
        shift = 32;
    }
    if (count & 2)
    {
        high |= static_cast<UInt64>(unalignedLoad<UInt16>(p)) << shift;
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
    return vreinterpretq_u8_u64(vcombine_u64(vcreate_u64(low), vcreate_u64(high)));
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
        const uint8x16_t window = available >= 16 ? loadVector(input) : loadExactly(input, (std::min<size_t>(count, 16) * DEPTH + 7) >> 3);
        const uint8x16_t result = decode16(window);
        if (count < 16)
        {
            storeTail(out, count, result);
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


/// The kernel of this CPU. The kernels for x86-64 with AVX2 and AVX-512 will be chosen here, at run time.
ALWAYS_INLINE bool execute(const Program & program)
{
#if MINLZ_PIVCO_NEON
    return executeNEON(program);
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
        return &steps[num_steps++];
    }

    /// Reads the number of the values that go right.
    bool readRightCount(size_t count, size_t & right_count)
    {
        if (input_size - position < 2)
            return false;
        right_count = unalignedLoad<UInt16>(input + position);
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
