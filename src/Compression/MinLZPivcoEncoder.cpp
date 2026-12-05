#include <Compression/MinLZPivco.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>

/// `MINLZ_FORCE_GENERIC_KERNELS` is for the tests only: it runs the portable kernels where there are vector ones.
#if defined(__aarch64__) && defined(__ARM_NEON) && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <arm_neon.h>
#    define MINLZ_PIVCO_NEON 1
#endif

/// The kernels with AVX2 are for the builds whose baseline has it: the usual build for x86-64 is for `x86-64-v3`.
/// A build for an older baseline (`-DX86_ARCH_LEVEL=2`) gets the portable kernels.
#if defined(__AVX2__) && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <immintrin.h>
#    define MINLZ_PIVCO_AVX2 1
#endif

/** The encoder of pivco blocks: the code lengths from a histogram, and the block from the values and a table.
  *
  * The encoder walks the coding tree from the root. At every node it splits the ranks of its values into the ones
  * of the left and of the right subtree, in order, and writes the bitmap of the turns; a subtree with all its
  * leaves at one depth gets the codes of its values instead. The work is in five kernels (`Kernel` below):
  * the translation of the values to ranks, three kinds of partition and the packing of the codes.
  * They are ports of the ones of the reference implementation (the `minlz` crate: `pivco/huffman.rs`,
  * `pivco/encode.rs`, `pivco/kernel/generic.rs`, `generic_pack.rs` and the encoder parts of `neon.rs`
  * and `avx2.rs`).
  */
namespace DB::MinLZ::Pivco
{

namespace
{

/// --- Code lengths ---

/// A value with its count.
struct Leaf
{
    UInt64 count;
    UInt8 value;
};

/// The counts of a tree with more than 2^64 values wrap around, as in the reference: the tree is still a tree.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 addWithWraparound(UInt64 a, UInt64 b) { return a + b; }

/// The sums of the bytes of `x` before every byte, plus `before`, modulo 256: a multiplication adds every byte
/// to all the bytes above it. The sums must be at most 255, or the carry of a sum goes into the sums above it.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 sumsBeforeBytes(UInt64 x, UInt64 before)
{
    return ((x << 8) | before) * 0x0101010101010101ULL;
}

/// A stable sort by the count. `all_bits` has every bit that is set in some count.
/// Any stable sort gives the same order, and the order of equal counts decides the lengths.
void sortLeaves(Leaf * leaves, size_t size, UInt64 all_bits)
{
    /// The bytes of the counts that are not zero in every count: a pass of the radix sort for each.
    const size_t bits = static_cast<size_t>(std::bit_width(all_bits));
    const size_t passes = (bits + 7) / 8;

    /// A pass costs about as much as a few dozen moves of the insertion sort, whatever the number of leaves.
    constexpr size_t INSERTION_SORT_LEAVES_PER_PASS = 8;
    if (size <= INSERTION_SORT_LEAVES_PER_PASS * passes)
    {
        for (size_t i = 1; i < size; ++i)
        {
            Leaf current = leaves[i];
            size_t j = i;
            while (j > 0 && leaves[j - 1].count > current.count)
            {
                leaves[j] = leaves[j - 1];
                --j;
            }
            leaves[j] = current;
        }
        return;
    }

    /// A radix sort from the lowest byte. All the bytes are counted in one pass over the leaves.
    /// The numbers of the leaves in the bins are bytes: only a bin with all 256 leaves wraps around, to zero,
    /// and then every position is zero, which is still the right order.
    UInt8 bins[8][256];
    memset(bins, 0, passes * sizeof(bins[0]));
    for (size_t i = 0; i < size; ++i)
        for (size_t pass = 0; pass < passes; ++pass)
            ++bins[pass][static_cast<UInt8>(leaves[i].count >> (8 * pass))];

    Leaf other[256];
    Leaf * from = leaves;
    Leaf * to = other;
    for (size_t pass = 0; pass < passes; ++pass)
    {
        /// The highest byte has only the values up to the highest bit of the counts.
        const size_t num_bins = pass + 1 < passes ? 256 : (size_t(1) << (bits - 8 * pass));

        /// The position of the first leaf of every bin, eight bins at a time. A position is below the number
        /// of the leaves, so it is a byte; the sum can be 256 only after the last bin with leaves,
        /// where the positions are not used.
        UInt8 positions[256];
        UInt64 before = 0;
        UInt8 largest_count = 0;
        for (size_t bin = 0; bin < num_bins; bin += 8)
        {
            const UInt64 counts = unalignedLoadLittleEndian<UInt64>(bins[pass] + bin);
            const UInt64 sums = sumsBeforeBytes(counts, before);
            unalignedStoreLittleEndian<UInt64>(positions + bin, sums);
            before = ((sums >> 56) + (counts >> 56)) & 0xFF;
        }
        for (size_t bin = 0; bin < num_bins; ++bin)
            largest_count = std::max(largest_count, bins[pass][bin]);

        const UInt32 shift = static_cast<UInt32>(8 * pass);
        if (largest_count >= size / 2)
        {
            /// The position of a bin with most of the leaves is kept in a register:
            /// otherwise every leaf waits for the store of the position of the previous one.
            size_t largest = 0;
            while (bins[pass][largest] != largest_count)
                ++largest;
            size_t position = positions[largest];
            for (size_t i = 0; i < size; ++i)
            {
                const size_t bin = static_cast<UInt8>(from[i].count >> shift);
                if (bin == largest)
                    to[position++] = from[i];
                else
                    to[positions[bin]++] = from[i];
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                to[positions[static_cast<UInt8>(from[i].count >> shift)]++] = from[i];
        }
        std::swap(from, to);
    }

    if (passes % 2 == 1)
        memcpy(leaves, other, size * sizeof(Leaf));
}

/// Makes the lengths at most `MAX_CODE_LENGTH`: the numbers of the codes of every length are adjusted as in DEFLATE,
/// then the lengths are given to the values in the order of their previous length (the ones above the limit
/// together), then of the value. `used` are the values with a length, ascending.
void limitLengths(UInt8 * lengths, const UInt8 * used, size_t num_used)
{
    constexpr size_t LIMIT = MAX_CODE_LENGTH;

    /// The values are counted in four histograms: neighboring values often have the same length.
    UInt8 histogram[4][LIMIT + 2] = {};
    auto clamped = [&](UInt8 value) { return std::min<size_t>(lengths[value], LIMIT + 1); };
    size_t i = 0;
    for (; i + 4 <= num_used; i += 4)
    {
        ++histogram[0][clamped(used[i])];
        ++histogram[1][clamped(used[i + 1])];
        ++histogram[2][clamped(used[i + 2])];
        ++histogram[3][clamped(used[i + 3])];
    }
    for (; i < num_used; ++i)
        ++histogram[0][clamped(used[i])];

    size_t count[LIMIT + 2] = {};
    for (size_t length = 1; length <= LIMIT + 1; ++length)
    {
        const size_t of_length = static_cast<size_t>(histogram[0][length]) + histogram[1][length] + histogram[2][length]
            + histogram[3][length];
        count[std::min(length, LIMIT)] += of_length;
    }

    /// The order in which the values get the new lengths: its bins are the counts before the adjustment.
    size_t start[LIMIT + 1] = {};
    size_t sum = 0;
    for (size_t length = 1; length <= LIMIT; ++length)
    {
        start[length] = sum;
        sum += count[length];
    }

    size_t kraft = 0;
    for (size_t length = 1; length <= LIMIT; ++length)
        kraft += count[length] << (LIMIT - length);

    constexpr size_t TARGET = size_t(1) << LIMIT;
    while (kraft > TARGET)
    {
        /// Some length below the limit is in use: otherwise the sum is the number of the values, at most 256.
        size_t longest = LIMIT - 1;
        while (count[longest] == 0)
        {
            chassert(longest > 1);
            --longest;
        }
        --count[longest];
        ++count[longest + 1];
        kraft -= size_t(1) << (LIMIT - longest - 1);
    }
    while (kraft < TARGET && count[LIMIT] > 0)
    {
        --count[LIMIT];
        ++count[LIMIT - 1];
        ++kraft;
        if (kraft < TARGET)
        {
            if (count[LIMIT] < 2)
                break;
            --count[LIMIT];
            ++count[LIMIT - 1];
            ++kraft;
        }
    }

    UInt8 order[256];
    for (size_t j = 0; j < num_used; ++j)
    {
        UInt8 value = used[j];
        size_t length = std::min<size_t>(lengths[value], LIMIT);
        order[start[length]++] = value;
    }
    size_t next = 0;
    for (size_t length = 1; length <= LIMIT; ++length)
        for (size_t j = 0; j < count[length]; ++j)
            lengths[order[next++]] = static_cast<UInt8>(length);
}


/// --- Kernels ---

/// The partitions of `count` ranks may store up to this many bytes after the first `count` bytes of the ranks
/// that go right and after the bitmap: it is the contract of the kernels of the reference. Of the kernels
/// of this file, only the ones with AVX2 do: up to 15 bytes and one byte.
constexpr size_t RANK_SLACK = 64;

/// The scratch is aligned so that the vector accesses of the kernels do not cross cache lines more than needed.
constexpr size_t SCRATCH_ALIGNMENT = 64;

/// A bitmap of a node waits for the subtrees of the node, so there is one for every depth of an internal node.
constexpr size_t STAGE_SLOTS = MAX_CODE_LENGTH;

/// A plain loop counts fewer values than this faster than the histogram kernel: its tables are 4 KiB to clear.
constexpr size_t HISTOGRAM_DIRECT = 512;

/// How many of the first codes of a flat region are in blocks of 512 (64 lanes), and how many of the next ones
/// are in blocks of 128 (16 lanes). The rest is packed in the natural order.
ALWAYS_INLINE void verticalSplit(size_t count, size_t depth, size_t & in_512, size_t & in_128)
{
    in_512 = 0;
    in_128 = 0;
    if (depth < 2 || depth > 7)
        return;
    if (count >= 512)
        in_512 = count & ~size_t(511);
    size_t rest = count - in_512;
    if (rest >= 128)
        in_128 = rest & ~size_t(127);
}

/// The portable kernels. The ones with NEON use them for the rests that are shorter than a vector,
/// and the ones with AVX2 process the rests themselves.
#if !defined(MINLZ_PIVCO_AVX2)

/// Translates the values to ranks. Returns the largest rank.
UInt8 gatherGeneric(UInt8 * __restrict ranks, const UInt8 * __restrict src, size_t count, const UInt8 * __restrict value_to_rank)
{
    UInt8 largest = 0;
    for (size_t i = 0; i < count; ++i)
    {
        UInt8 rank = value_to_rank[src[i]];
        ranks[i] = rank;
        largest = std::max(largest, rank);
    }
    return largest;
}

/// The partitions store every rank to both sides and advance one of the two positions, so they have no branches.
/// The store to the left lands on a rank that was already read (there are not more ranks on the left than
/// ranks that were read), so the ranks are compacted in place; the store to the right that is not kept lands
/// below `count` in `right`.

/// Splits the `count` ranks by `rank > threshold`: writes the bitmap (the unused bits of its last byte are zero),
/// moves the ranks above the threshold, in order, to `right`, compacts the other ones in place, in order.
/// Returns the number of the ranks that went right.
size_t partitionFullGeneric(UInt8 * ranks, size_t count, UInt8 * __restrict right, UInt8 * __restrict bitmap, UInt8 threshold)
{
    size_t num_left = 0;
    size_t num_right = 0;
    for (size_t i = 0; i < count; i += 8)
    {
        size_t group = std::min<size_t>(8, count - i);
        UInt32 mask = 0;
        for (size_t k = 0; k < group; ++k)
        {
            UInt8 rank = ranks[i + k];
            UInt32 goes_right = rank > threshold;
            mask |= goes_right << k;
            right[num_right] = rank;
            ranks[num_left] = rank;
            num_right += goes_right;
            num_left += goes_right ^ 1;
        }
        bitmap[i >> 3] = static_cast<UInt8>(mask);
    }
    return num_right;
}

/// The same without compacting the ranks that stay: the left child is a leaf.
size_t partitionRightGeneric(
    const UInt8 * __restrict ranks, size_t count, UInt8 * __restrict right, UInt8 * __restrict bitmap, UInt8 threshold)
{
    size_t num_right = 0;
    for (size_t i = 0; i < count; i += 8)
    {
        size_t group = std::min<size_t>(8, count - i);
        UInt32 mask = 0;
        for (size_t k = 0; k < group; ++k)
        {
            UInt8 rank = ranks[i + k];
            UInt32 goes_right = rank > threshold;
            mask |= goes_right << k;
            right[num_right] = rank;
            num_right += goes_right;
        }
        bitmap[i >> 3] = static_cast<UInt8>(mask);
    }
    return num_right;
}

/// Only the bitmap: both children are leaves.
size_t partitionNoneGeneric(const UInt8 * __restrict ranks, size_t count, UInt8 * __restrict bitmap, UInt8 threshold)
{
    size_t num_right = 0;
    for (size_t i = 0; i < count; i += 8)
    {
        size_t group = std::min<size_t>(8, count - i);
        UInt32 mask = 0;
        for (size_t k = 0; k < group; ++k)
        {
            UInt32 goes_right = ranks[i + k] > threshold;
            mask |= goes_right << k;
            num_right += goes_right;
        }
        bitmap[i >> 3] = static_cast<UInt8>(mask);
    }
    return num_right;
}

/// Packs `count` codes (a multiple of 8 * LANES) into blocks of LANES lanes: the code `i` of a block is the field
/// `i / LANES` of the lane `i % LANES`, and the `depth` bytes of a lane are at a stride of LANES.
template <size_t LANES>
void verticalPackGeneric(UInt8 * __restrict dst, const UInt8 * __restrict ranks, size_t count, size_t depth, UInt8 base)
{
    const UInt64 mask = (UInt64(1) << depth) - 1;
    for (size_t done = 0; done < count; done += 8 * LANES)
    {
        for (size_t lane = 0; lane < LANES; ++lane)
        {
            UInt64 word = 0;
            for (size_t step = 0; step < 8; ++step)
                word |= (static_cast<UInt64>(static_cast<UInt8>(ranks[step * LANES + lane] - base)) & mask) << (step * depth);
            for (size_t j = 0; j < depth; ++j)
                dst[j * LANES + lane] = static_cast<UInt8>(word >> (8 * j));
        }
        dst += LANES * depth;
        ranks += 8 * LANES;
    }
}

/// Packs the codes as one string of bits from the lowest bit: 8 codes are exactly `depth` bytes.
/// `dst_size` is exactly the size of the codes: (count * depth + 7) / 8.
void naturalPackGeneric(UInt8 * __restrict dst, size_t dst_size, const UInt8 * __restrict ranks, size_t count, size_t depth, UInt8 base)
{
    if (depth == 8)
    {
        for (size_t i = 0; i < count; ++i)
            dst[i] = static_cast<UInt8>(ranks[i] - base);
        return;
    }

    const UInt64 mask = (UInt64(1) << depth) - 1;
    for (size_t i = 0; i < count; i += 8)
    {
        size_t group = std::min<size_t>(8, count - i);
        UInt64 word = 0;
        for (size_t k = 0; k < group; ++k)
            word |= (static_cast<UInt64>(static_cast<UInt8>(ranks[i + k] - base)) & mask) << (k * depth);

        size_t position = (i >> 3) * depth;
        if (dst_size - position >= 8)
        {
            /// The bytes after the `depth` bytes of this group belong to the next groups, which write them again.
            unalignedStoreLittleEndian<UInt64>(dst + position, word);
            continue;
        }
        size_t bytes = (group * depth + 7) >> 3;
        for (size_t j = 0; j < bytes; ++j)
            dst[position + j] = static_cast<UInt8>(word >> (8 * j));
    }
}

/// Writes the codes `ranks[i] - base` of `depth` bits of a flat region to exactly (count * depth + 7) / 8 bytes;
/// the unused bits of the last byte are zero. Where there are vector kernels, only its parts are used, for the tails.
[[maybe_unused]] void packGeneric(UInt8 * dst, const UInt8 * ranks, size_t count, size_t depth, UInt8 base)
{
    size_t in_512 = 0;
    size_t in_128 = 0;
    verticalSplit(count, depth, in_512, in_128);
    size_t size = (count * depth + 7) >> 3;
    if (in_512)
        verticalPackGeneric<64>(dst, ranks, in_512, depth, base);
    size_t packed = in_512 * depth / 8;
    if (in_128)
        verticalPackGeneric<16>(dst + packed, ranks + in_512, in_128, depth, base);
    packed += in_128 * depth / 8;
    naturalPackGeneric(dst + packed, size - packed, ranks + in_512 + in_128, count - in_512 - in_128, depth, base);
}

#endif

/// Adds the numbers of the bytes to the 256 counts. Consecutive bytes are counted in four tables, so that a run
/// of one value does not wait for the previous increment of its counter.
void histogramGeneric(UInt32 * __restrict counts, const UInt8 * __restrict src, size_t size)
{
    UInt32 parts[4][256] = {};
    size_t i = 0;
    for (; i + 16 <= size; i += 16)
    {
        ++parts[0][src[i]];
        ++parts[1][src[i + 1]];
        ++parts[2][src[i + 2]];
        ++parts[3][src[i + 3]];
        ++parts[0][src[i + 4]];
        ++parts[1][src[i + 5]];
        ++parts[2][src[i + 6]];
        ++parts[3][src[i + 7]];
        ++parts[0][src[i + 8]];
        ++parts[1][src[i + 9]];
        ++parts[2][src[i + 10]];
        ++parts[3][src[i + 11]];
        ++parts[0][src[i + 12]];
        ++parts[1][src[i + 13]];
        ++parts[2][src[i + 14]];
        ++parts[3][src[i + 15]];
    }
    for (; i < size; ++i)
        ++parts[0][src[i]];
    for (size_t value = 0; value < 256; ++value)
        counts[value] += parts[0][value] + parts[1][value] + parts[2][value] + parts[3][value];
}


#if defined(MINLZ_PIVCO_NEON)

/// --- The kernels with NEON ---
///
/// They run whole steps of a vector (or of four) and the portable kernels finish the rest.
/// All loads and stores are inside the ranges that the callers give: see every function.

ALWAYS_INLINE const uint8_t * neonPointer(const UInt8 * p) { return reinterpret_cast<const uint8_t *>(p); }
ALWAYS_INLINE uint8_t * neonPointer(UInt8 * p) { return reinterpret_cast<uint8_t *>(p); }

/// The tables of the partitions, indexed by the mask of 8 ranks (bit k is set if the rank k goes right).
struct PartitionTables
{
    /// `split_low[m0] | (split_high[m1] + popcount(m0))` (16 bytes of the 32) is the index for a table lookup that
    /// puts the ranks of 16 with the masks m0 (the first 8) and m1 that stay left to the front, in order,
    /// and the ones that go right to the back, in the reverse order.
    UInt8 split_low[256][16] = {};
    UInt8 split_high[256][32] = {};
    /// `compact[0][m]` moves the ranks of the lower 8 lanes of a vector that go right to the front,
    /// `compact[1][m]` the ones of the upper 8 lanes. The lanes of 0xFF look up zero.
    UInt8 compact[2][256][8] = {};

    constexpr PartitionTables()
    {
        for (size_t mask = 0; mask < 256; ++mask)
        {
            size_t left_low = 0;
            size_t right_low = 15;
            size_t left_high = 8;
            size_t right_high = 15;
            size_t num_right = 0;
            for (size_t k = 0; k < 8; ++k)
            {
                if ((mask >> k) & 1)
                {
                    split_low[mask][right_low--] = static_cast<UInt8>(k);
                    split_high[mask][right_high--] = static_cast<UInt8>(8 + k);
                    compact[0][mask][num_right] = static_cast<UInt8>(k);
                    compact[1][mask][num_right] = static_cast<UInt8>(8 + k);
                    ++num_right;
                }
                else
                {
                    split_low[mask][left_low++] = static_cast<UInt8>(k);
                    split_high[mask][left_high++] = static_cast<UInt8>(8 + k);
                }
            }
            for (; num_right < 8; ++num_right)
            {
                compact[0][mask][num_right] = 0xFF;
                compact[1][mask][num_right] = 0xFF;
            }
        }
    }
};

constexpr PartitionTables partition_tables;

/// The tables of the natural packing of the codes of 2 to 7 bits, 16 at a time. The codes of a vector are shifted
/// towards each other in pairs of bytes, then of 16, 32 and 64 bits (a negative count shifts right), which leaves
/// the 8 codes of each half as one string of bits in the middle of its 64 bits; `compact` gathers its bytes.
struct NaturalPackTables
{
    UInt8 compact[8][16] = {};
    UInt8 shift8[8][16] = {};
    UInt8 shift16[8][16] = {};
    UInt8 shift32[8][16] = {};
    UInt8 shift64[8][16] = {};

    constexpr NaturalPackTables()
    {
        for (size_t depth = 2; depth <= 7; ++depth)
        {
            /// The shifts leave the 8 * depth bits of each half at the bit 32 - 4 * depth of its 64 bits;
            /// an odd depth is shifted 4 bits more to start at a byte.
            UInt8 shift = static_cast<UInt8>(8 - depth);
            UInt8 last_shift = static_cast<UInt8>(4 * (depth & 1));
            size_t first_byte = (32 - 4 * depth - last_shift) / 8;
            for (size_t i = 0; i < 16; ++i)
                compact[depth][i] = 0xFF;
            for (size_t i = 0; i < depth; ++i)
            {
                compact[depth][i] = static_cast<UInt8>(first_byte + i);
                compact[depth][depth + i] = static_cast<UInt8>(8 + first_byte + i);
            }
            for (size_t i = 0; i < 16; i += 4)
            {
                shift8[depth][i] = shift;
                shift8[depth][i + 2] = shift;
                shift16[depth][i] = shift;
                shift16[depth][i + 2] = static_cast<UInt8>(-shift);
            }
            for (size_t i = 0; i < 16; i += 8)
            {
                shift32[depth][i] = static_cast<UInt8>(2 * shift);
                shift32[depth][i + 4] = static_cast<UInt8>(-2 * shift);
                shift64[depth][i] = static_cast<UInt8>(-last_shift);
            }
        }
    }
};

constexpr NaturalPackTables natural_pack_tables;

/// `count` is a multiple of 16 and not zero. The table of 256 ranks is in 16 registers: one lookup of four
/// registers translates the values from 0 to 63, three more the other quarters (an index outside of the four
/// registers keeps the previous result).
UInt8 gatherNEON(UInt8 * __restrict ranks, const UInt8 * __restrict src, size_t count, const UInt8 * __restrict value_to_rank)
{
    const uint8x16x4_t table0 = vld1q_u8_x4(neonPointer(value_to_rank));
    const uint8x16x4_t table1 = vld1q_u8_x4(neonPointer(value_to_rank + 64));
    const uint8x16x4_t table2 = vld1q_u8_x4(neonPointer(value_to_rank + 128));
    const uint8x16x4_t table3 = vld1q_u8_x4(neonPointer(value_to_rank + 192));
    const uint8x16_t quarter = vdupq_n_u8(64);
    uint8x16_t largest = vdupq_n_u8(0);
    for (size_t i = 0; i < count; i += 16)
    {
        uint8x16_t values = vld1q_u8(neonPointer(src + i));
        uint8x16_t result = vqtbl4q_u8(table0, values);
        values = vsubq_u8(values, quarter);
        result = vqtbx4q_u8(result, table1, values);
        values = vsubq_u8(values, quarter);
        result = vqtbx4q_u8(result, table2, values);
        values = vsubq_u8(values, quarter);
        result = vqtbx4q_u8(result, table3, values);
        largest = vmaxq_u8(result, largest);
        vst1q_u8(neonPointer(ranks + i), result);
    }
    return vmaxvq_u8(largest);
}

/// From the numbers of set bits of 8 masks (a byte each), the number of set bits in the masks before each one.
/// The sums are at most 64, so there is no carry between the bytes; the bits above the 64 are dropped on purpose.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 countsBefore(UInt64 counts) { return (counts * 0x0101010101010101ULL) << 8; }

/// The weights 1, 2, ..., 128 of the lanes of each group of 8 lanes.
ALWAYS_INLINE uint8x16_t bitWeights()
{
    return vreinterpretq_u8_u64(vdupq_n_u64(0x8040201008040201ULL));
}

/// The masks of the partition of 64 ranks, a byte for every 8 ranks: the lanes above the threshold keep their
/// weights, and three pairwise additions sum every 8 lanes.
ALWAYS_INLINE uint8x8_t masksOf64(const uint8x16x4_t & ranks, uint8x16_t threshold, uint8x16_t weights)
{
    uint8x16_t a = vpaddq_u8(vandq_u8(vcgtq_u8(ranks.val[0], threshold), weights), vandq_u8(vcgtq_u8(ranks.val[1], threshold), weights));
    uint8x16_t b = vpaddq_u8(vandq_u8(vcgtq_u8(ranks.val[2], threshold), weights), vandq_u8(vcgtq_u8(ranks.val[3], threshold), weights));
    uint8x16_t c = vpaddq_u8(a, b);
    return vget_low_u8(vpaddq_u8(c, c));
}

/// The mask of the partition of the 8 ranks in the lower half of the vector; its upper half is zero.
ALWAYS_INLINE UInt32 maskOf8(uint8x16_t ranks, uint8x16_t threshold, uint8x16_t weights)
{
    return vaddv_u8(vget_low_u8(vandq_u8(vcgtq_u8(ranks, threshold), weights)));
}

/// Scatters the 16 ranks of the vector: the lower 16 bits of `masks` are their masks and the lowest byte of
/// `counts` is the number of set bits of the first mask. One table lookup puts the ranks that stay left to the front
/// and the ones that go right, reversed, to the back; the second one reverses the vector.
/// Stores 16 bytes at `left` and at `right`: the bytes after the ranks of each side are written again
/// by the next vector, or are inside the 64 ranks of the step.
ALWAYS_INLINE void scatter16(uint8x16_t ranks, UInt64 masks, UInt64 counts, uint8x16_t reverse, UInt8 * left, UInt8 * right)
{
    size_t mask_low = masks & 0xFF;
    size_t mask_high = (masks >> 8) & 0xFF;
    /// At most 8, so the load is inside the 32 bytes of the row.
    size_t count_low = counts & 0xFF;
    uint8x16_t index_low = vld1q_u8(neonPointer(partition_tables.split_low[mask_low]));
    uint8x16_t index_high = vld1q_u8(neonPointer(partition_tables.split_high[mask_high] + count_low));
    uint8x16_t split = vqtbl1q_u8(ranks, vorrq_u8(index_low, index_high));
    vst1q_u8(neonPointer(left), split);
    vst1q_u8(neonPointer(right), vqtbl1q_u8(split, reverse));
}

/// `count` is a multiple of 64 and not zero. A step loads its 64 ranks before it stores: the vector `g` of a step,
/// with `c` ranks of the step that go right before it, stores 16 bytes at `ranks + num_left + 16 * g - c` and at
/// `right + num_right + c`, and both `num_left` and `num_right` are at most the position of the step,
/// so the stores are inside the 64 bytes of the step in both arrays.
size_t partitionFullNEON(UInt8 * ranks, size_t count, UInt8 * __restrict right, UInt8 * __restrict bitmap, UInt8 threshold_)
{
    const uint8x16_t threshold = vdupq_n_u8(threshold_);
    const uint8x16_t weights = bitWeights();
    const uint8x16_t reverse = vcombine_u8(vcreate_u8(0x08090a0b0c0d0e0fULL), vcreate_u8(0x0001020304050607ULL));
    size_t num_left = 0;
    size_t num_right = 0;
    for (size_t i = 0; i < count; i += 64)
    {
        const uint8x16x4_t values = vld1q_u8_x4(neonPointer(ranks + i));
        const uint8x8_t masks_vector = masksOf64(values, threshold, weights);
        const UInt64 masks = vget_lane_u64(vreinterpret_u64_u8(masks_vector), 0);
        const UInt64 counts = vget_lane_u64(vreinterpret_u64_u8(vcnt_u8(masks_vector)), 0);
        unalignedStoreLittleEndian<UInt64>(bitmap + (i >> 3), masks);
        /// The byte `j` is the number of the ranks that go right in the first `8 * j` ranks of the step.
        const UInt64 before = countsBefore(counts);
        for (size_t g = 0; g < 4; ++g)
        {
            size_t c = (before >> (16 * g)) & 0xFF;
            scatter16(values.val[g], masks >> (16 * g), counts >> (16 * g), reverse, ranks + num_left + 16 * g - c, right + num_right + c);
        }
        size_t step_right = static_cast<size_t>(std::popcount(masks));
        num_left += 64 - step_right;
        num_right += step_right;
    }
    return num_right;
}

/// Stores the ranks of 8 lanes of the vector that go right at `right`: 8 bytes, the ones after the ranks
/// are written again by the next group.
ALWAYS_INLINE void compact8(uint8x16_t ranks, const UInt8 (*table)[8], size_t mask, UInt8 * right)
{
    vst1_u8(neonPointer(right), vqtbl1_u8(ranks, vld1_u8(neonPointer(table[mask]))));
}

/// `count` is a multiple of 8 and not zero. The group of 8 ranks `h` of a step, with `c` ranks of the step
/// that go right before it, stores 8 bytes at `right + num_right + c`, which ends not after the end of the group.
size_t partitionRightNEON(
    const UInt8 * __restrict ranks, size_t count, UInt8 * __restrict right, UInt8 * __restrict bitmap, UInt8 threshold_)
{
    const uint8x16_t threshold = vdupq_n_u8(threshold_);
    const uint8x16_t weights = bitWeights();
    size_t i = 0;
    size_t num_right = 0;
    for (; count - i >= 64; i += 64)
    {
        const uint8x16x4_t values = vld1q_u8_x4(neonPointer(ranks + i));
        const uint8x8_t masks_vector = masksOf64(values, threshold, weights);
        const UInt64 masks = vget_lane_u64(vreinterpret_u64_u8(masks_vector), 0);
        const UInt64 counts = vget_lane_u64(vreinterpret_u64_u8(vcnt_u8(masks_vector)), 0);
        unalignedStoreLittleEndian<UInt64>(bitmap + (i >> 3), masks);
        const UInt64 before = countsBefore(counts);
        for (size_t h = 0; h < 8; ++h)
        {
            size_t c = (before >> (8 * h)) & 0xFF;
            compact8(values.val[h >> 1], partition_tables.compact[h & 1], (masks >> (8 * h)) & 0xFF, right + num_right + c);
        }
        num_right += static_cast<size_t>(std::popcount(masks));
    }
    for (; i < count; i += 8)
    {
        uint8x16_t values = vcombine_u8(vld1_u8(neonPointer(ranks + i)), vdup_n_u8(0));
        UInt32 mask = maskOf8(values, threshold, weights);
        bitmap[i >> 3] = static_cast<UInt8>(mask);
        compact8(values, partition_tables.compact[0], mask, right + num_right);
        num_right += static_cast<size_t>(std::popcount(mask));
    }
    return num_right;
}

/// `count` is a multiple of 8 and not zero.
size_t partitionNoneNEON(const UInt8 * __restrict ranks, size_t count, UInt8 * __restrict bitmap, UInt8 threshold_)
{
    const uint8x16_t threshold = vdupq_n_u8(threshold_);
    const uint8x16_t weights = bitWeights();
    size_t i = 0;
    size_t num_right = 0;
    for (; count - i >= 64; i += 64)
    {
        const uint8x8_t masks = masksOf64(vld1q_u8_x4(neonPointer(ranks + i)), threshold, weights);
        vst1_u8(neonPointer(bitmap + (i >> 3)), masks);
        num_right += vaddlv_u8(vcnt_u8(masks));
    }
    for (; i < count; i += 8)
    {
        UInt32 mask = maskOf8(vcombine_u8(vld1_u8(neonPointer(ranks + i)), vdup_n_u8(0)), threshold, weights);
        bitmap[i >> 3] = static_cast<UInt8>(mask);
        num_right += static_cast<size_t>(std::popcount(mask));
    }
    return num_right;
}

/// The `DEPTH` bytes of the 16 lanes of a group from its 8 vectors of codes: every byte is built by inserting
/// the next code above the bits that are already there.
template <size_t DEPTH>
ALWAYS_INLINE void verticalColumns(const uint8x16_t * v, uint8x16_t * columns)
{
    if constexpr (DEPTH == 2)
    {
        columns[0] = vsliq_n_u8(vsliq_n_u8(vsliq_n_u8(v[0], v[1], 2), v[2], 4), v[3], 6);
        columns[1] = vsliq_n_u8(vsliq_n_u8(vsliq_n_u8(v[4], v[5], 2), v[6], 4), v[7], 6);
    }
    else if constexpr (DEPTH == 3)
    {
        columns[0] = vsliq_n_u8(vsliq_n_u8(v[0], v[1], 3), v[2], 6);
        columns[1] = vsliq_n_u8(vsliq_n_u8(vsliq_n_u8(vshrq_n_u8(v[2], 2), v[3], 1), v[4], 4), v[5], 7);
        columns[2] = vsliq_n_u8(vsliq_n_u8(vshrq_n_u8(v[5], 1), v[6], 2), v[7], 5);
    }
    else if constexpr (DEPTH == 4)
    {
        columns[0] = vsliq_n_u8(v[0], v[1], 4);
        columns[1] = vsliq_n_u8(v[2], v[3], 4);
        columns[2] = vsliq_n_u8(v[4], v[5], 4);
        columns[3] = vsliq_n_u8(v[6], v[7], 4);
    }
    else if constexpr (DEPTH == 5)
    {
        columns[0] = vsliq_n_u8(v[0], v[1], 5);
        columns[1] = vsliq_n_u8(vsliq_n_u8(vshrq_n_u8(v[1], 3), v[2], 2), v[3], 7);
        columns[2] = vsliq_n_u8(vshrq_n_u8(v[3], 1), v[4], 4);
        columns[3] = vsliq_n_u8(vsliq_n_u8(vshrq_n_u8(v[4], 4), v[5], 1), v[6], 6);
        columns[4] = vsliq_n_u8(vshrq_n_u8(v[6], 2), v[7], 3);
    }
    else if constexpr (DEPTH == 6)
    {
        columns[0] = vsliq_n_u8(v[0], v[1], 6);
        columns[1] = vsliq_n_u8(vshrq_n_u8(v[1], 2), v[2], 4);
        columns[2] = vsliq_n_u8(vshrq_n_u8(v[2], 4), v[3], 2);
        columns[3] = vsliq_n_u8(v[4], v[5], 6);
        columns[4] = vsliq_n_u8(vshrq_n_u8(v[5], 2), v[6], 4);
        columns[5] = vsliq_n_u8(vshrq_n_u8(v[6], 4), v[7], 2);
    }
    else
    {
        columns[0] = vsliq_n_u8(v[0], v[1], 7);
        columns[1] = vsliq_n_u8(vshrq_n_u8(v[1], 1), v[2], 6);
        columns[2] = vsliq_n_u8(vshrq_n_u8(v[2], 2), v[3], 5);
        columns[3] = vsliq_n_u8(vshrq_n_u8(v[3], 3), v[4], 4);
        columns[4] = vsliq_n_u8(vshrq_n_u8(v[4], 4), v[5], 3);
        columns[5] = vsliq_n_u8(vshrq_n_u8(v[5], 5), v[6], 2);
        columns[6] = vsliq_n_u8(vshrq_n_u8(v[6], 6), v[7], 1);
    }
}

/// Packs `count` codes of `DEPTH` bits (a multiple of 8 * lanes; `lanes` is 16 or 64) into blocks of `lanes` lanes,
/// 16 lanes at a time. A block reads its 8 * lanes ranks and writes its DEPTH * lanes bytes.
template <size_t DEPTH>
ALWAYS_INLINE void verticalPackLoop(UInt8 * __restrict dst, const UInt8 * __restrict ranks, size_t count, size_t lanes, uint8x16_t base)
{
    for (; count; count -= 8 * lanes)
    {
        for (size_t group = 0; group < lanes; group += 16)
        {
            uint8x16_t codes[8];
            for (size_t step = 0; step < 8; ++step)
                codes[step] = vsubq_u8(vld1q_u8(neonPointer(ranks + group + step * lanes)), base);
            uint8x16_t columns[DEPTH];
            verticalColumns<DEPTH>(codes, columns);
            for (size_t j = 0; j < DEPTH; ++j)
                vst1q_u8(neonPointer(dst + group + j * lanes), columns[j]);
        }
        dst += DEPTH * lanes;
        ranks += 8 * lanes;
    }
}

/// `depth` is from 2 to 7, and every code `ranks[i] - base` is below 2^depth.
void verticalPackNEON(UInt8 * dst, const UInt8 * ranks, size_t count, size_t lanes, size_t depth, UInt8 base_)
{
    const uint8x16_t base = vdupq_n_u8(base_);
    switch (depth)
    {
        case 2: verticalPackLoop<2>(dst, ranks, count, lanes, base); break;
        case 3: verticalPackLoop<3>(dst, ranks, count, lanes, base); break;
        case 4: verticalPackLoop<4>(dst, ranks, count, lanes, base); break;
        case 5: verticalPackLoop<5>(dst, ranks, count, lanes, base); break;
        case 6: verticalPackLoop<6>(dst, ranks, count, lanes, base); break;
        default: verticalPackLoop<7>(dst, ranks, count, lanes, base); break;
    }
}

/// Packs groups of 16 codes in the natural order while a store of 16 bytes fits into the `dst_size` bytes,
/// and returns the number of the codes that are packed, a multiple of 16. `count` is at least 16,
/// `depth` is from 2 to 8, every code is below 2^depth. With the depth 8, `dst_size` is `count`.
/// A group of codes of less than 8 bits writes its 2 * depth bytes and zeros up to 16 bytes: a store fits
/// only if more codes follow, and they write these bytes again.
size_t naturalPackNEON(UInt8 * __restrict dst, size_t dst_size, const UInt8 * __restrict ranks, size_t count, size_t depth, UInt8 base_)
{
    const uint8x16_t base = vdupq_n_u8(base_);
    size_t left = count;
    if (depth == 8)
    {
        for (; left >= 64; left -= 64)
        {
            uint8x16x4_t values = vld1q_u8_x4(neonPointer(ranks));
            values.val[0] = vsubq_u8(values.val[0], base);
            values.val[1] = vsubq_u8(values.val[1], base);
            values.val[2] = vsubq_u8(values.val[2], base);
            values.val[3] = vsubq_u8(values.val[3], base);
            vst1q_u8_x4(neonPointer(dst), values);
            dst += 64;
            ranks += 64;
        }
        for (; left >= 16; left -= 16)
        {
            vst1q_u8(neonPointer(dst), vsubq_u8(vld1q_u8(neonPointer(ranks)), base));
            dst += 16;
            ranks += 16;
        }
        return count - left;
    }

    const uint8x16_t compact = vld1q_u8(neonPointer(natural_pack_tables.compact[depth]));
    const int8x16_t shift8 = vreinterpretq_s8_u8(vld1q_u8(neonPointer(natural_pack_tables.shift8[depth])));
    const int16x8_t shift16 = vreinterpretq_s16_u8(vld1q_u8(neonPointer(natural_pack_tables.shift16[depth])));
    const int32x4_t shift32 = vreinterpretq_s32_u8(vld1q_u8(neonPointer(natural_pack_tables.shift32[depth])));
    const int64x2_t shift64 = vreinterpretq_s64_u8(vld1q_u8(neonPointer(natural_pack_tables.shift64[depth])));
    const size_t group_bytes = 2 * depth;
    while (left >= 16 && dst_size >= 16)
    {
        uint8x16_t codes = vshlq_u8(vsubq_u8(vld1q_u8(neonPointer(ranks)), base), shift8);
        uint16x8_t pairs = vshlq_u16(vreinterpretq_u16_u8(codes), shift16);
        uint32x4_t fours = vshlq_u32(vreinterpretq_u32_u16(pairs), shift32);
        uint64x2_t eights = vshlq_u64(vreinterpretq_u64_u32(fours), shift64);
        vst1q_u8(neonPointer(dst), vqtbl1q_u8(vreinterpretq_u8_u64(eights), compact));
        dst += group_bytes;
        dst_size -= group_bytes;
        ranks += 16;
        left -= 16;
    }
    return count - left;
}

#endif


#if defined(MINLZ_PIVCO_AVX2)

/// --- The kernels with AVX2 ---
///
/// They are ports of the ones of the AVX2 tier of the reference. Unlike the ones with NEON, they process
/// the rest that is shorter than a vector too: in a vector with zeros after it.
/// The loads of the values and of the ranks, the stores of the ranks that stay left and of the codes are inside
/// the ranges that the callers give; a partition stores up to 15 bytes after the `count` bytes of the ranks
/// that go right and one byte after the bitmap.
static_assert(RANK_SLACK >= 16);

/// The tables of the partitions, indexed by the mask of 8 ranks (bit k is set if the rank k goes right).
/// A row is inside a cache line.
struct alignas(64) PartitionShuffles
{
    /// `split_low[m0] | (16 bytes of split_high[m1] from the byte popcount(m0))` is the index of a shuffle
    /// that puts the ranks of 16, with the masks m0 (the first 8) and m1, that stay left to the front, in order,
    /// and the ones that go right to the back, in the reverse order.
    UInt8 split_low[256][16] = {};
    UInt8 split_high[256][32] = {};
    /// `min(compact_low[m0], compact_high[popcount(m0)][m1])` is the index of a shuffle that puts the ranks of 16
    /// that go right to the front, in order, and zeros after them: the index 0x80 gives zero.
    UInt8 compact_low[256][16] = {};
    UInt8 compact_high[9][256][16] = {};

    constexpr PartitionShuffles()
    {
        for (size_t mask = 0; mask < 256; ++mask)
        {
            for (size_t i = 0; i < 16; ++i)
                compact_low[mask][i] = 0x80;
            size_t front_low = 0;
            size_t back_low = 15;
            size_t front_high = 8;
            size_t back_high = 15;
            size_t num_right = 0;
            for (size_t k = 0; k < 8; ++k)
            {
                if ((mask >> k) & 1)
                {
                    split_low[mask][back_low--] = static_cast<UInt8>(k);
                    split_high[mask][back_high--] = static_cast<UInt8>(8 + k);
                    compact_low[mask][num_right++] = static_cast<UInt8>(k);
                }
                else
                {
                    split_low[mask][front_low++] = static_cast<UInt8>(k);
                    split_high[mask][front_high++] = static_cast<UInt8>(8 + k);
                }
            }
            for (size_t count_low = 0; count_low <= 8; ++count_low)
            {
                for (size_t i = 0; i < 16; ++i)
                    compact_high[count_low][mask][i] = 0x80;
                size_t position = count_low;
                for (size_t k = 0; k < 8; ++k)
                    if ((mask >> k) & 1)
                        compact_high[count_low][mask][position++] = static_cast<UInt8>(8 + k);
            }
        }
    }
};

constexpr PartitionShuffles partition_shuffles;

/// The shuffles that gather the two strings of bits of a half of a vector, 8 codes of `depth` bits (2 to 7)
/// in each 64 bits, into its first `2 * depth` bytes, with zeros after them.
struct alignas(64) NaturalPackShuffles
{
    UInt8 gather[8][32] = {};

    constexpr NaturalPackShuffles()
    {
        for (size_t depth = 2; depth <= 7; ++depth)
        {
            for (size_t i = 0; i < 32; ++i)
            {
                size_t lane = i % 16;
                if (lane < depth)
                    gather[depth][i] = static_cast<UInt8>(lane);
                else if (lane < 2 * depth)
                    gather[depth][i] = static_cast<UInt8>(8 + lane - depth);
                else
                    gather[depth][i] = 0x80;
            }
        }
    }
};

constexpr NaturalPackShuffles natural_pack_shuffles;

/// A shuffle with the 16 bytes from the byte `16 + k` of this as the index moves the lanes down by `k`,
/// and with the ones from the byte `16 - k` up by `k`; the lanes that get nothing are zero.
alignas(64) constexpr UInt8 LANE_SHIFTS[48] = {
    0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80};

ALWAYS_INLINE __m128i load64(const UInt8 * p) { return _mm_loadl_epi64(reinterpret_cast<const __m128i *>(p)); }
ALWAYS_INLINE __m128i load128(const UInt8 * p) { return _mm_loadu_si128(reinterpret_cast<const __m128i *>(p)); }
ALWAYS_INLINE __m256i load256(const UInt8 * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p)); }
ALWAYS_INLINE void store64(UInt8 * p, __m128i v) { _mm_storel_epi64(reinterpret_cast<__m128i *>(p), v); }
ALWAYS_INLINE void store128(UInt8 * p, __m128i v) { _mm_storeu_si128(reinterpret_cast<__m128i *>(p), v); }
ALWAYS_INLINE void store256(UInt8 * p, __m256i v) { _mm256_storeu_si256(reinterpret_cast<__m256i *>(p), v); }

/// The `size` bytes at `p` (0 to 16) in the first lanes of a vector, with zeros in the other ones.
/// Reads only these bytes: two loads that overlap cover a size that is not a power of two.
ALWAYS_INLINE __m128i loadExact(const UInt8 * p, size_t size)
{
    /// The last 8 bytes go up by `size - 8` lanes.
    if (size >= 8)
        return _mm_or_si128(load64(p), _mm_shuffle_epi8(load64(p + size - 8), load128(LANE_SHIFTS + 24 - size)));

    UInt64 bytes = 0;
    if (size >= 4)
        bytes = unalignedLoadLittleEndian<UInt32>(p)
            | (static_cast<UInt64>(unalignedLoadLittleEndian<UInt32>(p + size - 4)) << (8 * (size - 4)));
    else if (size >= 2)
        bytes = unalignedLoadLittleEndian<UInt16>(p)
            | (static_cast<UInt64>(unalignedLoadLittleEndian<UInt16>(p + size - 2)) << (8 * (size - 2)));
    else if (size == 1)
        bytes = *p;
    return _mm_cvtsi64_si128(static_cast<Int64>(bytes));
}

/// Stores the first `size` lanes of the vector (0 to 16) at `p`, and nothing else: with two stores that overlap.
ALWAYS_INLINE void storeExact(UInt8 * p, size_t size, __m128i v)
{
    if (size >= 8)
    {
        store64(p, v);
        /// The last 8 of the lanes come down by `size - 8`.
        store64(p + size - 8, _mm_shuffle_epi8(v, load128(LANE_SHIFTS + 8 + size)));
        return;
    }

    const UInt64 bytes = static_cast<UInt64>(_mm_cvtsi128_si64(v));
    if (size >= 4)
    {
        unalignedStoreLittleEndian<UInt32>(p, static_cast<UInt32>(bytes));
        unalignedStoreLittleEndian<UInt32>(p + size - 4, static_cast<UInt32>(bytes >> (8 * (size - 4))));
    }
    else if (size >= 2)
    {
        unalignedStoreLittleEndian<UInt16>(p, static_cast<UInt16>(bytes));
        unalignedStoreLittleEndian<UInt16>(p + size - 2, static_cast<UInt16>(bytes >> (8 * (size - 2))));
    }
    else if (size == 1)
        *p = static_cast<UInt8>(bytes);
}

/// The kernels are not inlined, as in the reference. The compiler would put them all into `Walk::node`,
/// which has too many values for the registers: the loops of the kernels would load their pointers
/// from the stack in every step.

/// Two values are translated with one store of 16 bits: the rank of the first one plus the rank of the second one
/// from a table that has it in the upper byte. The largest rank is found in the ranks after they are written.
NO_INLINE UInt8 gatherAVX2(UInt8 * __restrict ranks, const UInt8 * __restrict src, size_t count, const UInt8 * __restrict value_to_rank)
{
    size_t i = 0;
    if (count >= 16)
    {
        UInt16 upper[256];
        for (size_t value = 0; value < 256; ++value)
            upper[value] = static_cast<UInt16>(value_to_rank[value] << 8);

        for (; count - i >= 16; i += 16)
        {
            for (size_t pair = 0; pair < 8; pair += 2)
            {
                const UInt16 first = unalignedLoadLittleEndian<UInt16>(src + i + pair);
                unalignedStoreLittleEndian<UInt16>(ranks + i + pair, static_cast<UInt16>(value_to_rank[first & 0xFF] + upper[first >> 8]));
                const UInt16 second = unalignedLoadLittleEndian<UInt16>(src + i + 8 + pair);
                unalignedStoreLittleEndian<UInt16>(
                    ranks + i + 8 + pair, static_cast<UInt16>(value_to_rank[second & 0xFF] + upper[second >> 8]));
            }
        }
    }
    /// Less than 16 values: vector code for them would be larger and not faster.
#pragma clang loop vectorize(disable) interleave(disable)
    for (; i < count; ++i)
        ranks[i] = value_to_rank[src[i]];

    /// The largest rank. The last vector overlaps the previous one if the count is not a multiple of its size.
    __m128i largest = _mm_setzero_si128();
    if (count >= 32)
    {
        __m256i largest_of_32 = load256(ranks + count - 32);
        for (size_t k = 0; k + 32 <= count; k += 32)
            largest_of_32 = _mm256_max_epu8(largest_of_32, load256(ranks + k));
        largest = _mm_max_epu8(_mm256_castsi256_si128(largest_of_32), _mm256_extracti128_si256(largest_of_32, 1));
    }
    else if (count >= 16)
        largest = _mm_max_epu8(load128(ranks), load128(ranks + count - 16));
    else
        largest = loadExact(ranks, count);
    largest = _mm_max_epu8(largest, _mm_srli_si128(largest, 8));
    largest = _mm_max_epu8(largest, _mm_srli_si128(largest, 4));
    largest = _mm_max_epu8(largest, _mm_srli_si128(largest, 2));
    largest = _mm_max_epu8(largest, _mm_srli_si128(largest, 1));
    return static_cast<UInt8>(_mm_cvtsi128_si32(largest));
}

/// The bits of the ranks of a vector that are above the threshold. Unsigned bytes are compared through
/// their maximum: a rank is above the threshold if the maximum of the two is not the threshold.
ALWAYS_INLINE UInt32 maskOf32(__m256i ranks, __m256i threshold)
{
    return ~static_cast<UInt32>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(threshold, _mm256_max_epu8(ranks, threshold))));
}

ALWAYS_INLINE UInt32 maskOf16(__m128i ranks, __m128i threshold)
{
    return static_cast<UInt32>(_mm_movemask_epi8(_mm_cmpeq_epi8(threshold, _mm_max_epu8(ranks, threshold)))) ^ 0xFFFF;
}

/// Puts the ranks of the vector that stay left to the front, in order, and the ones that go right to the back,
/// in the reverse order. The lower 16 bits of `mask` are the bits of the ranks.
ALWAYS_INLINE __m128i splitOf16(__m128i ranks, UInt32 mask)
{
    const size_t mask_low = mask & 0xFF;
    const size_t mask_high = (mask >> 8) & 0xFF;
    /// At most 8, so the load is inside the 32 bytes of the row.
    const size_t count_low = static_cast<size_t>(std::popcount(mask_low));
    const __m128i index_low = load128(partition_shuffles.split_low[mask_low]);
    const __m128i index_high = load128(partition_shuffles.split_high[mask_high] + count_low);
    return _mm_shuffle_epi8(ranks, _mm_or_si128(index_low, index_high));
}

/// Puts the ranks of the vector that go right to the front, in order, with zeros after them.
ALWAYS_INLINE __m128i compactOf16(__m128i ranks, UInt32 mask)
{
    const size_t mask_low = mask & 0xFF;
    const size_t mask_high = (mask >> 8) & 0xFF;
    const size_t count_low = static_cast<size_t>(std::popcount(mask_low));
    const __m128i index_low = load128(partition_shuffles.compact_low[mask_low]);
    const __m128i index_high = load128(partition_shuffles.compact_high[count_low][mask_high]);
    return _mm_shuffle_epi8(ranks, _mm_min_epu8(index_low, index_high));
}

enum class PartitionKind : UInt8
{
    Full,
    Right,
    None,
};

/// The three partitions: 32 ranks in a step, then 16, then the rest in a vector with zeros after it
/// (a rank of zero never goes right). `left` is `ranks` for `PartitionKind::Full` and is not used by the other
/// kinds; `right` is not used by `PartitionKind::None`.
///
/// A step stores 16 bytes for each 16 ranks to both sides. The stores to the left are in place: a step loads
/// its ranks before it stores, there are not more ranks on the left than ranks before the end of a vector,
/// and the bytes after them are inside the ranks that the step loaded; only the rest stores exactly its ranks.
/// The stores to the right end not after the end of their vector, the one of the rest up to 15 bytes after it.
template <PartitionKind KIND>
ALWAYS_INLINE size_t partitionAVX2(const UInt8 * ranks, UInt8 * left, UInt8 * right, UInt8 * bitmap, size_t count, UInt8 threshold_)
{
    const __m256i threshold = _mm256_set1_epi8(static_cast<char>(threshold_));
    const __m128i threshold_16 = _mm256_castsi256_si128(threshold);
    const __m128i reverse = _mm_setr_epi8(15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0);
    size_t i = 0;
    size_t num_left = 0;
    size_t num_right = 0;

    /// The rest is taken from the last 16 ranks, which are loaded before the stores in place: a load
    /// after them would wait for the stores that overlap it.
    __m128i last = _mm_setzero_si128();
    if (count >= 16)
        last = load128(ranks + count - 16);

    for (; count - i >= 32; i += 32)
    {
        const __m256i values = load256(ranks + i);
        const UInt32 mask = maskOf32(values, threshold);
        unalignedStoreLittleEndian<UInt32>(bitmap + (i >> 3), mask);
        if constexpr (KIND != PartitionKind::None)
        {
            const __m128i values_low = _mm256_castsi256_si128(values);
            const __m128i values_high = load128(ranks + i + 16);
            const size_t right_low = static_cast<size_t>(std::popcount(mask & 0xFFFF));
            if constexpr (KIND == PartitionKind::Full)
            {
                const __m128i split_low = splitOf16(values_low, mask);
                store128(left + num_left, split_low);
                store128(right + num_right, _mm_shuffle_epi8(split_low, reverse));
                const __m128i split_high = splitOf16(values_high, mask >> 16);
                store128(left + num_left + 16 - right_low, split_high);
                store128(right + num_right + right_low, _mm_shuffle_epi8(split_high, reverse));
            }
            else
            {
                store128(right + num_right, compactOf16(values_low, mask));
                store128(right + num_right + right_low, compactOf16(values_high, mask >> 16));
            }
        }
        const size_t step_right = static_cast<size_t>(std::popcount(mask));
        num_right += step_right;
        num_left += 32 - step_right;
    }

    if (count - i >= 16)
    {
        const __m128i values = load128(ranks + i);
        const UInt32 mask = maskOf16(values, threshold_16);
        unalignedStoreLittleEndian<UInt16>(bitmap + (i >> 3), static_cast<UInt16>(mask));
        if constexpr (KIND == PartitionKind::Full)
        {
            const __m128i split = splitOf16(values, mask);
            store128(left + num_left, split);
            store128(right + num_right, _mm_shuffle_epi8(split, reverse));
        }
        else if constexpr (KIND == PartitionKind::Right)
            store128(right + num_right, compactOf16(values, mask));
        const size_t step_right = static_cast<size_t>(std::popcount(mask));
        num_right += step_right;
        num_left += 16 - step_right;
        i += 16;
    }

    const size_t rest = count - i;
    if (rest)
    {
        /// The rest, 1 to 15 ranks, in the first lanes: if there are 16 ranks or more, the last lanes of `last`.
        const __m128i values = i == 0 ? loadExact(ranks, rest) : _mm_shuffle_epi8(last, load128(LANE_SHIFTS + 32 - rest));
        const UInt32 mask = maskOf16(values, threshold_16);
        /// Two bytes where the bitmap has one or two.
        unalignedStoreLittleEndian<UInt16>(bitmap + (i >> 3), static_cast<UInt16>(mask));
        const size_t rest_right = static_cast<size_t>(std::popcount(mask));
        if constexpr (KIND == PartitionKind::Full)
        {
            const __m128i split = splitOf16(values, mask);
            /// The bytes after the ranks that stay left are not the ones of this node.
            storeExact(left + num_left, rest - rest_right, split);
            store128(right + num_right, _mm_shuffle_epi8(split, reverse));
        }
        else if constexpr (KIND == PartitionKind::Right)
            store128(right + num_right, compactOf16(values, mask));
        num_right += rest_right;
    }
    return num_right;
}

NO_INLINE size_t partitionFullAVX2(UInt8 * ranks, size_t count, UInt8 * right, UInt8 * bitmap, UInt8 threshold)
{
    return partitionAVX2<PartitionKind::Full>(ranks, ranks, right, bitmap, count, threshold);
}

NO_INLINE size_t partitionRightAVX2(const UInt8 * ranks, size_t count, UInt8 * right, UInt8 * bitmap, UInt8 threshold)
{
    return partitionAVX2<PartitionKind::Right>(ranks, nullptr, right, bitmap, count, threshold);
}

NO_INLINE size_t partitionNoneAVX2(const UInt8 * ranks, size_t count, UInt8 * bitmap, UInt8 threshold)
{
    return partitionAVX2<PartitionKind::None>(ranks, nullptr, nullptr, bitmap, count, threshold);
}

/// WIDTH lanes, 16 or 32, in the first lanes of a vector.
template <size_t WIDTH>
ALWAYS_INLINE __m256i loadLanes(const UInt8 * p)
{
    if constexpr (WIDTH == 32)
        return load256(p);
    else
        return _mm256_zextsi128_si256(load128(p));
}

template <size_t WIDTH>
ALWAYS_INLINE void storeLanes(UInt8 * p, __m256i v)
{
    if constexpr (WIDTH == 32)
        store256(p, v);
    else
        store128(p, _mm256_castsi256_si128(v));
}

/// Adds the codes of the step STEP (of the 8) of a group of lanes to the columns, which are the bytes
/// of the lanes: a code takes DEPTH bits of its lane from the bit `STEP * DEPTH`. The first code of a column
/// is assigned, the next ones are joined to it. There are no shifts of bytes: a shift of 16 bits also moves
/// bits from one byte of a pair to the other one, and the mask removes them.
template <size_t DEPTH, size_t STEP>
ALWAYS_INLINE void verticalInsert(__m256i * columns, __m256i codes)
{
    constexpr size_t COLUMN = (STEP * DEPTH) >> 3;
    constexpr size_t SHIFT = (STEP * DEPTH) & 7;
    if constexpr (SHIFT == 0)
    {
        columns[COLUMN] = codes;
    }
    else
    {
        const __m256i lower_bits = _mm256_and_si256(_mm256_slli_epi16(codes, SHIFT), _mm256_set1_epi8(static_cast<char>(0xFF << SHIFT)));
        columns[COLUMN] = _mm256_or_si256(columns[COLUMN], lower_bits);
        /// The bits of the code that do not fit start the next column.
        if constexpr (SHIFT + DEPTH > 8)
            columns[COLUMN + 1]
                = _mm256_and_si256(_mm256_srli_epi16(codes, 8 - SHIFT), _mm256_set1_epi8(static_cast<char>(0xFF >> (8 - SHIFT))));
    }
}

/// Packs WIDTH lanes (16 or 32) from the lane `offset` of a block of `lanes` lanes: the ranks of a step
/// and the bytes of a column are at a stride of `lanes`. Loads the 8 steps and stores the DEPTH columns of the lanes.
/// The subtraction saturates as in the reference; a rank is not below the base.
template <size_t DEPTH, size_t WIDTH>
ALWAYS_INLINE void verticalPackLanes(UInt8 * dst, const UInt8 * ranks, size_t lanes, size_t offset, __m256i base)
{
    __m256i columns[8] = {};
    verticalInsert<DEPTH, 0>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + offset), base));
    verticalInsert<DEPTH, 1>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + lanes + offset), base));
    verticalInsert<DEPTH, 2>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + 2 * lanes + offset), base));
    verticalInsert<DEPTH, 3>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + 3 * lanes + offset), base));
    verticalInsert<DEPTH, 4>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + 4 * lanes + offset), base));
    verticalInsert<DEPTH, 5>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + 5 * lanes + offset), base));
    verticalInsert<DEPTH, 6>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + 6 * lanes + offset), base));
    verticalInsert<DEPTH, 7>(columns, _mm256_subs_epu8(loadLanes<WIDTH>(ranks + 7 * lanes + offset), base));
    for (size_t column = 0; column < DEPTH; ++column)
        storeLanes<WIDTH>(dst + column * lanes + offset, columns[column]);
}

/// Packs the 16 codes of DEPTH bits in each half of the vector into the first `2 * DEPTH` bytes of the half.
/// The bytes after them are zero, except for the depth 4: its 8 bytes are repeated.
/// The codes are joined by multiplications: of the bytes by 1 and 2^DEPTH with the sum of every two products,
/// then the same for the sums; the four codes in the upper 32 bits of every 64 are then shifted down to the four
/// in the lower bits, and a shuffle gathers the bytes.
template <size_t DEPTH>
ALWAYS_INLINE __m256i packCodes(__m256i codes)
{
    if constexpr (DEPTH == 8)
    {
        return codes;
    }
    else if constexpr (DEPTH == 4)
    {
        const __m256i pairs = _mm256_maddubs_epi16(_mm256_set1_epi16(0x1001), codes);
        return _mm256_packus_epi16(pairs, pairs);
    }
    else
    {
        const __m256i pair_weights = _mm256_set1_epi16(static_cast<Int16>(1 | (1 << (DEPTH + 8))));
        const __m256i four_weights = _mm256_set1_epi32(1 | (1 << (2 * DEPTH + 16)));
        const __m256i lower_four = _mm256_set1_epi64x((Int64(1) << (4 * DEPTH)) - 1);
        const __m256i fours = _mm256_madd_epi16(_mm256_maddubs_epi16(pair_weights, codes), four_weights);
        const __m256i upper_four = _mm256_andnot_si256(lower_four, _mm256_srli_epi64(fours, 32 - 4 * DEPTH));
        const __m256i eights = _mm256_or_si256(_mm256_and_si256(fours, lower_four), upper_four);
        return _mm256_shuffle_epi8(eights, load256(natural_pack_shuffles.gather[DEPTH]));
    }
}

/// Stores the first SIZE lanes of the vector: 16, 8 or 4 bytes with one store, the other sizes with two
/// that overlap.
template <size_t SIZE>
ALWAYS_INLINE void storeFirst(UInt8 * p, __m128i v)
{
    if constexpr (SIZE == 16)
    {
        store128(p, v);
    }
    else if constexpr (SIZE == 8)
    {
        store64(p, v);
    }
    else if constexpr (SIZE == 4)
    {
        unalignedStoreLittleEndian<UInt32>(p, static_cast<UInt32>(_mm_cvtsi128_si32(v)));
    }
    else if constexpr (SIZE == 6)
    {
        unalignedStoreLittleEndian<UInt32>(p, static_cast<UInt32>(_mm_cvtsi128_si32(v)));
        unalignedStoreLittleEndian<UInt32>(p + 2, static_cast<UInt32>(_mm_cvtsi128_si32(_mm_srli_si128(v, 2))));
    }
    else
    {
        static_assert(SIZE == 10 || SIZE == 12 || SIZE == 14);
        store64(p, v);
        store64(p + SIZE - 8, _mm_srli_si128(v, SIZE - 8));
    }
}

/// Packs the codes in the natural order: 32 in a step, then 16, then the rest in a vector with zeros after it.
/// Writes exactly `(count * DEPTH + 7) / 8` bytes.
template <size_t DEPTH>
ALWAYS_INLINE void naturalPackAVX2(UInt8 * dst, const UInt8 * ranks, size_t count, __m256i base)
{
    /// The 16 codes of the depths 4 and 8 fill their store of 16 bytes; of the other depths, only `2 * DEPTH` of them.
    constexpr bool FILLS_STORES = DEPTH == 4 || DEPTH == 8;
    const UInt8 * const dst_end = dst + ((count * DEPTH + 7) >> 3);

    for (; count >= 32; count -= 32)
    {
        /// The second store of the step ends `2 * DEPTH + 16` bytes from `dst`, with zeros after its codes:
        /// it must end inside the codes, and the next steps write the bytes of the zeros again.
        if (!FILLS_STORES && static_cast<size_t>(dst_end - dst) < 2 * DEPTH + 16)
            break;
        const __m256i packed = packCodes<DEPTH>(_mm256_subs_epu8(load256(ranks), base));
        if constexpr (DEPTH == 8)
        {
            store256(dst, packed);
        }
        else if constexpr (DEPTH == 4)
        {
            store128(dst, _mm256_castsi256_si128(_mm256_permute4x64_epi64(packed, 0x08)));
        }
        else
        {
            store128(dst, _mm256_castsi256_si128(packed));
            store128(dst + 2 * DEPTH, _mm256_extracti128_si256(packed, 1));
        }
        ranks += 32;
        dst += 4 * DEPTH;
    }

    for (; count >= 16; count -= 16)
    {
        const __m256i packed = packCodes<DEPTH>(_mm256_subs_epu8(_mm256_zextsi128_si256(load128(ranks)), base));
        storeFirst<2 * DEPTH>(dst, _mm256_castsi256_si128(packed));
        ranks += 16;
        dst += 2 * DEPTH;
    }

    if (count)
    {
        /// The lanes after the ranks are zero, and the subtraction of the base saturates: they stay zero,
        /// and they are the zero bits after the last code.
        const __m256i packed = packCodes<DEPTH>(_mm256_subs_epu8(_mm256_zextsi128_si256(loadExact(ranks, count)), base));
        storeExact(dst, (count * DEPTH + 7) >> 3, _mm256_castsi256_si128(packed));
    }
}

/// The codes of DEPTH bits of a flat region: `in_512` of them in blocks of 512, the next `in_128` in blocks of 128,
/// the other ones in the natural order.
template <size_t DEPTH>
ALWAYS_INLINE void packDepthAVX2(UInt8 * dst, const UInt8 * ranks, size_t count, size_t in_512, size_t in_128, UInt8 base_)
{
    const __m256i base = _mm256_set1_epi8(static_cast<char>(base_));
    if constexpr (DEPTH < 8)
    {
        for (size_t done = 0; done < in_512; done += 512)
        {
            /// The reference packs a block of the depth 7 in four quarters and of the other depths in two halves:
            /// by its measurements.
            if constexpr (DEPTH == 7)
            {
                verticalPackLanes<DEPTH, 16>(dst, ranks, 64, 0, base);
                verticalPackLanes<DEPTH, 16>(dst, ranks, 64, 16, base);
                verticalPackLanes<DEPTH, 16>(dst, ranks, 64, 32, base);
                verticalPackLanes<DEPTH, 16>(dst, ranks, 64, 48, base);
            }
            else
            {
                verticalPackLanes<DEPTH, 32>(dst, ranks, 64, 0, base);
                verticalPackLanes<DEPTH, 32>(dst, ranks, 64, 32, base);
            }
            ranks += 512;
            dst += 64 * DEPTH;
        }
        for (size_t done = 0; done < in_128; done += 128)
        {
            verticalPackLanes<DEPTH, 16>(dst, ranks, 16, 0, base);
            ranks += 128;
            dst += 16 * DEPTH;
        }
    }
    naturalPackAVX2<DEPTH>(dst, ranks, count - in_512 - in_128, base);
}

/// `depth` is from 2 to 8, and every code `ranks[i] - base` is below 2^depth.
NO_INLINE void packAVX2(UInt8 * dst, const UInt8 * ranks, size_t count, size_t depth, UInt8 base)
{
    size_t in_512 = 0;
    size_t in_128 = 0;
    verticalSplit(count, depth, in_512, in_128);
    switch (depth)
    {
        case 2: packDepthAVX2<2>(dst, ranks, count, in_512, in_128, base); break;
        case 3: packDepthAVX2<3>(dst, ranks, count, in_512, in_128, base); break;
        case 4: packDepthAVX2<4>(dst, ranks, count, in_512, in_128, base); break;
        case 5: packDepthAVX2<5>(dst, ranks, count, in_512, in_128, base); break;
        case 6: packDepthAVX2<6>(dst, ranks, count, in_512, in_128, base); break;
        case 7: packDepthAVX2<7>(dst, ranks, count, in_512, in_128, base); break;
        default: packDepthAVX2<8>(dst, ranks, count, in_512, in_128, base); break;
    }
}

#endif


/// The kernels that the encoder calls. An implementation for another instruction set is added here:
/// the callers do not change.
namespace Kernel
{

/// Sets `ranks[i] = value_to_rank[src[i]]` for the `count` values and returns the largest rank.
ALWAYS_INLINE UInt8 gather(UInt8 * ranks, const UInt8 * src, size_t count, const UInt8 * value_to_rank)
{
#if defined(MINLZ_PIVCO_AVX2)
    return gatherAVX2(ranks, src, count, value_to_rank);
#elif defined(MINLZ_PIVCO_NEON)
    size_t vectors = count & ~size_t(15);
    UInt8 largest = 0;
    if (vectors)
        largest = gatherNEON(ranks, src, vectors, value_to_rank);
    return std::max(largest, gatherGeneric(ranks + vectors, src + vectors, count - vectors, value_to_rank));
#else
    return gatherGeneric(ranks, src, count, value_to_rank);
#endif
}

/// Splits the `count` ranks by `rank > threshold`: writes the bitmap to `bitmap` (the unused bits of its last byte
/// are zero), moves the ranks that go right, in order, to `right`, compacts the other ones in place, in order.
/// Returns the number of the ranks that went right. `right` has room for `count + RANK_SLACK` bytes
/// and `bitmap` for `(count + 7) / 8 + RANK_SLACK`.
ALWAYS_INLINE size_t partitionFull(UInt8 * ranks, size_t count, UInt8 * right, UInt8 * bitmap, UInt8 threshold)
{
#if defined(MINLZ_PIVCO_AVX2)
    return partitionFullAVX2(ranks, count, right, bitmap, threshold);
#elif defined(MINLZ_PIVCO_NEON)
    size_t steps = count & ~size_t(63);
    size_t num_right = 0;
    if (steps)
        num_right = partitionFullNEON(ranks, steps, right, bitmap, threshold);
    /// The rest compacts its ranks in place: they follow the `steps - num_right` ones of the steps.
    size_t rest_right = partitionFullGeneric(ranks + steps, count - steps, right + num_right, bitmap + (steps >> 3), threshold);
    memmove(ranks + steps - num_right, ranks + steps, count - steps - rest_right);
    return num_right + rest_right;
#else
    return partitionFullGeneric(ranks, count, right, bitmap, threshold);
#endif
}

/// `partitionFull` without compacting the ranks that stay left.
ALWAYS_INLINE size_t partitionRight(const UInt8 * ranks, size_t count, UInt8 * right, UInt8 * bitmap, UInt8 threshold)
{
#if defined(MINLZ_PIVCO_AVX2)
    return partitionRightAVX2(ranks, count, right, bitmap, threshold);
#elif defined(MINLZ_PIVCO_NEON)
    size_t steps = count & ~size_t(7);
    size_t num_right = 0;
    if (steps)
        num_right = partitionRightNEON(ranks, steps, right, bitmap, threshold);
    return num_right + partitionRightGeneric(ranks + steps, count - steps, right + num_right, bitmap + (steps >> 3), threshold);
#else
    return partitionRightGeneric(ranks, count, right, bitmap, threshold);
#endif
}

/// Writes only the bitmap and returns the number of its set bits.
ALWAYS_INLINE size_t partitionNone(const UInt8 * ranks, size_t count, UInt8 * bitmap, UInt8 threshold)
{
#if defined(MINLZ_PIVCO_AVX2)
    return partitionNoneAVX2(ranks, count, bitmap, threshold);
#elif defined(MINLZ_PIVCO_NEON)
    size_t steps = count & ~size_t(7);
    size_t num_right = 0;
    if (steps)
        num_right = partitionNoneNEON(ranks, steps, bitmap, threshold);
    return num_right + partitionNoneGeneric(ranks + steps, count - steps, bitmap + (steps >> 3), threshold);
#else
    return partitionNoneGeneric(ranks, count, bitmap, threshold);
#endif
}

/// Writes the codes `ranks[i] - base` of `depth` bits (2 to 8) of a flat region to exactly
/// `(count * depth + 7) / 8` bytes at `dst`; the unused bits of the last byte are zero.
ALWAYS_INLINE void pack(UInt8 * dst, const UInt8 * ranks, size_t count, size_t depth, UInt8 base)
{
#if defined(MINLZ_PIVCO_AVX2)
    packAVX2(dst, ranks, count, depth, base);
#elif defined(MINLZ_PIVCO_NEON)
    size_t in_512 = 0;
    size_t in_128 = 0;
    verticalSplit(count, depth, in_512, in_128);
    size_t size = (count * depth + 7) >> 3;
    if (in_512)
        verticalPackNEON(dst, ranks, in_512, 64, depth, base);
    dst += in_512 * depth / 8;
    ranks += in_512;
    if (in_128)
        verticalPackNEON(dst, ranks, in_128, 16, depth, base);
    dst += in_128 * depth / 8;
    ranks += in_128;
    size -= (in_512 + in_128) * depth / 8;
    count -= in_512 + in_128;
    size_t packed = 0;
    if (count >= 16)
        packed = naturalPackNEON(dst, size, ranks, count, depth, base);
    naturalPackGeneric(dst + packed * depth / 8, size - packed * depth / 8, ranks + packed, count - packed, depth, base);
#else
    packGeneric(dst, ranks, count, depth, base);
#endif
}

/// Adds the numbers of the bytes of [src, src + size) to the 256 counts.
ALWAYS_INLINE void histogram(UInt32 * counts, const UInt8 * src, size_t size)
{
    histogramGeneric(counts, src, size);
}

}


/// The walk over the coding tree that writes a block.
struct Walk
{
    const Table & table;
    /// The bitmaps of the nodes that wait for their subtrees, `stage_slot` bytes for every depth.
    UInt8 * stage = nullptr;
    size_t stage_slot = 0;
    UInt8 * out = nullptr;
    size_t position = 0;

    /// Writes the subtree of the record: the number of the values that go right before the subtrees,
    /// the subtree with more values first, the bitmap after them. `ranks` are the `count` ranks of the values
    /// of the subtree; `spare` is the memory for the ranks that go right at this node and at all the nodes below.
    void node(size_t record_index, UInt8 * ranks, size_t count, UInt8 * spare, size_t depth)
    {
        if (!count)
            return;

        const Record record = table.records[record_index];
        const UInt8 kind = record.kind();
        if (kind == KIND_FLAT)
        {
            size_t flat_depth = record.flatDepth();
            Kernel::pack(out + position, ranks, count, flat_depth, record.param);
            position += (count * flat_depth + 7) >> 3;
            return;
        }

        chassert(depth < STAGE_SLOTS);
        UInt8 * bitmap = stage + depth * stage_slot;
        size_t num_right = 0;
        if (kind == KIND_BOTH)
            num_right = Kernel::partitionNone(ranks, count, bitmap, record.param);
        else if (kind == KIND_LEAF_LEFT)
            num_right = Kernel::partitionRight(ranks, count, spare, bitmap, record.param);
        else
            num_right = Kernel::partitionFull(ranks, count, spare, bitmap, record.param);

        if (kind != KIND_BOTH)
        {
            size_t num_left = count - num_right;
            unalignedStoreLittleEndian<UInt16>(out + position, static_cast<UInt16>(num_right));
            position += 2;
            /// The ranks that went right are the first ones of `spare`; the nodes below put theirs after them.
            UInt8 * right_ranks = spare;
            UInt8 * rest = spare + num_right;
            if (kind == KIND_LEAF_LEFT)
            {
                node(record_index + 1, right_ranks, num_right, rest, depth + 1);
            }
            else if (num_right > num_left)
            {
                node(record_index + record.right, right_ranks, num_right, rest, depth + 1);
                node(record_index + 1, ranks, num_left, rest, depth + 1);
            }
            else
            {
                node(record_index + 1, ranks, num_left, rest, depth + 1);
                node(record_index + record.right, right_ranks, num_right, rest, depth + 1);
            }
        }

        size_t bitmap_size = (count + 7) >> 3;
        memcpy(out + position, bitmap, bitmap_size);
        position += bitmap_size;
    }
};

}


bool buildLengths(const UInt64 * histogram, size_t size, UInt8 * lengths)
{
    chassert(size <= 256);
    memset(lengths, 0, 256);

    Leaf leaves[256];
    /// The values with a count, ascending.
    UInt8 used[256];
    size_t num_used = 0;
    UInt64 all_bits = 0;
    for (size_t value = 0; value < size; ++value)
    {
        UInt64 count = histogram[value];
        /// Without a branch: the place is written again unless the count is not zero.
        /// It is below 256 here: there are not more values before this one.
        leaves[num_used] = Leaf{.count = count, .value = static_cast<UInt8>(value)};
        used[num_used] = static_cast<UInt8>(value);
        num_used += count != 0;
        all_bits |= count;
    }

    if (num_used == 0)
        return false;
    if (num_used == 1)
    {
        lengths[used[0]] = 1;
        return true;
    }

    sortLeaves(leaves, num_used, all_bits);

    /// The Huffman tree with two queues: the leaves in the order of (count, value), and the internal nodes
    /// in the order of their creation, which is the order of their counts. A leaf wins a tie.
    /// After the last internal node there is a count that no leaf is above, so that a leaf is taken
    /// when there is no internal node to take.
    constexpr size_t MAX_NODES = 2 * 256 - 1;
    UInt64 counts[MAX_NODES + 1];
    UInt16 parent[MAX_NODES];
    for (size_t i = 0; i < num_used; ++i)
        counts[i] = leaves[i].count;

    size_t next_leaf = 0;
    size_t next_internal = num_used;
    size_t num_nodes = num_used;
    counts[num_nodes] = UINT64_MAX;
    for (size_t i = 0; i + 1 < num_used; ++i)
    {
        /// The two nodes with the smallest counts. (The increments are not in branches, and not in a function:
        /// the positions of the queues must stay in registers.)
        const bool first_is_leaf = next_leaf < num_used && counts[next_leaf] <= counts[next_internal];
        const size_t first = first_is_leaf ? next_leaf : next_internal;
        next_leaf += first_is_leaf;
        next_internal += !first_is_leaf;

        const bool second_is_leaf = next_leaf < num_used && counts[next_leaf] <= counts[next_internal];
        const size_t second = second_is_leaf ? next_leaf : next_internal;
        next_leaf += second_is_leaf;
        next_internal += !second_is_leaf;

        counts[num_nodes] = addWithWraparound(counts[first], counts[second]);
        parent[first] = static_cast<UInt16>(num_nodes);
        parent[second] = static_cast<UInt16>(num_nodes);
        ++num_nodes;
        counts[num_nodes] = UINT64_MAX;
    }

    /// A node is created after its children, so a walk from the root (the last node) sees a parent before its children.
    /// The deepest leaf of 256 is at the depth 255.
    UInt8 depth[MAX_NODES];
    depth[num_nodes - 1] = 0;
    for (size_t i = num_nodes - 1; i > 0; --i)
        depth[i - 1] = static_cast<UInt8>(depth[parent[i - 1]] + 1);

    UInt8 longest = 0;
    for (size_t i = 0; i < num_used; ++i)
    {
        lengths[leaves[i].value] = depth[i];
        longest = std::max(longest, depth[i]);
    }

    if (longest > MAX_CODE_LENGTH)
        limitLengths(lengths, used, num_used);
    return true;
}


Encoder::Encoder(UInt8 * scratch_, size_t max_count_)
    : scratch(scratch_)
    , max_count(std::min(max_count_, MAX_BLOCK_SIZE))
{
}

void Encoder::histogram(UInt64 * counts, const UInt8 * src, size_t size) const
{
    if (size < HISTOGRAM_DIRECT)
    {
        for (size_t i = 0; i < size; ++i)
            ++counts[src[i]];
        return;
    }

    /// The kernels count in 32 bits.
    constexpr size_t MAX_STEP = 0xFFFFFFFF;
    while (size)
    {
        size_t step = std::min(size, MAX_STEP);
        UInt32 part[256] = {};
        Kernel::histogram(part, src, step);
        for (size_t value = 0; value < 256; ++value)
            counts[value] += part[value];
        src += step;
        size -= step;
    }
}

namespace
{

/// The parts of the scratch memory for `count` values. The ranks of the values; then the ranks that go right
/// at the nodes on the way down: a node that writes them has a subtree of at least two levels below it,
/// so there are at most `MAX_CODE_LENGTH - 1` such nodes on a path, with at most `count` ranks each;
/// then the bitmaps of the nodes of a path. The kernels write whole vectors, so every part has `RANK_SLACK` more.
size_t ranksSize(size_t count) { return count + RANK_SLACK; }
size_t spareSize(size_t count) { return (MAX_CODE_LENGTH - 1) * count + RANK_SLACK; }
size_t stageSlot(size_t count) { return ((count + 7) >> 3) + RANK_SLACK; }

}

size_t Encoder::scratchSize(size_t max_count)
{
    const size_t count = std::min(max_count, MAX_BLOCK_SIZE);
    /// With the room to align the memory.
    return ranksSize(count) + spareSize(count) + STAGE_SLOTS * stageSlot(count) + SCRATCH_ALIGNMENT;
}

bool Encoder::encode(UInt8 * dst, size_t dst_size, const UInt8 * src, size_t count, const Table & table) const
{
    chassert(count >= 1 && count <= max_count);
    if (count == 0 || count > max_count || !table.valid())
        return false;

    const size_t stage_slot = stageSlot(max_count);
    UInt8 * memory = scratch;
    memory += (SCRATCH_ALIGNMENT - reinterpret_cast<uintptr_t>(memory) % SCRATCH_ALIGNMENT) % SCRATCH_ALIGNMENT;
    UInt8 * ranks = memory;
    UInt8 * spare = ranks + ranksSize(max_count);
    UInt8 * stage = spare + spareSize(max_count);

    /// The values without a code have the rank 0xFF, which is a rank of a value only in a table of 256 values.
    if (Kernel::gather(ranks, src, count, table.value_to_rank) == 0xFF && table.num_ranks < 256)
        return false;

    Walk walk{.table = table, .stage = stage, .stage_slot = stage_slot, .out = dst};
    walk.node(0, ranks, count, spare, 0);
    chassert(walk.position == dst_size);
    return walk.position == dst_size;
}

}
