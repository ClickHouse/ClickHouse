#include <IO/Deflate/Decompressor.h>

#include <IO/Deflate/CPUFeatures.h>

#include <base/sanitizer_defs.h>
#include <base/simd.h>

#include <algorithm>
#include <cstring>

#if CH_SIMD_ARM
#    include <arm_neon.h>
#elif defined(__x86_64__)
#    include <immintrin.h>
#endif


namespace DB::Deflate
{

namespace
{

/** An entry of a decoding table is 32 bits:
  *
  *   bits 0-7:    the number of bits of the input to consume: the length of the codeword(s) plus, for a match length
  *                or offset, the number of the extra bits; for a pointer to a subtable, the number of bits of the main table.
  *   bits 8-11:   for a match length or offset, the length of the codeword(s) that precede the extra bits;
  *                for a pointer to a subtable, the number of bits of its index.
  *   bits 11-13:  flags: a pointer to a subtable (bit 11, meaningful only together with bit 12), an exceptional entry (bit 12),
  *                literals (bit 13). Bits 12 and 13 are zero in the entries of match lengths and offsets, so that bits 8-13 are the amount
  *                of a shift as is.
  *   bits 14-29:  for literals, one or two of them, the first one in the lower byte; for a match length, a literal
  *                that precedes it (if any) in the lower byte and the base of the length minus 3 in the upper byte;
  *                for an offset, its base; for a pointer to a subtable, the index of its first entry. For another entry
  *                with `ENTRY_EXCEPTIONAL`, zero means the end of a block and non-zero means an invalid symbol.
  *   bits 30-31:  the number of the literals in the entry: 1 or 2 for literals, 0 or 1 for a match length.
  *
  * So one entry can tell to output two literals, or a literal and then a match: such entries are made for the short
  * codewords that fit into the index of the main table together. It halves the chain of dependent table lookups there.
  *
  * The lower byte is subtracted from the number of the available bits by subtracting the whole entry,
  * so only the lower byte of that counter is meaningful.
  */
constexpr UInt32 ENTRY_LITERAL = 1U << 13;
constexpr UInt32 ENTRY_EXCEPTIONAL = 1U << 12;
constexpr UInt32 ENTRY_SUBTABLE = 1U << 11;

constexpr UInt32 ENTRY_PAYLOAD_SHIFT = 14;
constexpr UInt32 ENTRY_LENGTH_SHIFT = 22;
constexpr UInt32 ENTRY_COUNT_SHIFT = 30;

constexpr UInt32 ENTRY_INVALID_SYMBOL = ENTRY_EXCEPTIONAL | (1U << ENTRY_PAYLOAD_SHIFT);

/// What an entry is without the length of its codeword, for every symbol.
struct DecodeResults
{
    UInt32 precode[NUM_PRECODE_SYMS];
    UInt32 litlen[NUM_LITLEN_SYMS];
    UInt32 offset[NUM_OFFSET_SYMS];
};

constexpr DecodeResults makeDecodeResults()
{
    DecodeResults res{};
    for (UInt32 sym = 0; sym < NUM_PRECODE_SYMS; ++sym)
        res.precode[sym] = sym << ENTRY_PAYLOAD_SHIFT;

    for (UInt32 sym = 0; sym < NUM_LITERALS; ++sym)
        res.litlen[sym] = ENTRY_LITERAL | (1U << ENTRY_COUNT_SHIFT) | (sym << ENTRY_PAYLOAD_SHIFT);
    res.litlen[END_OF_BLOCK] = ENTRY_EXCEPTIONAL;
    for (UInt32 i = 0; i < NUM_LEN_SYMS; ++i)
        res.litlen[FIRST_LEN_SYM + i] = (static_cast<UInt32>(LENGTH_BASE[i] - MIN_MATCH_LEN) << ENTRY_LENGTH_SHIFT) | LENGTH_EXTRA_BITS[i];
    for (UInt32 sym = NUM_VALID_LITLEN_SYMS; sym < NUM_LITLEN_SYMS; ++sym)
        res.litlen[sym] = ENTRY_INVALID_SYMBOL;

    for (UInt32 sym = 0; sym < NUM_VALID_OFFSET_SYMS; ++sym)
        res.offset[sym] = (static_cast<UInt32>(OFFSET_BASE[sym]) << ENTRY_PAYLOAD_SHIFT) | OFFSET_EXTRA_BITS[sym];
    for (UInt32 sym = NUM_VALID_OFFSET_SYMS; sym < NUM_OFFSET_SYMS; ++sym)
        res.offset[sym] = ENTRY_INVALID_SYMBOL;
    return res;
}

constexpr DecodeResults decode_results = makeDecodeResults();

ALWAYS_INLINE constexpr UInt32 makeEntry(UInt32 result, UInt32 len)
{
    /// The length of the codeword goes to the second byte as well only for the entries that have extra bits.
    return (result & (ENTRY_LITERAL | ENTRY_EXCEPTIONAL)) ? result + len : result + len * 0x101;
}

enum class IncompleteCode : UInt8
{
    /// The code must be complete (the precode).
    Forbidden,
    /// A code with no codewords at all, or with a single codeword of one bit, is accepted (zlib does the same).
    /// The unused codewords decode to an invalid symbol.
    AllowEmptyOrSingle,
};

/// The codewords that are short enough to share an entry of the main table with another codeword,
/// in the canonical order (so the lengths do not decrease).
struct ShortCodewords /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
{
    struct Item
    {
        /// The entry of the table for the symbol.
        UInt32 entry;
        /// The codeword, bit-reversed: it is the index of its first entry in the table.
        UInt16 codeword;
        UInt8 len;
    };

    UInt32 count = 0;
    Item items[NUM_LITLEN_SYMS]; /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
};

/// The codewords of DEFLATE are read from the lower bits of the input, so the index of a table is a codeword
/// with the order of its bits reversed.
#if defined(__aarch64__)
ALWAYS_INLINE constexpr UInt32 reverseBits(UInt32 value, UInt32 len)
{
    return __builtin_bitreverse32(value) >> (32 - len);
}
#else
constexpr UInt32 MAX_REVERSED_BITS = Decompressor::LITLEN_TABLE_BITS;

struct ReversedBits
{
    UInt16 values[1U << MAX_REVERSED_BITS];
};

constexpr ReversedBits makeReversedBits()
{
    ReversedBits res{};
    for (UInt32 i = 0; i < (1U << MAX_REVERSED_BITS); ++i)
        res.values[i] = static_cast<UInt16>(__builtin_bitreverse32(i) >> (32 - MAX_REVERSED_BITS));
    return res;
}

constexpr ReversedBits reversed_bits = makeReversedBits();

/// For `len` up to `MAX_REVERSED_BITS`.
ALWAYS_INLINE constexpr UInt32 reverseBits(UInt32 value, UInt32 len)
{
    return reversed_bits.values[value] >> (MAX_REVERSED_BITS - len);
}
#endif

/** Build a table to decode a canonical Huffman code that is given by the lengths of the codewords.
  *
  * The main table is indexed with `table_bits` bits of the input; the longer codewords continue in subtables after it.
  * If `table_bits_ret` is not null, the main table is made as small as the longest codeword allows.
  * If `short_codewords` is not null, the codewords that can be combined with another one are written there.
  *
  * Returns false if the lengths do not form a valid code.
  *
  * For a small block, building the tables takes more time than decoding the data, so it is written to avoid
  * long chains of dependent operations: see the comments inside.
  */
constexpr bool buildDecodeTable(
    UInt32 * table,
    const UInt8 * lens,
    UInt32 num_syms,
    const UInt32 * results,
    UInt32 table_bits,
    UInt32 max_codeword_len,
    UInt16 * sorted_syms,
    UInt8 * table_bits_ret,
    IncompleteCode incomplete,
    ShortCodewords * short_codewords = nullptr)
{
    UInt32 len_counts[MAX_CODEWORD_LEN + 1] = {};

    /** Count the codewords of every length and sort the symbols by the length of the codeword, then by the value:
      * this is the order of the canonical codewords.
      *
      * An increment of a counter in memory waits for the previous increment of the same counter, and the lengths
      * of adjacent symbols are often equal. So the symbols are split into four parts with their own counters:
      * four independent chains of increments run in parallel.
      */
    constexpr UInt32 parts = 4;
    UInt16 part_counts[parts][MAX_CODEWORD_LEN + 1] = {};
    UInt16 part_offsets[parts][MAX_CODEWORD_LEN + 1] = {};
    const UInt32 part_size = num_syms / parts;

    for (UInt32 i = 0; i < part_size; ++i)
    {
        ++part_counts[0][lens[i]];
        ++part_counts[1][lens[part_size + i]];
        ++part_counts[2][lens[2 * part_size + i]];
        ++part_counts[3][lens[3 * part_size + i]];
    }
    for (UInt32 sym = parts * part_size; sym < num_syms; ++sym)
        ++part_counts[3][lens[sym]];

    UInt32 offset = 0;
    for (UInt32 len = 0; len <= MAX_CODEWORD_LEN; ++len)
    {
        for (UInt32 part = 0; part < parts; ++part)
        {
            part_offsets[part][len] = static_cast<UInt16>(offset);
            offset += part_counts[part][len];
            len_counts[len] += part_counts[part][len];
        }
    }

    for (UInt32 i = 0; i < part_size; ++i)
    {
        sorted_syms[part_offsets[0][lens[i]]] = static_cast<UInt16>(i);
        ++part_offsets[0][lens[i]];
        sorted_syms[part_offsets[1][lens[part_size + i]]] = static_cast<UInt16>(part_size + i);
        ++part_offsets[1][lens[part_size + i]];
        sorted_syms[part_offsets[2][lens[2 * part_size + i]]] = static_cast<UInt16>(2 * part_size + i);
        ++part_offsets[2][lens[2 * part_size + i]];
        sorted_syms[part_offsets[3][lens[3 * part_size + i]]] = static_cast<UInt16>(3 * part_size + i);
        ++part_offsets[3][lens[3 * part_size + i]];
    }
    for (UInt32 sym = parts * part_size; sym < num_syms; ++sym)
    {
        sorted_syms[part_offsets[3][lens[sym]]] = static_cast<UInt16>(sym);
        ++part_offsets[3][lens[sym]];
    }

    /// Skip the unused symbols.
    sorted_syms += len_counts[0];

    while (max_codeword_len > 1 && len_counts[max_codeword_len] == 0)
        --max_codeword_len;

    if (table_bits_ret)
    {
        table_bits = std::min(table_bits, max_codeword_len);
        *table_bits_ret = static_cast<UInt8>(table_bits);
    }

    /// The used part of the space of codewords, in units of 2^-max_codeword_len.
    UInt32 codespace_used = 0;
    for (UInt32 len = 1; len <= max_codeword_len; ++len)
        codespace_used = (codespace_used << 1) + len_counts[len];

    const UInt32 table_size = 1U << table_bits;

    if (codespace_used > (1U << max_codeword_len)) [[unlikely]]
        return false;

    if (codespace_used < (1U << max_codeword_len)) [[unlikely]]
    {
        if (incomplete == IncompleteCode::Forbidden)
            return false;

        if (codespace_used == 0)
        {
            for (UInt32 i = 0; i < table_size; ++i)
                table[i] = ENTRY_INVALID_SYMBOL + 1;
            return true;
        }

        if (codespace_used != (1U << (max_codeword_len - 1)) || len_counts[1] != 1)
            return false;

        /// The only codeword is "0".
        const UInt32 entry = makeEntry(results[sorted_syms[0]], 1);
        for (UInt32 i = 0; i < table_size; i += 2)
        {
            table[i] = entry;
            table[i + 1] = ENTRY_INVALID_SYMBOL + 1;
        }
        return true;
    }

    /** The code is complete. First, the codewords that are not longer than `table_bits`.
      *
      * A codeword of `len` bits owns every entry whose lower `len` bits equal it, that is, entries that are 2^len apart.
      * Instead of storing with a stride, the table is treated as having 2^len entries while the codewords of this
      * length are processed, and it is doubled by copying when the length grows. The entries that were not set
      * at the time of a copy are set later, because the code is complete.
      *
      * The canonical codewords of one length are consecutive numbers, so their places in the table
      * are calculated independently of each other.
      */
    UInt32 len = 1;
    while (len_counts[len] == 0)
        ++len;

    /// A codeword can share an entry with another one if there is room for the shortest codeword after it.
    const UInt32 max_short_len = short_codewords && table_bits > len ? table_bits - len : 0;

    /// The first codeword of the current length, as a number (the first bit of a codeword is the highest one).
    UInt32 code = 0;
    UInt32 cur_table_end = 1U << len;
    for (; len <= table_bits; ++len)
    {
        const UInt32 count = len_counts[len];
        for (UInt32 i = 0; i < count; ++i)
        {
            const UInt32 entry = makeEntry(results[sorted_syms[i]], len);
            const UInt32 index = reverseBits(code + i, len);
            table[index] = entry;
            if (len <= max_short_len)
            {
                short_codewords->items[short_codewords->count] = {entry, static_cast<UInt16>(index), static_cast<UInt8>(len)};
                ++short_codewords->count;
            }
        }
        sorted_syms += count;
        code = (code + count) << 1;

        if (len < table_bits)
        {
            std::copy_n(table, cur_table_end, table + cur_table_end);
            cur_table_end <<= 1;
        }
    }

    if (len > max_codeword_len)
        return true;

    /** The codewords that are longer than `table_bits` go to subtables. There are few of them,
      * so here the next codeword (with the bits reversed) is obtained from the previous one.
      */
    UInt32 count = len_counts[len];
    while (count == 0)
    {
        code <<= 1;
        ++len;
        count = len_counts[len];
    }
    UInt32 codeword = __builtin_bitreverse32(code) >> (32 - len);

    cur_table_end = table_size;
    UInt32 subtable_prefix = ~0U;
    UInt32 subtable_start = 0;
    while (true)
    {
        /// Start a new subtable when the first `table_bits` bits of the codeword change.
        if ((codeword & (table_size - 1)) != subtable_prefix)
        {
            subtable_prefix = codeword & (table_size - 1);
            subtable_start = cur_table_end;

            /// A subtable for a codeword of `table_bits + n` bits has 2^n entries, or more if there are not enough
            /// codewords of this length to fill it: then the longer ones are brought in until it is full.
            UInt32 subtable_bits = len - table_bits;
            UInt32 subtable_codespace_used = count;
            while (subtable_codespace_used < (1U << subtable_bits))
            {
                ++subtable_bits;
                subtable_codespace_used = (subtable_codespace_used << 1) + len_counts[table_bits + subtable_bits];
            }
            cur_table_end = subtable_start + (1U << subtable_bits);

            table[subtable_prefix] = (subtable_start << ENTRY_PAYLOAD_SHIFT) | ENTRY_EXCEPTIONAL | ENTRY_SUBTABLE | (subtable_bits << 8) | table_bits;
        }

        const UInt32 entry = makeEntry(results[*sorted_syms], len - table_bits);
        ++sorted_syms;
        const UInt32 stride = 1U << (len - table_bits);
        for (UInt32 i = subtable_start + (codeword >> table_bits); i < cur_table_end; i += stride)
            table[i] = entry;

        if (codeword == (1U << len) - 1)
            return true;

        /// Increment the bit-reversed codeword: set its highest zero bit and clear the ones above.
        const UInt32 bit = std::bit_floor(codeword ^ ((1U << len) - 1));
        codeword &= bit - 1;
        codeword |= bit;
        --count;
        while (count == 0)
        {
            ++len;
            count = len_counts[len];
        }
    }
}

/// The tables of the static codes are constants.
constexpr UInt32 STATIC_LITLEN_TABLE_BITS = 9;

struct StaticTables
{
    UInt32 litlen[1U << STATIC_LITLEN_TABLE_BITS];
    UInt32 offset[1U << Decompressor::OFFSET_TABLE_BITS];
};

constexpr StaticTables makeStaticTables()
{
    StaticTables res{};
    UInt8 lens[NUM_LITLEN_SYMS] = {};
    UInt16 sorted_syms[MAX_NUM_SYMS] = {};

    for (UInt32 sym = 0; sym < NUM_LITLEN_SYMS; ++sym)
        lens[sym] = staticLitlenCodewordLength(sym);
    UInt8 table_bits = 0;
    buildDecodeTable(res.litlen, lens, NUM_LITLEN_SYMS, decode_results.litlen, Decompressor::LITLEN_TABLE_BITS,
        MAX_LITLEN_CODEWORD_LEN, sorted_syms, &table_bits, IncompleteCode::AllowEmptyOrSingle);

    for (UInt32 sym = 0; sym < NUM_OFFSET_SYMS; ++sym)
        lens[sym] = STATIC_OFFSET_CODEWORD_LEN;
    buildDecodeTable(res.offset, lens, NUM_OFFSET_SYMS, decode_results.offset, Decompressor::OFFSET_TABLE_BITS,
        MAX_OFFSET_CODEWORD_LEN, sorted_syms, nullptr, IncompleteCode::AllowEmptyOrSingle);
    return res;
}

constinit const StaticTables static_tables = makeStaticTables();

/** Replace the entries of the main litlen table that begin with a short codeword of a literal followed by a whole
  * codeword of another literal or of a match length with entries that tell both things. The decoder then makes
  * one table lookup instead of two: for data with a skewed distribution of bytes (numbers, sparse binary data)
  * most of the literals come in pairs, and in texts a literal is often followed by a short match.
  */
void addCombinedEntries(UInt32 * table, UInt32 table_bits, const ShortCodewords & codewords)
{
    const UInt32 table_size = 1U << table_bits;
    for (UInt32 i = 0; i < codewords.count; ++i)
    {
        const ShortCodewords::Item first = codewords.items[i];
        if (!(first.entry & ENTRY_LITERAL))
            continue;

        const UInt32 literal = (first.entry >> ENTRY_PAYLOAD_SHIFT) & 0xFF;
        for (UInt32 j = 0; j < codewords.count; ++j)
        {
            const ShortCodewords::Item second = codewords.items[j];
            const UInt32 len = first.len + second.len;
            if (len > table_bits)
                break;

            UInt32 entry = 0;
            if (second.entry & ENTRY_LITERAL)
            {
                /// Two literals.
                entry = ENTRY_LITERAL | (2U << ENTRY_COUNT_SHIFT) | len
                    | (literal << ENTRY_PAYLOAD_SHIFT) | (((second.entry >> ENTRY_PAYLOAD_SHIFT) & 0xFF) << (ENTRY_PAYLOAD_SHIFT + 8));
            }
            else if (second.entry & ENTRY_EXCEPTIONAL)
            {
                /// The end of the block.
                continue;
            }
            else
            {
                /// A literal and a match length: the entry of the length with the bits of the literal added.
                entry = second.entry + first.len * 0x101 + (literal << ENTRY_PAYLOAD_SHIFT) + (1U << ENTRY_COUNT_SHIFT);
            }

            const UInt32 stride = 1U << len;
            for (UInt32 index = first.codeword | (static_cast<UInt32>(second.codeword) << first.len); index < table_size; index += stride)
                table[index] = entry;
        }
    }
}


/// The buffer of bits is 64-bit. After a refill it has from 56 to 63 bits.
constexpr UInt32 CONSUMABLE_BITS = 56;
/// A refill without branches loads a whole word, so the buffer has more bits than are counted: they can be used
/// to look up a table in advance, but not consumed.
constexpr UInt32 PRELOADABLE_BITS = 64;
constexpr UInt32 PRELOAD_SLACK = 1;

constexpr UInt32 LITLEN_TABLE_BITS = Decompressor::LITLEN_TABLE_BITS;
constexpr UInt32 OFFSET_TABLE_BITS = Decompressor::OFFSET_TABLE_BITS;

/// The largest numbers of bits of a match length (with the extra bits) and of an offset;
/// "fast" is when the codeword is in the main table.
constexpr UInt32 LENGTH_MAX_BITS = MAX_LITLEN_CODEWORD_LEN + MAX_EXTRA_LENGTH_BITS;
constexpr UInt32 OFFSET_MAX_BITS = MAX_OFFSET_CODEWORD_LEN + MAX_EXTRA_OFFSET_BITS;
constexpr UInt32 OFFSET_MAX_FAST_BITS = OFFSET_TABLE_BITS + MAX_EXTRA_OFFSET_BITS;

constexpr bool canConsume(UInt32 n) { return CONSUMABLE_BITS >= n; }
constexpr bool canConsumeAndThenPreload(UInt32 consume, UInt32 preload)
{
    return CONSUMABLE_BITS >= consume && PRELOADABLE_BITS >= consume + preload;
}

/// The fast loop decodes, per iteration, up to three entries with literals and then a match.
static_assert(canConsumeAndThenPreload(2 * LITLEN_TABLE_BITS + LENGTH_MAX_BITS, OFFSET_TABLE_BITS));
static_assert(canConsumeAndThenPreload(2 * LITLEN_TABLE_BITS + MAX_LITLEN_CODEWORD_LEN, LITLEN_TABLE_BITS));
static_assert(canConsumeAndThenPreload(3 * LITLEN_TABLE_BITS, LITLEN_TABLE_BITS));
static_assert(canConsumeAndThenPreload(OFFSET_MAX_BITS, LITLEN_TABLE_BITS));
static_assert(canConsume(LENGTH_MAX_BITS + OFFSET_MAX_BITS));

/// The fast loop runs while at least this much of the input and of the free output remain.
/// Input: an iteration consumes at most 2 * 11 + 20 + 28 bits after up to 63 bits were already loaded,
/// and a refill reads a whole word.
constexpr size_t FASTLOOP_MAX_BYTES_READ = 32;
/// Output: three entries of two literals each (the store of the last one is two bytes wide),
/// and a match that is copied in pieces of 32 bytes.
constexpr size_t FASTLOOP_MAX_BYTES_WRITTEN = 6 + 1 + MAX_MATCH_LEN + 31 + 1;

/// Building the combined entries of the litlen table costs about as much as decoding a few hundred symbols.
constexpr size_t COMBINED_ENTRIES_MIN_INPUT = 512;


#if CH_SIMD_ARM && !defined(MEMORY_SANITIZER)
#    define DEFLATE_PATTERN_COPY 1
using Vector16 = uint8x16_t;
ALWAYS_INLINE Vector16 loadVector16(const UInt8 * p) { return vld1q_u8(reinterpret_cast<const unsigned char *>(p)); }
ALWAYS_INLINE void storeVector16(UInt8 * p, Vector16 v) { vst1q_u8(reinterpret_cast<unsigned char *>(p), v); }
ALWAYS_INLINE Vector16 shuffleVector16(Vector16 v, Vector16 indices) { return vqtbl1q_u8(v, indices); }
#elif defined(__x86_64__) && defined(__SSSE3__) && !defined(MEMORY_SANITIZER)
#    define DEFLATE_PATTERN_COPY 1
using Vector16 = __m128i;
ALWAYS_INLINE Vector16 loadVector16(const UInt8 * p) { return _mm_loadu_si128(reinterpret_cast<const __m128i *>(p)); }
ALWAYS_INLINE void storeVector16(UInt8 * p, Vector16 v) { _mm_storeu_si128(reinterpret_cast<__m128i *>(p), v); }
ALWAYS_INLINE Vector16 shuffleVector16(Vector16 v, Vector16 indices) { return _mm_shuffle_epi8(v, indices); }
#else
#    define DEFLATE_PATTERN_COPY 0
#endif

#if DEFLATE_PATTERN_COPY

/// For an offset below 16: the indices to spread the last `offset` bytes over 16 bytes periodically,
/// and the largest multiple of the offset that is not greater than 16.
struct PatternTables
{
    alignas(16) UInt8 indices[16][16];
    UInt8 step[16];
};

constexpr PatternTables makePatternTables()
{
    PatternTables res{};
    for (UInt32 offset = 1; offset < 16; ++offset)
    {
        for (UInt32 i = 0; i < 16; ++i)
            res.indices[offset][i] = static_cast<UInt8>(i % offset);
        res.step[offset] = static_cast<UInt8>(16 / offset * offset);
    }
    return res;
}

constinit const PatternTables pattern_tables = makePatternTables();

#endif

/// Copy a match inside the fast loop: it may write up to 31 bytes past the end of the match.
ALWAYS_INLINE void copyMatchFast(UInt8 * dst, const UInt8 * src, const UInt8 * dst_end, size_t offset)
{
    if (offset >= 16) [[likely]]
    {
        /// Most of the matches are not longer than 32 bytes.
        memcpy(dst, src, 16);
        memcpy(dst + 16, src + 16, 16);
        if (dst_end - dst > 32) [[unlikely]]
        {
            do
            {
                dst += 32;
                src += 32;
                memcpy(dst, src, 16);
                memcpy(dst + 16, src + 16, 16);
            } while (dst_end - dst > 32);
        }
        return;
    }

#if DEFLATE_PATTERN_COPY
    /// The bytes of the match repeat with the period `offset`: prepare 16 bytes of this pattern
    /// and store them with a step that keeps the phase.
    const Vector16 pattern = shuffleVector16(loadVector16(src), loadVector16(pattern_tables.indices[offset]));
    const size_t step = pattern_tables.step[offset];
    storeVector16(dst, pattern);
    dst += step;
    while (dst < dst_end)
    {
        storeVector16(dst, pattern);
        dst += step;
    }
#else
    if (offset >= 8)
    {
        do
        {
            memcpy(dst, src, 8);
            dst += 8;
            src += 8;
        } while (dst < dst_end);
    }
    else
    {
        do
        {
            *dst = *src;
            ++dst;
            ++src;
        } while (dst < dst_end);
    }
#endif
}

}


void Decompressor::reset()
{
    saved_bitbuf = 0;
    saved_bitsleft = 0;
    pending_match_length = 0;
    pending_match_offset = 0;
    stored_remaining = 0;
    phase = Phase::BlockHeader;
    block_is_final = false;
    block_is_static = false;
    has_pending_literal = false;
    pending_literal = 0;
    litlen_table_bits = 0;
}

/** The counter of the bits in the buffer.
  *
  * On x86-64, the lower byte of a register is a register by itself, so the cheapest way to subtract the lower byte
  * of an entry is to subtract the whole entry and to use only the lower byte of the counter: the garbage in its upper
  * bits does not matter. On the other architectures (AArch64 can subtract a byte of a register in one instruction),
  * the counter is kept exact, which makes the comparisons and the refill shorter.
  */
#if defined(__x86_64__)
#    define BITS_LEFT() static_cast<UInt8>(bitsleft)
#    define CONSUME_BITS(entry) \
        do \
        { \
            bitbuf >>= static_cast<UInt8>(entry); \
            bitsleft -= static_cast<UInt32>(entry); \
        } while (false)
#    define ADVANCE_AFTER_REFILL() \
        do \
        { \
            in_next += sizeof(UInt64) - 1; \
            in_next -= (bitsleft >> 3) & 7; \
        } while (false)
#else
#    define BITS_LEFT() bitsleft
#    define CONSUME_BITS(entry) \
        do \
        { \
            bitbuf >>= (entry) & 63; \
            bitsleft -= static_cast<UInt32>((entry) & 0xFF); \
        } while (false)
#    define ADVANCE_AFTER_REFILL() \
        do \
        { \
            in_next += (bitsleft ^ 63) >> 3; \
        } while (false)
#endif

/// Load a whole word of the input into the buffer of bits. At least 8 bytes of the input must be readable.
/// Afterwards the buffer has from 56 to 63 bits.
#define REFILL_BITS_FAST() \
    do \
    { \
        bitbuf |= loadLE64(in_next) << BITS_LEFT(); \
        ADVANCE_AFTER_REFILL(); \
        bitsleft |= CONSUMABLE_BITS; \
    } while (false)

/// The same for any amount of the remaining input: the missing bytes are taken as zeros and counted.
#define REFILL_BITS() \
    do \
    { \
        if (in_end - in_next >= static_cast<ptrdiff_t>(sizeof(UInt64))) [[likely]] \
        { \
            REFILL_BITS_FAST(); \
        } \
        else \
        { \
            while (BITS_LEFT() < CONSUMABLE_BITS) \
            { \
                if (in_next != in_end) [[likely]] \
                { \
                    bitbuf |= static_cast<UInt64>(*in_next) << BITS_LEFT(); \
                    ++in_next; \
                } \
                else \
                    ++overread_count; \
                bitsleft += 8; \
            } \
        } \
    } while (false)

/// True if bits that are not in the input (the zeros that were appended to it) were consumed.
#define FAKE_BITS_CONSUMED() (overread_count > (BITS_LEFT() >> 3))

/// With BMI2, it is compiled to a single instruction.
ALWAYS_INLINE inline UInt64 lowBits(UInt64 word, UInt64 count)
{
    return word & ((UInt64(1) << count) - 1);
}

/// The lower bits of a word, as many as the lower byte of an entry says: it is always less than 64.
/// BZHI takes the count from the lower byte of its operand, so the entry does not have to be masked.
#if defined(__x86_64__) && defined(__BMI2__)
ALWAYS_INLINE inline UInt64 lowBitsByEntry(UInt64 word, UInt64 entry)
{
    return _bzhi_u64(word, static_cast<UInt32>(entry));
}
#else
ALWAYS_INLINE inline UInt64 lowBitsByEntry(UInt64 word, UInt64 entry)
{
    return lowBits(word, entry & 63);
}
#endif


ALWAYS_INLINE inline DecompressStatus Decompressor::decompressImpl(
    const UInt8 * const in, const size_t in_size, const bool end_of_input,
    UInt8 * const out, const size_t out_capacity, const size_t history_size,
    size_t & in_used, size_t & out_used)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in + in_size;
    const UInt8 * const in_fastloop_end = in_end - std::min(in_size, FASTLOOP_MAX_BYTES_READ);
    UInt8 * out_next = out;
    UInt8 * const out_end = out + out_capacity;
    UInt8 * const out_fastloop_end = out_end - std::min(out_capacity, FASTLOOP_MAX_BYTES_WRITTEN);
    const UInt8 * const history_begin = out - history_size;

    UInt64 bitbuf = saved_bitbuf;
    UInt32 bitsleft = saved_bitsleft;
    /// The number of the zero bytes that were appended to the input to fill the buffer of bits.
    size_t overread_count = 0;

    bool is_final_block = block_is_final;
    const UInt32 * litlen_table = nullptr;
    const UInt32 * offset_table = nullptr;
    UInt64 litlen_table_mask = 0;

    /// The last position where decoding can be resumed: decoding returns to it if the input ends in the middle
    /// of a symbol or of a block header.
    const UInt8 * checkpoint_in_next = in_next; /// NOLINT(clang-analyzer-deadcode.DeadStores)
    UInt8 * checkpoint_out_next = out_next; /// NOLINT(clang-analyzer-deadcode.DeadStores)
    UInt64 checkpoint_bitbuf = bitbuf; /// NOLINT(clang-analyzer-deadcode.DeadStores)
    UInt32 checkpoint_bitsleft = bitsleft; /// NOLINT(clang-analyzer-deadcode.DeadStores)
    size_t checkpoint_overread_count = 0;
    Phase checkpoint_phase = phase; /// NOLINT(clang-analyzer-deadcode.DeadStores)

    Phase suspend_phase = phase; /// NOLINT(clang-analyzer-deadcode.DeadStores)
    DecompressStatus suspend_status = DecompressStatus::Success;

    UInt64 entry = 0;
    UInt64 prev_bitbuf = 0;
    UInt32 block_type = 0;
    UInt32 num_litlen_syms = 0;
    UInt32 num_offset_syms = 0;
    UInt32 num_explicit_precode_lens = 0;
    UInt32 num_lens = 0;

    switch (phase)
    {
        case Phase::Finished:
            in_used = 0;
            out_used = 0;
            return DecompressStatus::Success;

        case Phase::BlockHeader:
            goto next_block;

        case Phase::StoredBlock:
            goto copy_stored_block;

        case Phase::HuffmanBlock:
            break;
    }

    /// Resume inside a block with Huffman codes: first finish what did not fit into the output the last time.
    if (has_pending_literal)
    {
        if (out_next == out_end)
        {
            in_used = 0;
            out_used = 0;
            return DecompressStatus::NeedOutput;
        }
        *out_next = pending_literal;
        ++out_next;
        has_pending_literal = false;
    }

    if (pending_match_length)
    {
        if (out_next == out_end)
        {
            in_used = 0;
            out_used = out_next - out;
            return DecompressStatus::NeedOutput;
        }

        if (pending_match_offset > static_cast<size_t>(out_next - history_begin))
            goto bad_data;

        const size_t n = std::min<size_t>(pending_match_length, out_end - out_next);
        const UInt8 * src = out_next - pending_match_offset;
        for (size_t i = 0; i < n; ++i)
            out_next[i] = src[i];
        out_next += n;
        pending_match_length -= static_cast<UInt32>(n);
        if (pending_match_length)
        {
            in_used = 0;
            out_used = out_next - out;
            return DecompressStatus::NeedOutput;
        }
    }

    if (block_is_static)
    {
        litlen_table = static_tables.litlen;
        offset_table = static_tables.offset;
    }
    else
    {
        litlen_table = litlen_decode_table;
        offset_table = offset_decode_table;
    }
    goto have_decode_tables;

next_block:
    checkpoint_in_next = in_next;
    checkpoint_out_next = out_next;
    checkpoint_bitbuf = bitbuf;
    checkpoint_bitsleft = bitsleft;
    checkpoint_overread_count = overread_count;
    checkpoint_phase = Phase::BlockHeader;

    static_assert(canConsume(1 + 2 + 5 + 5 + 4 + 3));
    REFILL_BITS();

    is_final_block = bitbuf & 1;
    block_type = (bitbuf >> 1) & 3;

    if (block_type == BLOCKTYPE_DYNAMIC_HUFFMAN)
    {
        num_litlen_syms = 257 + ((bitbuf >> 3) & 31);
        num_offset_syms = 1 + ((bitbuf >> 8) & 31);
        num_explicit_precode_lens = 4 + ((bitbuf >> 13) & 15);

        /// The same restriction as in zlib: no reserved symbols. It is checked as early as zlib does it.
        if (num_litlen_syms > NUM_VALID_LITLEN_SYMS || num_offset_syms > NUM_VALID_OFFSET_SYMS) [[unlikely]]
        {
            bitsleft -= 17;
            goto bad_block_header;
        }

        /// The code lengths of the precode, 3 bits each. The first one is taken together with the fields above,
        /// so that the rest (at most 18 * 3 bits) fits into the buffer of bits after one more refill.
        static_assert(canConsume(3 * (NUM_PRECODE_SYMS - 1)));
        precode_lens[PRECODE_LENS_PERMUTATION[0]] = (bitbuf >> 17) & 7;
        bitbuf >>= 20;
        bitsleft -= 20;
        REFILL_BITS();
        UInt32 i = 1;
        do
        {
            precode_lens[PRECODE_LENS_PERMUTATION[i]] = bitbuf & 7;
            bitbuf >>= 3;
            bitsleft -= 3;
            ++i;
        } while (i < num_explicit_precode_lens);
        for (; i < NUM_PRECODE_SYMS; ++i)
            precode_lens[PRECODE_LENS_PERMUTATION[i]] = 0;

        if (!buildDecodeTable(precode_decode_table, precode_lens, NUM_PRECODE_SYMS, decode_results.precode, PRECODE_TABLE_BITS,
                MAX_PRE_CODEWORD_LEN, sorted_syms, nullptr, IncompleteCode::Forbidden))
            goto bad_block_header;

        /// The code lengths of the litlen and offset codes, encoded with the precode and with run-length codes.
        num_lens = num_litlen_syms + num_offset_syms;
        i = 0;
        do
        {
            if (BITS_LEFT() < MAX_PRE_CODEWORD_LEN + 7)
                REFILL_BITS();

            static_assert(PRECODE_TABLE_BITS == MAX_PRE_CODEWORD_LEN);
            entry = precode_decode_table[bitbuf & ((1U << MAX_PRE_CODEWORD_LEN) - 1)];
            CONSUME_BITS(entry);
            const UInt32 presym = static_cast<UInt32>(entry >> ENTRY_PAYLOAD_SHIFT);

            if (presym < 16)
            {
                lens[i] = static_cast<UInt8>(presym);
                ++i;
                continue;
            }

            /// The runs are written with the maximum size: the array has room for the overrun,
            /// and whether the total count is right is checked after the loop.
            if (presym == 16)
            {
                /// Repeat the previous length 3 to 6 times.
                if (i == 0)
                    goto bad_block_header;
                const UInt8 rep_val = lens[i - 1];
                const UInt32 rep_count = 3 + (bitbuf & 3);
                bitbuf >>= 2;
                bitsleft -= 2;
                memset(&lens[i], rep_val, 6);
                i += rep_count;
            }
            else if (presym == 17)
            {
                /// Repeat zero 3 to 10 times.
                const UInt32 rep_count = 3 + (bitbuf & 7);
                bitbuf >>= 3;
                bitsleft -= 3;
                memset(&lens[i], 0, 10);
                i += rep_count;
            }
            else
            {
                /// Repeat zero 11 to 138 times.
                const UInt32 rep_count = 11 + (bitbuf & 127);
                bitbuf >>= 7;
                bitsleft -= 7;
                memset(&lens[i], 0, rep_count);
                i += rep_count;
            }
        } while (i < num_lens);

        if (i != num_lens)
            goto bad_block_header;

        /// The header may have been read past the end of the input.
        if (FAKE_BITS_CONSUMED())
            goto truncated;

        /// The same restriction as in zlib: the end of the block must have a codeword.
        if (lens[END_OF_BLOCK] == 0)
            goto bad_data;

        if (!buildDecodeTable(offset_decode_table, lens + num_litlen_syms, num_offset_syms, decode_results.offset, OFFSET_TABLE_BITS,
                MAX_OFFSET_CODEWORD_LEN, sorted_syms, nullptr, IncompleteCode::AllowEmptyOrSingle))
            goto bad_data;

        /// The combined entries pay off if the block is not tiny.
        if (static_cast<size_t>(in_end - in_next) >= COMBINED_ENTRIES_MIN_INPUT)
        {
            ShortCodewords short_codewords;
            if (!buildDecodeTable(litlen_decode_table, lens, num_litlen_syms, decode_results.litlen, LITLEN_TABLE_BITS,
                    MAX_LITLEN_CODEWORD_LEN, sorted_syms, &litlen_table_bits, IncompleteCode::AllowEmptyOrSingle, &short_codewords))
                goto bad_data;
            addCombinedEntries(litlen_decode_table, litlen_table_bits, short_codewords);
        }
        else
        {
            if (!buildDecodeTable(litlen_decode_table, lens, num_litlen_syms, decode_results.litlen, LITLEN_TABLE_BITS,
                    MAX_LITLEN_CODEWORD_LEN, sorted_syms, &litlen_table_bits, IncompleteCode::AllowEmptyOrSingle))
                goto bad_data;
        }

        block_is_static = false;
        litlen_table = litlen_decode_table;
        offset_table = offset_decode_table;
    }
    else if (block_type == BLOCKTYPE_UNCOMPRESSED)
    {
        /// The rest of the current byte is skipped, and the whole bytes that were loaded are returned to the input.
        bitsleft -= 3;
        if (FAKE_BITS_CONSUMED())
            goto truncated;
        in_next -= (BITS_LEFT() >> 3) - overread_count;
        overread_count = 0;
        bitbuf = 0;
        bitsleft = 0;

        if (in_end - in_next < 4)
            goto truncated;

        const UInt16 len = loadLE16(in_next);
        const UInt16 nlen = loadLE16(in_next + 2);
        if (len != static_cast<UInt16>(~nlen))
            goto bad_data;
        in_next += 4;
        stored_remaining = len;
        goto copy_stored_block;
    }
    else if (block_type == BLOCKTYPE_STATIC_HUFFMAN)
    {
        bitbuf >>= 3;
        bitsleft -= 3;
        if (FAKE_BITS_CONSUMED())
            goto truncated;

        block_is_static = true;
        litlen_table_bits = STATIC_LITLEN_TABLE_BITS;
        litlen_table = static_tables.litlen;
        offset_table = static_tables.offset;
    }
    else
    {
        bitsleft -= 3;
        goto bad_block_header;
    }

have_decode_tables:
    litlen_table_mask = (UInt64(1) << litlen_table_bits) - 1;

    /** The fast loop: it has no checks of the bounds of the input and of the output inside.
      * To shorten the chain of dependencies, the buffer of bits is refilled and the entry
      * for the next symbol is loaded before the current symbol is processed.
      */
    if (in_next >= in_fastloop_end || out_next >= out_fastloop_end)
        goto generic_loop;

    REFILL_BITS_FAST();
    entry = litlen_table[bitbuf & litlen_table_mask];
    do
    {
        prev_bitbuf = bitbuf;
        CONSUME_BITS(entry);

        if (entry & ENTRY_LITERAL)
        {
            /// Up to three entries with literals in a row are processed without a refill: 33 bits at most.
            UInt64 literals = entry;
            entry = litlen_table[bitbuf & litlen_table_mask];
            prev_bitbuf = bitbuf;
            CONSUME_BITS(entry);
            storeLE16(out_next, static_cast<UInt16>(literals >> ENTRY_PAYLOAD_SHIFT));
            out_next += literals >> ENTRY_COUNT_SHIFT;

            if (entry & ENTRY_LITERAL)
            {
                literals = entry;
                entry = litlen_table[bitbuf & litlen_table_mask];
                prev_bitbuf = bitbuf;
                CONSUME_BITS(entry);
                storeLE16(out_next, static_cast<UInt16>(literals >> ENTRY_PAYLOAD_SHIFT));
                out_next += literals >> ENTRY_COUNT_SHIFT;

                if (entry & ENTRY_LITERAL)
                {
                    literals = entry;
                    entry = litlen_table[bitbuf & litlen_table_mask];
                    REFILL_BITS_FAST();
                    storeLE16(out_next, static_cast<UInt16>(literals >> ENTRY_PAYLOAD_SHIFT));
                    out_next += literals >> ENTRY_COUNT_SHIFT;
                    continue;
                }
            }
        }

        if (entry & ENTRY_EXCEPTIONAL) [[unlikely]]
        {
            if (!(entry & ENTRY_SUBTABLE)) [[unlikely]]
                goto block_done_or_invalid;

            /// The codeword is longer than the bits of the main table.
            entry = litlen_table[(entry >> ENTRY_PAYLOAD_SHIFT) + lowBits(bitbuf, (entry >> 8) & 0x7)];
            prev_bitbuf = bitbuf;
            CONSUME_BITS(entry);

            if (entry & ENTRY_LITERAL)
            {
                const UInt64 literals = entry;
                entry = litlen_table[bitbuf & litlen_table_mask];
                REFILL_BITS_FAST();
                *out_next = static_cast<UInt8>(literals >> ENTRY_PAYLOAD_SHIFT);
                ++out_next;
                continue;
            }
            if (entry & ENTRY_EXCEPTIONAL) [[unlikely]]
                goto block_done_or_invalid;
        }

        {
            /// A match, maybe with a literal before it. The byte is stored in any case: if there is no literal,
            /// the match overwrites it. The extra bits of the length were consumed along with the codeword.
            *out_next = static_cast<UInt8>(entry >> ENTRY_PAYLOAD_SHIFT);
            out_next += entry >> ENTRY_COUNT_SHIFT;
            const size_t length = ((entry >> ENTRY_LENGTH_SHIFT) & 0xFF) + MIN_MATCH_LEN
                + (lowBitsByEntry(prev_bitbuf, entry) >> ((entry >> 8) & 63));

            entry = offset_table[bitbuf & ((1U << OFFSET_TABLE_BITS) - 1)];
            if (entry & ENTRY_EXCEPTIONAL) [[unlikely]]
            {
                if (!(entry & ENTRY_SUBTABLE)) [[unlikely]]
                    goto bad_data;

                if (BITS_LEFT() < OFFSET_MAX_BITS + LITLEN_TABLE_BITS - PRELOAD_SLACK) [[unlikely]]
                    REFILL_BITS_FAST();
                bitbuf >>= OFFSET_TABLE_BITS;
                bitsleft -= OFFSET_TABLE_BITS;
                entry = offset_table[(entry >> ENTRY_PAYLOAD_SHIFT) + lowBits(bitbuf, (entry >> 8) & 0x7)];
                if (entry & ENTRY_EXCEPTIONAL) [[unlikely]]
                    goto bad_data;
            }
            else if (BITS_LEFT() < OFFSET_MAX_FAST_BITS + LITLEN_TABLE_BITS - PRELOAD_SLACK) [[unlikely]]
            {
                REFILL_BITS_FAST();
            }

            prev_bitbuf = bitbuf;
            CONSUME_BITS(entry);
            const size_t offset = (entry >> ENTRY_PAYLOAD_SHIFT)
                + (lowBitsByEntry(prev_bitbuf, entry) >> ((entry >> 8) & 63));

            if (offset > static_cast<size_t>(out_next - history_begin)) [[unlikely]]
                goto bad_data;

            const UInt8 * const src = out_next - offset;
            UInt8 * const dst = out_next;
            out_next += length;

            /// Load the next entry and refill before copying, so that the copy overlaps with them.
            entry = litlen_table[bitbuf & litlen_table_mask];
            REFILL_BITS_FAST();

            copyMatchFast(dst, src, out_next, offset);
        }
    } while ((in_next < in_fastloop_end) & (out_next < out_fastloop_end));

    /** The generic loop: for the tails of the input and of the output. It checks everything, and it can stop
      * before any symbol. The input is read as if it was followed by zeros; whether a symbol was really
      * decoded from the input is checked after the symbol is decoded.
      */
generic_loop:
    while (true)
    {
        checkpoint_in_next = in_next;
        checkpoint_out_next = out_next;
        checkpoint_bitbuf = bitbuf;
        checkpoint_bitsleft = bitsleft;
        checkpoint_overread_count = overread_count;
        checkpoint_phase = Phase::HuffmanBlock;

        REFILL_BITS();
        entry = litlen_table[bitbuf & litlen_table_mask];
        prev_bitbuf = bitbuf;
        CONSUME_BITS(entry);
        if ((entry & (ENTRY_EXCEPTIONAL | ENTRY_SUBTABLE)) == (ENTRY_EXCEPTIONAL | ENTRY_SUBTABLE)) [[unlikely]]
        {
            entry = litlen_table[(entry >> ENTRY_PAYLOAD_SHIFT) + lowBits(bitbuf, (entry >> 8) & 0x7)];
            prev_bitbuf = bitbuf;
            CONSUME_BITS(entry);
        }

        if (entry & ENTRY_LITERAL)
        {
            if (FAKE_BITS_CONSUMED())
                goto truncated;

            const size_t count = entry >> ENTRY_COUNT_SHIFT;
            const size_t available = out_end - out_next;
            if (available < count) [[unlikely]]
            {
                if (available == 0)
                {
                    suspend_status = DecompressStatus::NeedOutput;
                    goto rollback;
                }

                /// Two literals, and there is room for one.
                *out_next = static_cast<UInt8>(entry >> ENTRY_PAYLOAD_SHIFT);
                ++out_next;
                pending_literal = static_cast<UInt8>(entry >> (ENTRY_PAYLOAD_SHIFT + 8));
                has_pending_literal = true;
                suspend_phase = Phase::HuffmanBlock;
                suspend_status = DecompressStatus::NeedOutput;
                goto suspend;
            }

            out_next[0] = static_cast<UInt8>(entry >> ENTRY_PAYLOAD_SHIFT);
            if (count == 2)
                out_next[1] = static_cast<UInt8>(entry >> (ENTRY_PAYLOAD_SHIFT + 8));
            out_next += count;
            continue;
        }

        if (entry & ENTRY_EXCEPTIONAL) [[unlikely]]
        {
            if (FAKE_BITS_CONSUMED())
                goto truncated;
            goto block_done_or_invalid;
        }

        {
            /// A match, maybe with a literal before it. The literal is output first, as in the fast loop:
            /// if the offset turns out to be invalid, the literal is still a part of the valid output.
            if (entry >> ENTRY_COUNT_SHIFT)
            {
                if (FAKE_BITS_CONSUMED())
                    goto truncated;
                if (out_next == out_end) [[unlikely]]
                {
                    suspend_status = DecompressStatus::NeedOutput;
                    goto rollback;
                }
                *out_next = static_cast<UInt8>(entry >> ENTRY_PAYLOAD_SHIFT);
                ++out_next;
            }

            const size_t length = ((entry >> ENTRY_LENGTH_SHIFT) & 0xFF) + MIN_MATCH_LEN
                + (lowBitsByEntry(prev_bitbuf, entry) >> ((entry >> 8) & 63));

            entry = offset_table[bitbuf & ((1U << OFFSET_TABLE_BITS) - 1)];
            if (entry & ENTRY_EXCEPTIONAL) [[unlikely]]
            {
                if (!(entry & ENTRY_SUBTABLE))
                    goto bad_symbol;
                bitbuf >>= OFFSET_TABLE_BITS;
                bitsleft -= OFFSET_TABLE_BITS;
                entry = offset_table[(entry >> ENTRY_PAYLOAD_SHIFT) + lowBits(bitbuf, (entry >> 8) & 0x7)];
                if (entry & ENTRY_EXCEPTIONAL)
                    goto bad_symbol;
            }
            const size_t offset = (entry >> ENTRY_PAYLOAD_SHIFT)
                + (lowBitsByEntry(bitbuf, entry) >> ((entry >> 8) & 63));
            CONSUME_BITS(entry);

            if (FAKE_BITS_CONSUMED())
                goto truncated;

            if (out_next == out_end) [[unlikely]]
            {
                /// No room at all. As in zlib, whether the offset is valid is checked when the match is copied.
                pending_match_length = static_cast<UInt32>(length);
                pending_match_offset = static_cast<UInt32>(offset);
                suspend_phase = Phase::HuffmanBlock;
                suspend_status = DecompressStatus::NeedOutput;
                goto suspend;
            }

            if (offset > static_cast<size_t>(out_next - history_begin))
                goto bad_data;

            const size_t n = std::min<size_t>(length, out_end - out_next);
            const UInt8 * src = out_next - offset;
            for (size_t i = 0; i < n; ++i)
                out_next[i] = src[i];
            out_next += n;

            if (n < length) [[unlikely]]
            {
                pending_match_length = static_cast<UInt32>(length - n);
                pending_match_offset = static_cast<UInt32>(offset);
                suspend_phase = Phase::HuffmanBlock;
                suspend_status = DecompressStatus::NeedOutput;
                goto suspend;
            }
        }
    }

block_done_or_invalid:
    /// The entry is either the end of the block or an invalid symbol.
    if (entry >> ENTRY_PAYLOAD_SHIFT)
        goto bad_data;
    goto block_done;

copy_stored_block:
    {
        const size_t n = std::min({static_cast<size_t>(stored_remaining), static_cast<size_t>(in_end - in_next), static_cast<size_t>(out_end - out_next)});
        memcpy(out_next, in_next, n);
        in_next += n;
        out_next += n;
        stored_remaining -= static_cast<UInt32>(n);
        if (stored_remaining)
        {
            if (out_next != out_end && end_of_input)
                goto bad_data;
            suspend_phase = Phase::StoredBlock;
            suspend_status = out_next == out_end ? DecompressStatus::NeedOutput : DecompressStatus::NeedInput;
            goto suspend;
        }
    }

block_done:
    if (!is_final_block)
        goto next_block;

    suspend_phase = Phase::Finished;
    suspend_status = DecompressStatus::Success;
    goto suspend;

bad_symbol:
    /// An invalid symbol is an error only if its whole codeword was really in the input.
    CONSUME_BITS(entry);
    if (!FAKE_BITS_CONSUMED())
        goto bad_data;
    goto truncated;

bad_block_header:
    if (!FAKE_BITS_CONSUMED())
        goto bad_data;

truncated:
    /// The input ended in the middle of something.
    if (end_of_input)
        goto bad_data;
    suspend_status = DecompressStatus::NeedInput;

rollback:
    in_next = checkpoint_in_next;
    out_next = checkpoint_out_next;
    bitbuf = checkpoint_bitbuf;
    bitsleft = checkpoint_bitsleft;
    overread_count = checkpoint_overread_count;
    suspend_phase = checkpoint_phase;

    goto suspend;

bad_data:
    /// The output up to this point is valid.
    in_used = std::min<size_t>(in_next - in, in_size);
    out_used = out_next - out;
    return DecompressStatus::BadData;

suspend:
    {
        /// Keep only the bits of the last byte; the whole bytes go back to the input.
        const UInt32 bits = BITS_LEFT();
        in_next -= (bits >> 3) - overread_count;
        saved_bitsleft = bits & 7;
        saved_bitbuf = bitbuf & ((UInt64(1) << saved_bitsleft) - 1);
        phase = suspend_phase;
        block_is_final = is_final_block;
        in_used = in_next - in;
        out_used = out_next - out;
        return suspend_status;
    }
}

#undef REFILL_BITS_FAST
#undef REFILL_BITS
#undef FAKE_BITS_CONSUMED
#undef BITS_LEFT
#undef CONSUME_BITS
#undef ADVANCE_AFTER_REFILL


DecompressStatus Decompressor::decompressDefault(
    const UInt8 * in, size_t in_size, bool end_of_input,
    UInt8 * out, size_t out_capacity, size_t history_size,
    size_t & in_used, size_t & out_used)
{
    return decompressImpl(in, in_size, end_of_input, out, out_capacity, history_size, in_used, out_used);
}

#if defined(__x86_64__) && !defined(__BMI2__)
__attribute__((target("bmi2")))
DecompressStatus Decompressor::decompressBMI2(
    const UInt8 * in, size_t in_size, bool end_of_input,
    UInt8 * out, size_t out_capacity, size_t history_size,
    size_t & in_used, size_t & out_used)
{
    return decompressImpl(in, in_size, end_of_input, out, out_capacity, history_size, in_used, out_used);
}
#endif

DecompressStatus Decompressor::decompress(
    const UInt8 * in, size_t in_size, bool end_of_input,
    UInt8 * out, size_t out_capacity, size_t history_size,
    size_t & in_used, size_t & out_used)
{
#if defined(__x86_64__) && !defined(__BMI2__)
    if (CPUFeatures::instance().bmi2)
        return decompressBMI2(in, in_size, end_of_input, out, out_capacity, history_size, in_used, out_used);
#endif
    return decompressDefault(in, in_size, end_of_input, out, out_capacity, history_size, in_used, out_used);
}

}
