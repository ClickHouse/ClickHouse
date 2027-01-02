#include <IO/Deflate/Compressor.h>

#include <IO/Deflate/CPUFeatures.h>
#include <IO/Deflate/MatchFinders.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <utility>

#include <base/simd.h>

#if CH_SIMD_ARM
#    include <arm_neon.h>
#elif defined(__x86_64__)
#    include <immintrin.h>
#endif


namespace DB::Deflate
{

/** On x86-64 the tables of the match finders are filled and rebased with 128-bit vectors, also if the build or
  * the CPU has AVX2 (the loops are written with intrinsics so that the compiler does not widen them), with one
  * exception: the rebase of the small table of the level 1.
  *
  * The loops run once per 32 KiB of the input, between long stretches of scalar code. With 256-bit vectors
  * Sapphire Rapids ran at a lower effective clock frequency: the compressor took the same or a smaller number
  * of cycles, but more time (1% for the 256 KiB of the tables of the hash chains with rows of one link,
  * 5% for the 450 KiB with rows of four links), which is more than the wider loop saves. So measure the time,
  * not the cycles, before changing it.
  *
  * The 128 KiB of the table of the level 1 are the exception: with them the frequency did not change, and the wider
  * loop is 0.5 - 1.5% faster on large inputs, where this level has no margin over `libdeflate`. The price is that
  * streams of 64 KiB at this level are compressed 6% slower than with the narrow loop.
  *
  * The numbers of entries of all the tables are multiples of 32, and the tables are aligned.
  */

#if defined(__x86_64__)
/// The largest table that is rebased with 256-bit vectors: the hash table of the level 1.
constexpr size_t MAX_ENTRIES_FOR_WIDE_REBASE = 1U << 16;

__attribute__((target("avx2"))) static void rebaseMatchFinderTablesAVX2(MatchPos * data, size_t count)
{
    const __m256i delta = _mm256_set1_epi16(MATCHFINDER_INITVAL);
    for (size_t i = 0; i < count; i += 32)
    {
        __m256i * p = reinterpret_cast<__m256i *>(data + i);
        _mm256_store_si256(p, _mm256_adds_epi16(_mm256_load_si256(p), delta));
        _mm256_store_si256(p + 1, _mm256_adds_epi16(_mm256_load_si256(p + 1), delta));
    }
}
#endif

/// Fill with the value that means "no position".
void initMatchFinderTables(MatchPos * data, size_t count)
{
#if defined(__x86_64__)
    const __m128i value = _mm_set1_epi16(MATCHFINDER_INITVAL);
    for (size_t i = 0; i < count; i += 32)
    {
        __m128i * p = reinterpret_cast<__m128i *>(data + i);
        _mm_store_si128(p, value);
        _mm_store_si128(p + 1, value);
        _mm_store_si128(p + 2, value);
        _mm_store_si128(p + 3, value);
    }
#else
    for (size_t i = 0; i < count; ++i)
        data[i] = MATCHFINDER_INITVAL;
#endif
}

/// Subtract the size of the window from all the positions, with saturation.
void rebaseMatchFinderTables(MatchPos * data, size_t count)
{
#if CH_SIMD_ARM
    const int16x8_t delta = vdupq_n_s16(MATCHFINDER_INITVAL);
    for (size_t i = 0; i < count; i += 32)
    {
        vst1q_s16(data + i, vqaddq_s16(vld1q_s16(data + i), delta));
        vst1q_s16(data + i + 8, vqaddq_s16(vld1q_s16(data + i + 8), delta));
        vst1q_s16(data + i + 16, vqaddq_s16(vld1q_s16(data + i + 16), delta));
        vst1q_s16(data + i + 24, vqaddq_s16(vld1q_s16(data + i + 24), delta));
    }
#elif defined(__x86_64__)
#    if defined(__AVX2__)
    const bool has_avx2 = true;
#    else
    const bool has_avx2 = CPUFeatures::instance().avx2;
#    endif
    if (count <= MAX_ENTRIES_FOR_WIDE_REBASE && has_avx2)
    {
        rebaseMatchFinderTablesAVX2(data, count);
        return;
    }

    const __m128i delta = _mm_set1_epi16(MATCHFINDER_INITVAL);
    for (size_t i = 0; i < count; i += 32)
    {
        __m128i * p = reinterpret_cast<__m128i *>(data + i);
        _mm_store_si128(p, _mm_adds_epi16(_mm_load_si128(p), delta));
        _mm_store_si128(p + 1, _mm_adds_epi16(_mm_load_si128(p + 1), delta));
        _mm_store_si128(p + 2, _mm_adds_epi16(_mm_load_si128(p + 2), delta));
        _mm_store_si128(p + 3, _mm_adds_epi16(_mm_load_si128(p + 3), delta));
    }
#else
    /// Clear the value if it is negative, then set the sign bit.
    for (size_t i = 0; i < count; ++i)
        data[i] = static_cast<MatchPos>(0x8000 | (data[i] & ~(data[i] >> 15)));
#endif
}


namespace
{

/** The parameters of the algorithms. They are the same as in libdeflate, and they must not be changed,
  * unless the output is allowed to differ from the output of libdeflate.
  */

/// The compressor does not make blocks shorter than this, except for the last one.
constexpr UInt32 MIN_BLOCK_LENGTH = 5000;

/// The compressor tries to end a block when it reaches this length. For the levels from 2.
constexpr UInt32 SOFT_MAX_BLOCK_LENGTH = 300000;

/// The largest number of matches in a block. For the levels from 2 to 9.
constexpr UInt32 SEQ_STORE_LENGTH = 50000;

/// The same two numbers for the level 1.
constexpr UInt32 FAST_SOFT_MAX_BLOCK_LENGTH = 65535;
constexpr UInt32 FAST_SEQ_STORE_LENGTH = 8192;

/// The codewords of literals and lengths are limited to 14 bits instead of 15, so that four of them fit into
/// the buffer of bits at once. It does not make the compression noticeably worse.
constexpr UInt32 COMPRESSOR_MAX_LITLEN_CODEWORD_LEN = 14;
constexpr UInt32 COMPRESSOR_MAX_OFFSET_CODEWORD_LEN = MAX_OFFSET_CODEWORD_LEN;
constexpr UInt32 COMPRESSOR_MAX_PRE_CODEWORD_LEN = MAX_PRE_CODEWORD_LEN;

/// The costs of symbols in the optimal parser are in 1/16 of a bit.
constexpr UInt32 BIT_COST = 16;

/// The cost, in bits, that the optimal parser assumes for a symbol that was not used in the previous pass.
constexpr UInt32 LITERAL_NOSTAT_BITS = 13;
constexpr UInt32 LENGTH_NOSTAT_BITS = 13;
constexpr UInt32 OFFSET_NOSTAT_BITS = 10;

/// The optimal parser ends a block when it has remembered this many matches.
constexpr UInt32 MATCH_CACHE_LENGTH = SOFT_MAX_BLOCK_LENGTH * 5;

/// The binary trees find at most one match of every length.
constexpr UInt32 MAX_MATCHES_PER_POS = MAX_MATCH_LEN - MIN_MATCH_LEN + 1;

/// The last block may be longer than the soft maximum by less than the minimum block length;
/// another block, by two literals and a match (when looking two positions ahead).
constexpr UInt32 MAX_BLOCK_LENGTH = std::max(SOFT_MAX_BLOCK_LENGTH + MIN_BLOCK_LENGTH - 1, SOFT_MAX_BLOCK_LENGTH + 1 + MAX_MATCH_LEN);

static_assert(2 * MIN_BLOCK_LENGTH <= MAX_STORED_BLOCK_SIZE);


/// The number of the length symbol for every match length, and of the offset symbol for the offsets up to 256
/// (the larger ones are found by shifting, see `getOffsetSlot`).
struct SlotTables
{
    UInt8 length_slot[MAX_MATCH_LEN + 1];
    UInt8 offset_slot[256];
    UInt8 offset_slot_full[MAX_MATCH_OFFSET + 1];
};

constexpr SlotTables makeSlotTables()
{
    SlotTables res{};
    for (UInt32 slot = 0; slot < NUM_LEN_SYMS; ++slot)
    {
        const UInt32 end = slot + 1 < NUM_LEN_SYMS ? LENGTH_BASE[slot + 1] : MAX_MATCH_LEN + 1;
        for (UInt32 len = LENGTH_BASE[slot]; len < end; ++len)
            res.length_slot[len] = static_cast<UInt8>(slot);
    }
    /// The last length has a symbol of its own.
    res.length_slot[MAX_MATCH_LEN] = NUM_LEN_SYMS - 1;

    for (UInt32 slot = 0; slot < NUM_VALID_OFFSET_SYMS; ++slot)
    {
        const UInt32 end = OFFSET_BASE[slot] + (1U << OFFSET_EXTRA_BITS[slot]);
        for (UInt32 offset = OFFSET_BASE[slot]; offset < end; ++offset)
        {
            res.offset_slot_full[offset] = static_cast<UInt8>(slot);
            if (offset <= 256)
                res.offset_slot[offset - 1] = static_cast<UInt8>(slot);
        }
    }
    return res;
}

constinit const SlotTables slot_tables = makeSlotTables();

ALWAYS_INLINE UInt32 getOffsetSlot(UInt32 offset)
{
    /// The symbols from 16 cover ranges of offsets that are 128 times larger than the ranges of the symbols from 2,
    /// so for an offset above 256 the symbol is found from the offset shifted by 7 bits.
    const UInt32 n = (256 - offset) >> 29;
    return slot_tables.offset_slot[(offset - 1) >> n] + (n << 1);
}

constexpr UInt8 EXTRA_PRECODE_BITS[NUM_PRECODE_SYMS] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 3, 7};

struct Freqs
{
    UInt32 litlen[NUM_LITLEN_SYMS];
    UInt32 offset[NUM_OFFSET_SYMS];
};

/// The lengths of the codewords. The lengths of the offset code go right after the ones of the litlen code.
struct Lens
{
    UInt8 litlen[NUM_LITLEN_SYMS];
    UInt8 offset[NUM_OFFSET_SYMS];
};

/// The codewords, with the bits in the order of the output.
struct Codewords
{
    UInt32 litlen[NUM_LITLEN_SYMS];
    UInt32 offset[NUM_OFFSET_SYMS];
};

struct Codes
{
    Codewords codewords;
    Lens lens;
};

/// A run of literals followed by a match, or by the end of the block. The literals are taken from the input.
struct Sequence
{
    static constexpr UInt32 LENGTH_SHIFT = 23;
    static constexpr UInt32 LITRUNLEN_MASK = (1U << LENGTH_SHIFT) - 1;

    /// Bits 0-22: the number of literals. Bits 23-31: the length of the match, or 0 at the end of the block.
    UInt32 litrunlen_and_length;
    UInt16 offset;
    UInt16 offset_slot;
};

static_assert(MAX_BLOCK_LENGTH <= Sequence::LITRUNLEN_MASK);


/// --- Construction of the Huffman codes ---

/// A symbol and its frequency are packed into one number: the frequency is in the upper bits.
constexpr UInt32 NUM_SYMBOL_BITS = 10;
constexpr UInt32 SYMBOL_MASK = (1U << NUM_SYMBOL_BITS) - 1;
constexpr UInt32 FREQ_MASK = ~SYMBOL_MASK;

static_assert(MAX_NUM_SYMS <= (1U << NUM_SYMBOL_BITS));
static_assert(MAX_BLOCK_LENGTH <= (1U << (32 - NUM_SYMBOL_BITS)) - 1);

/** Sort the symbols with non-zero frequency by the frequency, then by the value, into `symout` (packed as above),
  * and set the lengths of the codewords of the unused symbols to zero. Returns the number of the used symbols.
  *
  * Most of the frequencies are small, so it is a counting sort where all the large frequencies fall into the last
  * bucket, which is then sorted by comparisons.
  */
UInt32 sortSymbols(UInt32 num_syms, const UInt32 * freqs, UInt8 * lens, UInt32 * symout)
{
    UInt32 counters[MAX_NUM_SYMS];
    const UInt32 num_counters = num_syms;

    memset(counters, 0, num_counters * sizeof(counters[0]));

    for (UInt32 sym = 0; sym < num_syms; ++sym)
        ++counters[std::min(freqs[sym], num_counters - 1)];

    /// Make the counters cumulative, without the one of the unused symbols.
    UInt32 num_used_syms = 0;
    for (UInt32 i = 1; i < num_counters; ++i)
    {
        const UInt32 count = counters[i];
        counters[i] = num_used_syms;
        num_used_syms += count;
    }

    for (UInt32 sym = 0; sym < num_syms; ++sym)
    {
        const UInt32 freq = freqs[sym];
        if (freq != 0)
        {
            const UInt32 bucket = std::min(freq, num_counters - 1);
            symout[counters[bucket]] = sym | (freq << NUM_SYMBOL_BITS);
            ++counters[bucket];
        }
        else
            lens[sym] = 0;
    }

    std::sort(symout + counters[num_counters - 2], symout + counters[num_counters - 1]);
    return num_used_syms;
}

/** Build the Huffman tree for the sorted symbols in `nodes` (at least two), in place.
  *
  * Only the internal nodes are produced, and only the references to parents are stored: it is enough to find
  * how many codewords of every length there are. On return, the first `sym_count - 1` entries are the internal nodes,
  * the last of them is the root, and every other one has the index of its parent in the upper bits.
  * The lower bits (the symbols) are kept as they were: they are not related to the nodes in the same entries.
  *
  * The two nodes with the lowest frequencies are always among the next leaves and the next internal nodes
  * that have no parent yet, because both sequences are sorted. The method is from 7-Zip by Igor Pavlov.
  */
void buildTree(UInt32 * nodes, UInt32 sym_count)
{
    const UInt32 last_idx = sym_count - 1;

    /// The next leaf without a parent.
    UInt32 i = 0;
    /// The next internal node without a parent, or `e` if there is none.
    UInt32 b = 0;
    /// The place for the next internal node.
    UInt32 e = 0;

    do
    {
        UInt32 new_freq = 0;

        if (i + 1 <= last_idx && (b == e || (nodes[i + 1] & FREQ_MASK) <= (nodes[b] & FREQ_MASK)))
        {
            /// Two leaves.
            new_freq = (nodes[i] & FREQ_MASK) + (nodes[i + 1] & FREQ_MASK);
            i += 2;
        }
        else if (b + 2 <= e && (i > last_idx || (nodes[b + 1] & FREQ_MASK) < (nodes[i] & FREQ_MASK)))
        {
            /// Two internal nodes.
            new_freq = (nodes[b] & FREQ_MASK) + (nodes[b + 1] & FREQ_MASK);
            nodes[b] = (e << NUM_SYMBOL_BITS) | (nodes[b] & SYMBOL_MASK);
            nodes[b + 1] = (e << NUM_SYMBOL_BITS) | (nodes[b + 1] & SYMBOL_MASK);
            b += 2;
        }
        else
        {
            /// A leaf and an internal node.
            new_freq = (nodes[i] & FREQ_MASK) + (nodes[b] & FREQ_MASK);
            nodes[b] = (e << NUM_SYMBOL_BITS) | (nodes[b] & SYMBOL_MASK);
            ++i;
            ++b;
        }
        nodes[e] = new_freq | (nodes[e] & SYMBOL_MASK);
        ++e;
    } while (e < last_idx);
}

/** Calculate how many codewords have each length, from the tree made by `buildTree`, limiting the lengths
  * by `max_codeword_len`.
  *
  * The internal nodes are visited from the root down (a parent has a greater index than its children), and the depth
  * of each one is written in place of the reference to its parent. At first, both children of the root are assumed
  * to be leaves: two codewords of length 1. Every visited node is not a leaf, so one codeword of its depth is replaced
  * with two codewords that are one bit longer. If a node is too deep, a shorter codeword is split instead:
  * it is not the optimal code with limited lengths, but it is good enough.
  */
void computeLengthCounts(UInt32 * nodes, UInt32 root_idx, UInt32 * len_counts, UInt32 max_codeword_len)
{
    for (UInt32 len = 0; len <= max_codeword_len; ++len)
        len_counts[len] = 0;
    len_counts[1] = 2;

    /// The depth of the root is zero.
    nodes[root_idx] &= SYMBOL_MASK;

    for (Int32 node = static_cast<Int32>(root_idx) - 1; node >= 0; --node)
    {
        const UInt32 parent = nodes[node] >> NUM_SYMBOL_BITS;
        const UInt32 parent_depth = nodes[parent] >> NUM_SYMBOL_BITS;
        UInt32 depth = parent_depth + 1;

        nodes[node] = (nodes[node] & SYMBOL_MASK) | (depth << NUM_SYMBOL_BITS);

        if (depth >= max_codeword_len)
        {
            depth = max_codeword_len;
            do
            {
                --depth;
            } while (len_counts[depth] == 0);
        }

        --len_counts[depth];
        len_counts[depth + 1] += 2;
    }
}

ALWAYS_INLINE constexpr UInt32 reverseCodeword(UInt32 codeword, UInt32 len)
{
    return __builtin_bitreverse32(codeword) >> ((32 - len) & 31);
}

/** Assign the lengths to the symbols and make the canonical codewords.
  * `codewords` initially has the symbols sorted by frequency in the lower bits of its entries.
  */
void genCodewords(UInt32 * codewords, UInt8 * lens, const UInt32 * len_counts, UInt32 max_codeword_len, UInt32 num_syms)
{
    /// The longest codewords go to the least frequent symbols.
    UInt32 i = 0;
    for (UInt32 len = max_codeword_len; len >= 1; --len)
    {
        UInt32 count = len_counts[len];
        while (count != 0)
        {
            --count;
            lens[codewords[i] & SYMBOL_MASK] = static_cast<UInt8>(len);
            ++i;
        }
    }

    /// The first codeword of every length, then the codewords in the order of the symbols.
    UInt32 next_codewords[MAX_CODEWORD_LEN + 1];
    next_codewords[0] = 0;
    next_codewords[1] = 0;
    for (UInt32 len = 2; len <= max_codeword_len; ++len)
        next_codewords[len] = (next_codewords[len - 1] + len_counts[len - 1]) << 1;

    for (UInt32 sym = 0; sym < num_syms; ++sym)
    {
        const UInt32 len = lens[sym];
        codewords[sym] = reverseCodeword(next_codewords[len], len);
        ++next_codewords[len];
    }
}

/** Make a canonical Huffman code with limited lengths of codewords for the given frequencies of symbols.
  * The symbols with zero frequency get zero lengths.
  */
void makeHuffmanCode(UInt32 num_syms, UInt32 max_codeword_len, const UInt32 * freqs, UInt8 * lens, UInt32 * codewords)
{
    /// The array of codewords is used as the working space.
    const UInt32 num_used_syms = sortSymbols(num_syms, freqs, lens, codewords);

    /** A code needs at least two codewords to be complete, and some decoders do not accept incomplete codes
      * (although the format allows a code of offsets with one codeword or none). So, if less than two symbols are used,
      * two codewords of one bit are made anyway: "0" for the symbol 0, and "1" for the used symbol,
      * or for the symbol 1 if the used one is 0 or there is none.
      */
    if (num_used_syms < 2) [[unlikely]]
    {
        const UInt32 sym = num_used_syms ? (codewords[0] & SYMBOL_MASK) : 0;
        const UInt32 nonzero_idx = sym ? sym : 1;

        codewords[0] = 0;
        lens[0] = 1;
        codewords[nonzero_idx] = 1;
        lens[nonzero_idx] = 1;
        return;
    }

    buildTree(codewords, num_used_syms);

    UInt32 len_counts[MAX_CODEWORD_LEN + 1];
    computeLengthCounts(codewords, num_used_syms - 2, len_counts, max_codeword_len);
    genCodewords(codewords, lens, len_counts, max_codeword_len, num_syms);
}

void makeHuffmanCodes(const Freqs & freqs, Codes & codes)
{
    makeHuffmanCode(NUM_LITLEN_SYMS, COMPRESSOR_MAX_LITLEN_CODEWORD_LEN, freqs.litlen, codes.lens.litlen, codes.codewords.litlen);
    makeHuffmanCode(NUM_OFFSET_SYMS, COMPRESSOR_MAX_OFFSET_CODEWORD_LEN, freqs.offset, codes.lens.offset, codes.codewords.offset);
}

/// The static codes of the format.
constexpr Codes makeStaticCodes()
{
    Codes res{};
    UInt32 len_counts[MAX_CODEWORD_LEN + 1] = {};
    for (UInt32 sym = 0; sym < NUM_LITLEN_SYMS; ++sym)
    {
        res.lens.litlen[sym] = staticLitlenCodewordLength(sym);
        ++len_counts[res.lens.litlen[sym]];
    }

    UInt32 next_codewords[MAX_CODEWORD_LEN + 1] = {};
    for (UInt32 len = 2; len <= MAX_CODEWORD_LEN; ++len)
        next_codewords[len] = (next_codewords[len - 1] + len_counts[len - 1]) << 1;
    for (UInt32 sym = 0; sym < NUM_LITLEN_SYMS; ++sym)
    {
        const UInt32 len = res.lens.litlen[sym];
        res.codewords.litlen[sym] = reverseCodeword(next_codewords[len], len);
        ++next_codewords[len];
    }

    for (UInt32 sym = 0; sym < NUM_OFFSET_SYMS; ++sym)
    {
        res.lens.offset[sym] = STATIC_OFFSET_CODEWORD_LEN;
        res.codewords.offset[sym] = reverseCodeword(sym, STATIC_OFFSET_CODEWORD_LEN);
    }
    return res;
}

constinit const Codes static_codes = makeStaticCodes();


/// --- Splitting into blocks ---

/** A new block with new Huffman codes is started when the statistics of the recent symbols differ enough from
  * the statistics of the block so far. The symbols are not counted one by one: a literal is classified by its two upper
  * bits and the lowest bit, and a match by whether it is short or long, which gives ten kinds of "observations".
  */
constexpr UInt32 NUM_LITERAL_OBSERVATION_TYPES = 8;
constexpr UInt32 NUM_MATCH_OBSERVATION_TYPES = 2;
constexpr UInt32 NUM_OBSERVATION_TYPES = NUM_LITERAL_OBSERVATION_TYPES + NUM_MATCH_OBSERVATION_TYPES;
constexpr UInt32 NUM_OBSERVATIONS_PER_BLOCK_CHECK = 512;

struct BlockSplitStats
{
    UInt32 new_observations[NUM_OBSERVATION_TYPES];
    UInt32 observations[NUM_OBSERVATION_TYPES];
    UInt32 num_new_observations;
    UInt32 num_observations;

    void init()
    {
        for (UInt32 i = 0; i < NUM_OBSERVATION_TYPES; ++i)
        {
            new_observations[i] = 0;
            observations[i] = 0;
        }
        num_new_observations = 0;
        num_observations = 0;
    }

    ALWAYS_INLINE void observeLiteral(UInt8 lit)
    {
        ++new_observations[((lit >> 5) & 0x6) | (lit & 1)];
        ++num_new_observations;
    }

    ALWAYS_INLINE void observeMatch(UInt32 length)
    {
        ++new_observations[NUM_LITERAL_OBSERVATION_TYPES + (length >= 9)];
        ++num_new_observations;
    }

    void mergeNewObservations()
    {
        for (UInt32 i = 0; i < NUM_OBSERVATION_TYPES; ++i)
        {
            observations[i] += new_observations[i];
            new_observations[i] = 0;
        }
        num_observations += num_new_observations;
        num_new_observations = 0;
    }

    /// Returns true if the block should end here; otherwise, the new observations are merged into the old ones.
    bool doEndBlockCheck(UInt32 block_length)
    {
        if (num_observations > 0)
        {
            /// The sum of the absolute differences of the probabilities, multiplied by both numbers of observations
            /// to stay in integers.
            UInt32 total_delta = 0;
            for (UInt32 i = 0; i < NUM_OBSERVATION_TYPES; ++i)
            {
                const UInt32 expected = observations[i] * num_new_observations;
                const UInt32 actual = new_observations[i] * num_observations;
                total_delta += actual > expected ? actual - expected : expected - actual;
            }

            const UInt32 num_items = num_observations + num_new_observations;

            /// The threshold is 200/512 for the sum of the differences.
            UInt32 cutoff = num_new_observations * 200 / 512 * num_observations;

            /// Very short blocks have a large overhead of the Huffman codes, so they need a clearer reason.
            if (block_length < 10000 && num_items < 8192)
                cutoff += static_cast<UInt32>(static_cast<UInt64>(cutoff) * (8192 - num_items) / 8192);

            /// The longer the block, the easier it ends.
            if (total_delta + (block_length / 4096) * num_observations >= cutoff)
                return true;
        }
        mergeNewObservations();
        return false;
    }

    ALWAYS_INLINE bool readyToCheckBlock(const UInt8 * in_block_begin, const UInt8 * in_next, const UInt8 * in_end) const
    {
        return num_new_observations >= NUM_OBSERVATIONS_PER_BLOCK_CHECK
            && in_next - in_block_begin >= static_cast<ptrdiff_t>(MIN_BLOCK_LENGTH)
            && in_end - in_next >= static_cast<ptrdiff_t>(MIN_BLOCK_LENGTH);
    }

    ALWAYS_INLINE bool shouldEndBlock(const UInt8 * in_block_begin, const UInt8 * in_next, const UInt8 * in_end)
    {
        if (!readyToCheckBlock(in_block_begin, in_next, in_end))
            return false;
        return doEndBlockCheck(static_cast<UInt32>(in_next - in_block_begin));
    }
};


/// --- The optimal parser ---

/** The graph of the possible choices of literals and matches of a block has a node for every position.
  * For every node, the optimal parser keeps the smallest cost to reach the end of the block from it,
  * and the literal or the match to take from it on that path (an "item"): the length (1 for a literal)
  * in the lower bits, the literal or the offset in the upper ones.
  */
constexpr UInt32 ITEM_OFFSET_SHIFT = 9;
constexpr UInt32 ITEM_LEN_MASK = (1U << ITEM_OFFSET_SHIFT) - 1;

struct Costs
{
    UInt32 literal[NUM_LITERALS];
    UInt32 length[MAX_MATCH_LEN + 1];
    UInt32 offset_slot[NUM_OFFSET_SYMS];
};

/// floor(16 * log2(numerator / denominator)), for numerator >= denominator.
constexpr UInt32 log2Times16(UInt64 numerator, UInt64 denominator)
{
    UInt32 exponent = 0;
    while ((denominator << (exponent + 1)) <= numerator)
        ++exponent;

    /// The ratio divided by 2^exponent: a number in [1, 2) with 62 fractional bits. The bits of the fractional part
    /// of the logarithm are found by squaring.
    unsigned __int128 y = (static_cast<unsigned __int128>(numerator) << 62) / (denominator << exponent);
    UInt32 res = 16 * exponent;
    for (Int32 bit = 3; bit >= 0; --bit)
    {
        y = (y * y) >> 62;
        if (y >= (static_cast<unsigned __int128>(2) << 62))
        {
            res += 1U << bit;
            y >>= 1;
        }
    }
    return res;
}

/** The costs of the symbols for the first pass of the optimal parser over a block, when nothing better is known.
  * They depend on the estimated share of matches among the symbols (0.25, 0.5 or 0.75) and on the number
  * of the distinct literals in the data. The cost of a literal is -log2((1 - match_prob) / num_used_literals),
  * and the cost of a length symbol is -log2(match_prob / 29), both in units of 1/16 of a bit.
  */
struct DefaultLitlenCosts
{
    UInt8 used_lits_to_lit_cost[3][NUM_LITERALS + 1];
    UInt8 len_sym_cost[3];
};

constexpr DefaultLitlenCosts makeDefaultLitlenCosts()
{
    DefaultLitlenCosts res{};
    for (UInt32 n = 0; n <= NUM_LITERALS; ++n)
    {
        const UInt64 num_used_literals = n ? n : 1;
        res.used_lits_to_lit_cost[0][n] = static_cast<UInt8>(log2Times16(4 * num_used_literals, 3));
        res.used_lits_to_lit_cost[1][n] = static_cast<UInt8>(log2Times16(2 * num_used_literals, 1));
        res.used_lits_to_lit_cost[2][n] = static_cast<UInt8>(log2Times16(4 * num_used_literals, 1));
    }
    res.len_sym_cost[0] = static_cast<UInt8>(log2Times16(4 * NUM_LEN_SYMS, 1));
    res.len_sym_cost[1] = static_cast<UInt8>(log2Times16(2 * NUM_LEN_SYMS, 1));
    res.len_sym_cost[2] = static_cast<UInt8>(log2Times16(4 * NUM_LEN_SYMS, 3));
    return res;
}

constinit const DefaultLitlenCosts default_litlen_costs = makeDefaultLitlenCosts();

struct NearOptimalData
{
    BinaryTreesMatchFinder bt_mf;

    /** The matches found at every position of the block, sorted by length; after the matches of a position,
      * there is an entry with the number of them in `length` and the literal at this position in `offset`.
      * The array has room for the worst case after the check for the overflow: all the possible matches at one
      * position and then the positions that are skipped after a long match.
      */
    Match match_cache[MATCH_CACHE_LENGTH + MAX_MATCHES_PER_POS + MAX_MATCH_LEN - 1];

    /// The costs and the items of the nodes are in separate arrays: the search of the cheapest path reads
    /// the costs of many consecutive nodes at once.
    UInt32 cost_to_end[MAX_BLOCK_LENGTH + 1];
    UInt32 items[MAX_BLOCK_LENGTH + 1];

    Costs costs;
    Costs costs_saved;

    /// The statistics of the previous block, to decide how much of its costs to reuse.
    UInt32 prev_observations[NUM_OBSERVATION_TYPES];
    UInt32 prev_num_observations;

    /// The frequencies of the lengths of the matches that a greedy parser would take: gathered while finding matches,
    /// for the initial costs.
    UInt32 new_match_len_freqs[MAX_MATCH_LEN + 1];
    UInt32 match_len_freqs[MAX_MATCH_LEN + 1];

    /// The largest number of passes over a block.
    UInt32 max_optim_passes;
    /// The passes stop when a pass improves the cost by less than this number of bits.
    UInt32 min_improvement_to_continue;
    /// If the last pass made the cost worse by at least this number of bits, the path of the previous pass is restored.
    UInt32 min_bits_to_use_nonfinal_path;
    /// For the blocks up to this length, the best choice for the static codes is found as well.
    UInt32 max_len_to_optimize_static_block;
};

}


struct alignas(MATCHFINDER_ALIGNMENT) Compressor::State
{
    enum class Parser : UInt8
    {
        None,
        Fastest,
        Greedy,
        Lazy,
        Lazy2,
        NearOptimal,
    };

    /// The size of the block of memory that the state is in.
    size_t allocated_size;

    int level;
    Parser parser;
    CompressionStrategy strategy;

    /// The offsets of matches are smaller than this.
    UInt32 window_size;
    /// The largest number of matches in a block: the size of `sequences` minus one.
    UInt32 seq_store_length;

    /// An input of this size or less is not compressed at all by `compress`.
    size_t max_passthrough_size;
    /// How many positions the match finder looks at.
    UInt32 max_search_depth;
    /// At most this many positions inside a match are inserted into the hash table or the hash chains.
    UInt32 max_insert_length;
    /// A match of this length is taken at once.
    UInt32 nice_match_length;

    /// The frequencies of the symbols and the Huffman codes of the current block.
    Freqs freqs;
    BlockSplitStats split_stats;
    Codes codes;

    /// The header of a block with dynamic codes: the lengths of the codewords are written with run-length codes
    /// ("items") which are in turn encoded with one more Huffman code, the precode.
    struct
    {
        UInt32 freqs[NUM_PRECODE_SYMS];
        UInt32 codewords[NUM_PRECODE_SYMS];
        UInt8 lens[NUM_PRECODE_SYMS];
        UInt32 items[NUM_LITLEN_SYMS + NUM_OFFSET_SYMS];
        UInt32 num_litlen_syms;
        UInt32 num_offset_syms;
        UInt32 num_explicit_lens;
        UInt32 num_items;
    } precode;

    /** The codes of the block that is being written, prepared for the output.
      * For an offset symbol, the codeword in the lower 16 bits and its length above; for a match length, the codeword
      * of the length symbol together with the extra bits in the lower 24 bits and the total number of bits above:
      * a symbol needs one load.
      * For a literal, the codeword and its length are in two tables with wide entries: an x86-64 instruction
      * can take such an operand from memory (the shift and the addition), so a literal needs four instructions
      * instead of the seven for a packed entry, and on AArch64 it is the same number of instructions.
      */
    UInt64 literal_codewords[NUM_LITERALS];
    UInt32 literal_lens[NUM_LITERALS];
    UInt32 length_codes[MAX_MATCH_LEN + 1];
    UInt32 offset_codes[NUM_VALID_OFFSET_SYMS];

    /// The state of a stream: the base of the positions in the match finder, the hashes of the next position,
    /// and whether the match finder has the previous data of the stream.
    const UInt8 * in_cur_base;
    UInt32 next_hashes[2];
    bool stream_continues;
    /// The part of the data that is being compressed is not the last one of the stream:
    /// the next part will refer to it as to its history.
    bool more_data_follows;

    /// The data of the parser, located after this structure.
    HashTableMatchFinder * ht_mf;
    /// A `HashChainsMatchFinder` with `hc_links` links in a row.
    void * hc_mf;
    UInt32 hc_links;
    Sequence * sequences;
    NearOptimalData * n;
};


namespace
{

using State = Compressor::State;

ALWAYS_INLINE UInt32 bitScanReverse(UInt32 value)
{
    return 31 - static_cast<UInt32>(std::countl_zero(value));
}

/// --- The output of a block ---

/// The buffer of bits is flushed when it may have less than this many free bits.
constexpr UInt32 BITBUF_BITS = 63;
constexpr bool canBuffer(UInt32 n) { return 7 + n <= BITBUF_BITS; }

static_assert(canBuffer(4 * COMPRESSOR_MAX_LITLEN_CODEWORD_LEN));
static_assert(canBuffer(COMPRESSOR_MAX_LITLEN_CODEWORD_LEN + MAX_EXTRA_LENGTH_BITS + COMPRESSOR_MAX_OFFSET_CODEWORD_LEN + MAX_EXTRA_OFFSET_BITS));
static_assert(canBuffer(1 + 2 + 5 + 5 + 4 + 3));
static_assert(canBuffer(3 * (NUM_PRECODE_SYMS - 1)));
static_assert(canBuffer(COMPRESSOR_MAX_PRE_CODEWORD_LEN + 7));

/// The state of the output is kept in local variables while a block is written.
#define ADD_BITS(bits, n) \
    do \
    { \
        bitbuf |= static_cast<UInt64>(bits) << bitcount; \
        bitcount += (n); \
    } while (false)

/// Write the whole bytes of the buffer of bits. A block is written only after it is known to fit into the output,
/// but there may be less than a word of room, and then the bytes are written one by one.
#define FLUSH_BITS() \
    do \
    { \
        if (out_next < out_fast_end) [[likely]] \
        { \
            storeLE64(out_next, bitbuf); \
            bitbuf >>= bitcount & ~7U; \
            out_next += bitcount >> 3; \
            bitcount &= 7; \
        } \
        else \
        { \
            while (bitcount >= 8) \
            { \
                *out_next = static_cast<UInt8>(bitbuf); \
                ++out_next; \
                bitcount -= 8; \
                bitbuf >>= 8; \
            } \
        } \
    } while (false)

/** Split the lengths of the codewords into runs: the items of the header of a block. An item is a symbol
  * of the precode (a length, or one of the three repeat codes) in the lower 5 bits and its extra bits above.
  * Also counts the frequencies of the symbols of the precode. Returns the number of items.
  */
UInt32 computePrecodeItems(const UInt8 * lens, UInt32 num_lens, UInt32 * precode_freqs, UInt32 * precode_items)
{
    memset(precode_freqs, 0, NUM_PRECODE_SYMS * sizeof(precode_freqs[0]));

    UInt32 * item = precode_items;
    UInt32 run_start = 0;
    do
    {
        const UInt8 len = lens[run_start];

        UInt32 run_end = run_start;
        do
        {
            ++run_end;
        } while (run_end != num_lens && len == lens[run_end]);

        if (len == 0)
        {
            /// The symbol 18: from 11 to 138 zeros.
            while (run_end - run_start >= 11)
            {
                const UInt32 extra_bits = std::min<UInt32>(run_end - run_start - 11, 0x7F);
                ++precode_freqs[18];
                *item = 18 | (extra_bits << 5);
                ++item;
                run_start += 11 + extra_bits;
            }

            /// The symbol 17: from 3 to 10 zeros.
            if (run_end - run_start >= 3)
            {
                const UInt32 extra_bits = std::min<UInt32>(run_end - run_start - 3, 0x7);
                ++precode_freqs[17];
                *item = 17 | (extra_bits << 5);
                ++item;
                run_start += 3 + extra_bits;
            }
        }
        else
        {
            /// The symbol 16: from 3 to 6 repeats of the previous length.
            if (run_end - run_start >= 4)
            {
                ++precode_freqs[len];
                *item = len;
                ++item;
                ++run_start;
                do
                {
                    const UInt32 extra_bits = std::min<UInt32>(run_end - run_start - 3, 0x3);
                    ++precode_freqs[16];
                    *item = 16 | (extra_bits << 5);
                    ++item;
                    run_start += 3 + extra_bits;
                } while (run_end - run_start >= 3);
            }
        }

        /// The rest of the run, without the repeat codes.
        while (run_start != run_end)
        {
            ++precode_freqs[len];
            *item = len;
            ++item;
            ++run_start;
        }
    } while (run_start != num_lens);

    return static_cast<UInt32>(item - precode_items);
}

/// Prepare everything for the header of a block with the dynamic codes in `c.codes`.
void precomputeHuffmanHeader(State & c)
{
    for (c.precode.num_litlen_syms = NUM_LITLEN_SYMS; c.precode.num_litlen_syms > 257; --c.precode.num_litlen_syms)
        if (c.codes.lens.litlen[c.precode.num_litlen_syms - 1] != 0)
            break;

    for (c.precode.num_offset_syms = NUM_OFFSET_SYMS; c.precode.num_offset_syms > 1; --c.precode.num_offset_syms)
        if (c.codes.lens.offset[c.precode.num_offset_syms - 1] != 0)
            break;

    /// The lengths of the used symbols of both codes, one after another.
    UInt8 lens[NUM_LITLEN_SYMS + NUM_OFFSET_SYMS];
    memcpy(lens, c.codes.lens.litlen, c.precode.num_litlen_syms);
    memcpy(lens + c.precode.num_litlen_syms, c.codes.lens.offset, c.precode.num_offset_syms);

    c.precode.num_items = computePrecodeItems(lens, c.precode.num_litlen_syms + c.precode.num_offset_syms, c.precode.freqs, c.precode.items);

    makeHuffmanCode(NUM_PRECODE_SYMS, COMPRESSOR_MAX_PRE_CODEWORD_LEN, c.precode.freqs, c.precode.lens, c.precode.codewords);

    /// The lengths of the codewords of the precode are written in a special order, and the last zeros are omitted.
    for (c.precode.num_explicit_lens = NUM_PRECODE_SYMS; c.precode.num_explicit_lens > 4; --c.precode.num_explicit_lens)
        if (c.precode.lens[PRECODE_LENS_PERMUTATION[c.precode.num_explicit_lens - 1]] != 0)
            break;
}

void computePackedCodes(State & c, const Codes & codes)
{
    for (UInt32 sym = 0; sym < NUM_LITERALS; ++sym)
    {
        c.literal_codewords[sym] = codes.codewords.litlen[sym];
        c.literal_lens[sym] = codes.lens.litlen[sym];
    }

    for (UInt32 len = MIN_MATCH_LEN; len <= MAX_MATCH_LEN; ++len)
    {
        const UInt32 slot = slot_tables.length_slot[len];
        const UInt32 litlen_sym = FIRST_LEN_SYM + slot;
        const UInt32 extra_bits = len - LENGTH_BASE[slot];

        c.length_codes[len] = codes.codewords.litlen[litlen_sym] | (extra_bits << codes.lens.litlen[litlen_sym])
            | ((codes.lens.litlen[litlen_sym] + LENGTH_EXTRA_BITS[slot]) << 24);
    }

    for (UInt32 sym = 0; sym < NUM_VALID_OFFSET_SYMS; ++sym)
        c.offset_codes[sym] = codes.codewords.offset[sym] | (static_cast<UInt32>(codes.lens.offset[sym]) << 16);
}

/// The first offset of every offset symbol in the lower 16 bits, and the number of its extra bits above.
struct OffsetSlotInfo
{
    UInt32 base_and_extra_bits[NUM_VALID_OFFSET_SYMS];
};

constexpr OffsetSlotInfo makeOffsetSlotInfo()
{
    OffsetSlotInfo res{};
    for (UInt32 slot = 0; slot < NUM_VALID_OFFSET_SYMS; ++slot)
        res.base_and_extra_bits[slot] = OFFSET_BASE[slot] | (static_cast<UInt32>(OFFSET_EXTRA_BITS[slot]) << 16);
    return res;
}

constinit const OffsetSlotInfo offset_slot_info = makeOffsetSlotInfo();

#define ADD_LITERAL(literal) \
    do \
    { \
        const UInt32 literal_value = (literal); \
        ADD_BITS(c.literal_codewords[literal_value], c.literal_lens[literal_value]); \
    } while (false)

/// A match is at most 14 + 5 + 15 + 13 bits: all of them are put together and added to the buffer at once.
#define WRITE_MATCH(length_, offset_, offset_slot_) \
    do \
    { \
        const UInt32 offset_slot_value = (offset_slot_); \
        const UInt32 length_code = c.length_codes[(length_)]; \
        const UInt32 offset_code = c.offset_codes[offset_slot_value]; \
        const UInt32 slot_info = offset_slot_info.base_and_extra_bits[offset_slot_value]; \
        UInt64 match_bits = length_code & 0xFFFFFF; \
        UInt32 match_bitcount = length_code >> 24; \
        match_bits |= static_cast<UInt64>(offset_code & 0xFFFF) << match_bitcount; \
        match_bitcount += offset_code >> 16; \
        match_bits |= static_cast<UInt64>((offset_) - (slot_info & 0xFFFF)) << match_bitcount; \
        match_bitcount += slot_info >> 16; \
        ADD_BITS(match_bits, match_bitcount); \
        FLUSH_BITS(); \
    } while (false)

/** Choose the cheapest kind of block (uncompressed, with the static codes, or with the dynamic codes) for the data
  * `block_begin[0 .. block_length)` and write it.
  *
  * The literals and matches of the block are given by `sequences`, or by `c.n->items` if it is null.
  * `c.freqs` and `c.codes` must correspond to them, with the symbol of the end of the block counted.
  */
void flushBlock(
    State & c, OutputBitstream & os, const UInt8 * block_begin, UInt32 block_length, const Sequence * sequences, bool is_final_block)
{
    const UInt8 * in_next = block_begin;
    const UInt8 * const in_end = block_begin + block_length;
    UInt64 bitbuf = os.bitbuf;
    UInt32 bitcount = os.bitcount;
    UInt8 * out_next = os.next;
    UInt8 * const out_fast_end = os.end - std::min<size_t>(sizeof(UInt64) - 1, os.end - out_next);

    /// The cost of every kind of block, in bits. Three bits are the header of a block.
    UInt32 dynamic_cost = 3;
    UInt32 static_cost = 3;
    UInt32 uncompressed_cost = 3;

    precomputeHuffmanHeader(c);

    /// The header with the dynamic codes.
    dynamic_cost += 5 + 5 + 4 + (3 * c.precode.num_explicit_lens);
    for (UInt32 sym = 0; sym < NUM_PRECODE_SYMS; ++sym)
        dynamic_cost += c.precode.freqs[sym] * (EXTRA_PRECODE_BITS[sym] + c.precode.lens[sym]);

    /// Literals.
    for (UInt32 sym = 0; sym < 144; ++sym)
    {
        dynamic_cost += c.freqs.litlen[sym] * c.codes.lens.litlen[sym];
        static_cost += c.freqs.litlen[sym] * 8;
    }
    for (UInt32 sym = 144; sym < 256; ++sym)
    {
        dynamic_cost += c.freqs.litlen[sym] * c.codes.lens.litlen[sym];
        static_cost += c.freqs.litlen[sym] * 9;
    }

    /// The end of the block.
    dynamic_cost += c.codes.lens.litlen[END_OF_BLOCK];
    static_cost += 7;

    /// Lengths.
    for (UInt32 sym = FIRST_LEN_SYM; sym < FIRST_LEN_SYM + NUM_LEN_SYMS; ++sym)
    {
        const UInt32 extra = LENGTH_EXTRA_BITS[sym - FIRST_LEN_SYM];
        dynamic_cost += c.freqs.litlen[sym] * (extra + c.codes.lens.litlen[sym]);
        static_cost += c.freqs.litlen[sym] * (extra + static_codes.lens.litlen[sym]);
    }

    /// Offsets.
    for (UInt32 sym = 0; sym < NUM_VALID_OFFSET_SYMS; ++sym)
    {
        const UInt32 extra = OFFSET_EXTRA_BITS[sym];
        dynamic_cost += c.freqs.offset[sym] * (extra + c.codes.lens.offset[sym]);
        static_cost += c.freqs.offset[sym] * (extra + 5);
    }

    /// Uncompressed blocks are aligned to a byte and are limited to 65535 bytes each.
    uncompressed_cost += (-(bitcount + 3) & 7) + 32 + (40 * ((block_length + MAX_STORED_BLOCK_SIZE - 1) / MAX_STORED_BLOCK_SIZE - 1)) + (8 * block_length);

    if (c.strategy == CompressionStrategy::FixedCodes)
        dynamic_cost = UINT32_MAX;

    /// If the costs are equal, an uncompressed block is preferred, then the static codes.
    const UInt32 best_cost = std::min({dynamic_cost, static_cost, uncompressed_cost});

    if ((bitcount + best_cost + 7) / 8 > static_cast<size_t>(os.end - out_next))
    {
        os.overflow = true;
        return;
    }

    /// The block fits, so the bounds of the output are not checked anymore.

    const Codes * codes = nullptr;

    if (best_cost == uncompressed_cost)
    {
        do
        {
            UInt8 bfinal = 0;
            size_t len = MAX_STORED_BLOCK_SIZE;

            if (in_end - in_next <= static_cast<ptrdiff_t>(MAX_STORED_BLOCK_SIZE))
            {
                bfinal = is_final_block;
                len = in_end - in_next;
            }

            /// The header of the block, then the padding to the byte.
            *out_next = static_cast<UInt8>((bfinal << bitcount) | bitbuf);
            ++out_next;
            if (bitcount > 5)
            {
                *out_next = 0;
                ++out_next;
            }
            bitbuf = 0;
            bitcount = 0;

            storeLE16(out_next, static_cast<UInt16>(len));
            out_next += 2;
            storeLE16(out_next, static_cast<UInt16>(~len));
            out_next += 2;
            memcpy(out_next, in_next, len);
            out_next += len;
            in_next += len;
        } while (in_next != in_end);

        os.bitbuf = bitbuf;
        os.bitcount = bitcount;
        os.next = out_next;
        return;
    }

    if (best_cost == static_cost)
    {
        codes = &static_codes;
        ADD_BITS(is_final_block, 1);
        ADD_BITS(BLOCKTYPE_STATIC_HUFFMAN, 2);
        FLUSH_BITS();
    }
    else
    {
        const UInt32 num_explicit_lens = c.precode.num_explicit_lens;
        const UInt32 num_precode_items = c.precode.num_items;

        codes = &c.codes;
        ADD_BITS(is_final_block, 1);
        ADD_BITS(BLOCKTYPE_DYNAMIC_HUFFMAN, 2);
        ADD_BITS(c.precode.num_litlen_syms - 257, 5);
        ADD_BITS(c.precode.num_offset_syms - 1, 5);
        ADD_BITS(num_explicit_lens - 4, 4);

        /// The lengths of the codewords of the precode. The first one fits into the buffer with the fields above.
        ADD_BITS(c.precode.lens[PRECODE_LENS_PERMUTATION[0]], 3);
        FLUSH_BITS();
        UInt32 i = 1;
        do
        {
            ADD_BITS(c.precode.lens[PRECODE_LENS_PERMUTATION[i]], 3);
            ++i;
        } while (i < num_explicit_lens);
        FLUSH_BITS();

        /// The lengths of the codewords of the litlen and offset codes.
        i = 0;
        do
        {
            const UInt32 precode_item = c.precode.items[i];
            const UInt32 precode_sym = precode_item & 0x1F;
            ADD_BITS(c.precode.codewords[precode_sym], c.precode.lens[precode_sym]);
            ADD_BITS(precode_item >> 5, EXTRA_PRECODE_BITS[precode_sym]);
            FLUSH_BITS();
            ++i;
        } while (i < num_precode_items);
    }

    computePackedCodes(c, *codes);

    if (sequences == nullptr)
    {
        /// The literals and matches of the cheapest path.
        const UInt32 * cur_node = &c.n->items[0];
        const UInt32 * const end_node = &c.n->items[block_length];
        do
        {
            const UInt32 length = *cur_node & ITEM_LEN_MASK;
            const UInt32 offset = *cur_node >> ITEM_OFFSET_SHIFT;

            if (length == 1)
            {
                ADD_LITERAL(offset);
                FLUSH_BITS();
            }
            else
            {
                WRITE_MATCH(length, offset, slot_tables.offset_slot_full[offset]);
            }
            cur_node += length;
        } while (cur_node != end_node);
    }
    else
    {
        for (const Sequence * seq = sequences;; ++seq)
        {
            UInt32 litrunlen = seq->litrunlen_and_length & Sequence::LITRUNLEN_MASK;
            const UInt32 length = seq->litrunlen_and_length >> Sequence::LENGTH_SHIFT;

            /// Four literals fit into the buffer of bits.
            for (; litrunlen >= 4; litrunlen -= 4)
            {
                ADD_LITERAL(in_next[0]);
                ADD_LITERAL(in_next[1]);
                ADD_LITERAL(in_next[2]);
                ADD_LITERAL(in_next[3]);
                in_next += 4;
                FLUSH_BITS();
            }
            if (litrunlen != 0)
            {
                --litrunlen;
                ADD_LITERAL(*in_next);
                ++in_next;
                if (litrunlen != 0)
                {
                    --litrunlen;
                    ADD_LITERAL(*in_next);
                    ++in_next;
                    if (litrunlen != 0)
                    {
                        ADD_LITERAL(*in_next);
                        ++in_next;
                    }
                }
                FLUSH_BITS();
            }

            if (length == 0)
                break;

            WRITE_MATCH(length, seq->offset, seq->offset_slot);
            in_next += length;
        }
    }

    ADD_BITS(codes->codewords.litlen[END_OF_BLOCK], codes->lens.litlen[END_OF_BLOCK]);
    FLUSH_BITS();

    os.bitbuf = bitbuf;
    os.bitcount = bitcount;
    os.next = out_next;
}

void finishBlock(
    State & c, OutputBitstream & os, const UInt8 * block_begin, UInt32 block_length, const Sequence * sequences, bool is_final_block)
{
    ++c.freqs.litlen[END_OF_BLOCK];
    makeHuffmanCodes(c.freqs, c.codes);
    flushBlock(c, os, block_begin, block_length, sequences, is_final_block);
}


/// --- The parsers ---

/** The parsers keep the number of the literals since the last match in a local variable (`litrunlen`):
  * it is written to the sequence when a match is chosen or the block ends.
  */
ALWAYS_INLINE void beginSequences(State & c, UInt32 & litrunlen)
{
    memset(&c.freqs, 0, sizeof(c.freqs));
    litrunlen = 0;
}

ALWAYS_INLINE void chooseLiteral(State & c, UInt32 literal, bool gather_split_stats, UInt32 & litrunlen)
{
    ++c.freqs.litlen[literal];
    if (gather_split_stats)
        c.split_stats.observeLiteral(static_cast<UInt8>(literal));
    ++litrunlen;
}

ALWAYS_INLINE void chooseMatch(State & c, UInt32 length, UInt32 offset, bool gather_split_stats, Sequence *& seq, UInt32 & litrunlen)
{
    const UInt32 length_slot = slot_tables.length_slot[length];
    const UInt32 offset_slot = getOffsetSlot(offset);

    ++c.freqs.litlen[FIRST_LEN_SYM + length_slot];
    ++c.freqs.offset[offset_slot];
    if (gather_split_stats)
        c.split_stats.observeMatch(length);

    seq->litrunlen_and_length = litrunlen | (length << Sequence::LENGTH_SHIFT);
    seq->offset = static_cast<UInt16>(offset);
    seq->offset_slot = static_cast<UInt16>(offset_slot);

    ++seq;
    litrunlen = 0;
}

/// Matches must not go past the end of the input.
ALWAYS_INLINE void adjustMaxAndNiceLen(UInt32 & max_len, UInt32 & nice_len, size_t remaining)
{
    if (remaining < MAX_MATCH_LEN) [[unlikely]]
    {
        max_len = static_cast<UInt32>(remaining);
        nice_len = std::min(nice_len, max_len);
    }
}

/** The minimum length of a match for the greedy and lazy parsers. Short matches are not worth it if literals
  * are cheap, which is assumed when the data has few distinct bytes (for example, DNA).
  */
UInt32 chooseMinMatchLen(UInt32 num_used_literals, UInt32 max_search_depth)
{
    /// From the number of the distinct bytes; for 80 and more, it is 3.
    static constexpr UInt8 min_lens[] =
    {
        9, 9, 9, 9, 9, 9, 8, 8, 7, 7, 6, 6, 6, 6, 6, 6,
        5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5,
        5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 4, 4, 4,
        4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4,
        4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4,
    };

    if (num_used_literals >= std::size(min_lens))
        return 3;

    UInt32 min_len = min_lens[num_used_literals];

    /// With a small search depth, long matches are hard to find.
    if (max_search_depth < 16)
    {
        if (max_search_depth < 5)
            min_len = std::min<UInt32>(min_len, 4);
        else if (max_search_depth < 10)
            min_len = std::min<UInt32>(min_len, 5);
        else
            min_len = std::min<UInt32>(min_len, 7);
    }
    return min_len;
}

UInt32 calculateMinMatchLen(const UInt8 * data, size_t data_len, UInt32 max_search_depth)
{
    /// A very short input is likely to be written with the static codes, where short matches are fine.
    if (data_len < 512)
        return MIN_MATCH_LEN;

    /// Look at the first 4 KiB.
    UInt8 used[256] = {};
    data_len = std::min<size_t>(data_len, 4096);
    for (size_t i = 0; i < data_len; ++i)
        used[data[i]] = 1;

    UInt32 num_used_literals = 0;
    for (UInt8 is_used : used)
        num_used_literals += is_used;
    return chooseMinMatchLen(num_used_literals, max_search_depth);
}

/// The same from the frequencies of the literals of the block so far.
UInt32 recalculateMinMatchLen(const Freqs & freqs, UInt32 max_search_depth)
{
    UInt32 literal_freq = 0;
    for (UInt32 i = 0; i < NUM_LITERALS; ++i)
        literal_freq += freqs.litlen[i];

    /// The literals that are used very rarely do not count.
    const UInt32 cutoff = literal_freq >> 10;

    UInt32 num_used_literals = 0;
    for (UInt32 i = 0; i < NUM_LITERALS; ++i)
        if (freqs.litlen[i] > cutoff)
            ++num_used_literals;
    return chooseMinMatchLen(num_used_literals, max_search_depth);
}

ALWAYS_INLINE const UInt8 * chooseMaxBlockEnd(const UInt8 * in_block_begin, const UInt8 * in_end, size_t soft_max_len)
{
    if (static_cast<size_t>(in_end - in_block_begin) < soft_max_len + MIN_BLOCK_LENGTH)
        return in_end;
    return in_block_begin + soft_max_len;
}

/// The level 0: only uncompressed blocks, starting at a byte boundary. Returns the size or 0 if there is no room.
size_t compressNone(const UInt8 * in, size_t in_size, UInt8 * out, size_t out_capacity, bool is_final)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in + in_size;
    UInt8 * out_next = out;
    UInt8 * const out_end = out + out_capacity;

    if (in_size == 0) [[unlikely]]
    {
        if (out_capacity < 5)
            return 0;
        *out_next = static_cast<UInt8>(is_final | (BLOCKTYPE_UNCOMPRESSED << 1));
        ++out_next;
        storeLE32(out_next, 0xFFFF0000);
        return 5;
    }

    do
    {
        UInt8 bfinal = 0;
        size_t len = MAX_STORED_BLOCK_SIZE;

        if (in_end - in_next <= static_cast<ptrdiff_t>(MAX_STORED_BLOCK_SIZE))
        {
            bfinal = is_final;
            len = in_end - in_next;
        }
        if (static_cast<size_t>(out_end - out_next) < 5 + len)
            return 0;

        *out_next = static_cast<UInt8>(bfinal | (BLOCKTYPE_UNCOMPRESSED << 1));
        ++out_next;
        storeLE16(out_next, static_cast<UInt16>(len));
        out_next += 2;
        storeLE16(out_next, static_cast<UInt16>(~len));
        out_next += 2;
        memcpy(out_next, in_next, len);
        out_next += len;
        in_next += len;
    } while (in_next != in_end);

    return out_next - out;
}

/** The level 1: the first acceptable match from the hash table, and blocks of a fixed size.
  *
  * In the quick mode (it is not what libdeflate has), only one earlier position with the same hash is tried,
  * and of the positions inside a match only the first ones are inserted into the hash table, the same number
  * of them for almost all the matches, so there is nothing to predict.
  */
template <bool quick, bool full_window, bool small_table = false>
void compressFastest(State & c, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    static constexpr UInt32 hash_order = small_table ? HashTableMatchFinder::SMALL_HASH_ORDER : HashTableMatchFinder::HASH_ORDER;

    const UInt8 * in_next = in;
    const UInt8 * const in_end = in_next + in_size;
    const UInt8 * in_cur_base = c.in_cur_base;
    /// The usual size of the window is a constant in its own instances: the loop is tight, and one more variable
    /// in it costs a few percent on x86-64, where there are fewer registers.
    const UInt32 window_size = full_window ? MATCHFINDER_WINDOW_SIZE : c.window_size;
    UInt32 max_len = MAX_MATCH_LEN;
    UInt32 nice_len = std::min(c.nice_match_length, max_len);
    UInt32 next_hash = c.next_hashes[0];
    const UInt32 max_insert_length = c.max_insert_length;
    HashTableMatchFinder & mf = *c.ht_mf;
    /// In local variables: otherwise they are loaded from the state again after every store into it.
    Sequence * const sequences = c.sequences;
    const Sequence * const sequences_end = sequences + c.seq_store_length;

    do
    {
        const UInt8 * const in_block_begin = in_next;
        const UInt8 * const in_max_block_end = chooseMaxBlockEnd(in_next, in_end, FAST_SOFT_MAX_BLOCK_LENGTH);
        Sequence * seq = sequences;
        UInt32 litrunlen = 0;

        beginSequences(c, litrunlen);

        do
        {
            const size_t remaining = in_end - in_next;

            if (remaining < MAX_MATCH_LEN) [[unlikely]]
            {
                max_len = static_cast<UInt32>(remaining);
                if (max_len < HashTableMatchFinder::REQUIRED_BYTES)
                {
                    do
                    {
                        chooseLiteral(c, *in_next, false, litrunlen);
                        ++in_next;
                        --max_len;
                    } while (max_len);
                    break;
                }
                nice_len = std::min(nice_len, max_len);
            }

            UInt32 offset = 0;
            const UInt32 length = mf.longestMatch(in_cur_base, in_next, window_size, max_len, nice_len, next_hash, offset, !quick, hash_order);
            if (length)
            {
                chooseMatch(c, length, offset, false, seq, litrunlen);
                if constexpr (quick)
                    mf.skipBytesQuick(in_cur_base, in_next + 1, in_end, length - 1, std::min(length - 1, max_insert_length), next_hash, hash_order);
                else
                    mf.skipBytes(in_cur_base, in_next + 1, in_end, length - 1, next_hash);
                in_next += length;
            }
            else
            {
                chooseLiteral(c, *in_next, false, litrunlen);
                ++in_next;
            }
        } while (in_next < in_max_block_end && seq < sequences_end);

        seq->litrunlen_and_length = litrunlen;
        finishBlock(c, os, in_block_begin, static_cast<UInt32>(in_next - in_block_begin), sequences, in_next == in_end && is_final);
    } while (in_next != in_end && !os.overflow);

    c.in_cur_base = in_cur_base;
    c.next_hashes[0] = next_hash;
}

/** The levels 2 - 4: the longest match at every position.
  *
  * With `limited_insertion` (it is not what libdeflate has), of the positions inside a match only the first
  * `max_insert_length` are inserted into the hash chains. Inserting every byte of a long match is a large part
  * of the work on highly compressible data, and the positions deep inside long matches are rarely the best candidates.
  */
template <bool limited_insertion, bool full_window, typename MatchFinder>
void compressGreedy(State & c, MatchFinder & mf, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in_next + in_size;
    const UInt8 * in_cur_base = c.in_cur_base;
    /// The usual size of the window is a constant in its own instances: the check that a position is inside
    /// the window is a branch that is mispredicted often, and it must not wait for a variable that may be on the stack.
    const UInt32 window_size = full_window ? MATCHFINDER_WINDOW_SIZE : c.window_size;
    [[maybe_unused]] const UInt32 max_insert_length = c.max_insert_length;
    UInt32 max_len = MAX_MATCH_LEN;
    UInt32 nice_len = std::min(c.nice_match_length, max_len);
    UInt32 next_hashes[2] = {c.next_hashes[0], c.next_hashes[1]};
    /// In local variables: otherwise they are loaded from the state again after every store into it.
    const UInt32 max_search_depth = c.max_search_depth;
    Sequence * const sequences = c.sequences;
    const Sequence * const sequences_end = sequences + c.seq_store_length;

    do
    {
        const UInt8 * const in_block_begin = in_next;
        const UInt8 * const in_max_block_end = chooseMaxBlockEnd(in_next, in_end, SOFT_MAX_BLOCK_LENGTH);
        Sequence * seq = sequences;
        UInt32 litrunlen = 0;

        c.split_stats.init();
        beginSequences(c, litrunlen);
        const UInt32 min_len = calculateMinMatchLen(in_next, in_max_block_end - in_next, max_search_depth);

        do
        {
            adjustMaxAndNiceLen(max_len, nice_len, in_end - in_next);

            UInt32 offset = 0;
            const UInt32 length = mf.longestMatch(in_cur_base, in_next, window_size, min_len - 1, max_len, nice_len, max_search_depth, next_hashes, offset);

            /// The offset is zero if no match is found: the length is not compared with the minimum length here,
            /// because this branch is mispredicted often, and it would wait for one more variable.
            if (offset != 0 && (length > MIN_MATCH_LEN || offset <= 4096))
            {
                chooseMatch(c, length, offset, true, seq, litrunlen);
                if constexpr (limited_insertion)
                    mf.skipBytesLimited(in_cur_base, in_next + 1, in_end, length - 1, std::min(length - 1, max_insert_length), next_hashes);
                else
                    mf.skipBytes(in_cur_base, in_next + 1, in_end, length - 1, next_hashes);
                in_next += length;
            }
            else
            {
                chooseLiteral(c, *in_next, true, litrunlen);
                ++in_next;
            }
        } while (in_next < in_max_block_end
            && seq < sequences_end
            && !c.split_stats.shouldEndBlock(in_block_begin, in_next, in_end));

        seq->litrunlen_and_length = litrunlen;
        finishBlock(c, os, in_block_begin, static_cast<UInt32>(in_next - in_block_begin), sequences, in_next == in_end && is_final);
    } while (in_next != in_end && !os.overflow);

    c.in_cur_base = in_cur_base;
    c.next_hashes[0] = next_hashes[0];
    c.next_hashes[1] = next_hashes[1];
}

/** The levels 5 - 9: before a match is taken, the next position (and, with `lazy2`, the one after it) is checked
  * for a better match; if there is one, a literal is output instead.
  */
template <bool limited_insertion, bool full_window, typename MatchFinder>
ALWAYS_INLINE void compressLazyGeneric(State & c, MatchFinder & mf, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os, bool lazy2)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in_next + in_size;
    const UInt8 * in_cur_base = c.in_cur_base;
    /// A constant in its own instances: see the greedy parser.
    const UInt32 window_size = full_window ? MATCHFINDER_WINDOW_SIZE : c.window_size;
    [[maybe_unused]] const UInt32 max_insert_length = c.max_insert_length;
    UInt32 max_len = MAX_MATCH_LEN;
    UInt32 nice_len = std::min(c.nice_match_length, max_len);
    UInt32 next_hashes[2] = {c.next_hashes[0], c.next_hashes[1]};
    /// In local variables: otherwise they are loaded from the state again after every store into it.
    const UInt32 max_search_depth = c.max_search_depth;
    Sequence * const sequences = c.sequences;
    const Sequence * const sequences_end = sequences + c.seq_store_length;

    do
    {
        const UInt8 * const in_block_begin = in_next;
        const UInt8 * const in_max_block_end = chooseMaxBlockEnd(in_next, in_end, SOFT_MAX_BLOCK_LENGTH);
        const UInt8 * next_recalc_min_len = in_next + std::min<size_t>(in_end - in_next, 10000);
        Sequence * seq = sequences;
        UInt32 litrunlen = 0;

        c.split_stats.init();
        beginSequences(c, litrunlen);
        UInt32 min_len = calculateMinMatchLen(in_next, in_max_block_end - in_next, max_search_depth);

        do
        {
            UInt32 cur_len = 0;
            UInt32 cur_offset = 0;
            UInt32 next_len = 0;
            UInt32 next_offset = 0;

            /// The minimum length of a match is corrected from time to time by the literals that are really used.
            if (in_next >= next_recalc_min_len)
            {
                min_len = recalculateMinMatchLen(c.freqs, max_search_depth);
                next_recalc_min_len += std::min<size_t>(in_end - next_recalc_min_len, in_next - in_block_begin);
            }

            adjustMaxAndNiceLen(max_len, nice_len, in_end - in_next);
            cur_len = mf.longestMatch(in_cur_base, in_next, window_size, min_len - 1, max_len, nice_len, max_search_depth, next_hashes, cur_offset);
            /// The offset is zero if no match is found (see the greedy parser).
            if (cur_offset == 0 || (cur_len == MIN_MATCH_LEN && cur_offset > 8192))
            {
                chooseLiteral(c, *in_next, true, litrunlen);
                ++in_next;
                continue;
            }
            ++in_next;

        have_cur_match:
            /// A very long match is taken at once.
            if (cur_len >= nice_len)
            {
                chooseMatch(c, cur_len, cur_offset, true, seq, litrunlen);
                if constexpr (limited_insertion)
                    mf.skipBytesLimited(in_cur_base, in_next, in_end, cur_len - 1, std::min(cur_len - 1, max_insert_length), next_hashes);
                else
                    mf.skipBytes(in_cur_base, in_next, in_end, cur_len - 1, next_hashes);
                in_next += cur_len - 1;
                continue;
            }

            /// Look for a better match at the next position, with a half of the search depth:
            /// it is more useful to search deeper for the first match.
            adjustMaxAndNiceLen(max_len, nice_len, in_end - in_next);
            next_len = mf.longestMatch(in_cur_base, in_next, window_size, cur_len - 1, max_len, nice_len, max_search_depth >> 1, next_hashes, next_offset);
            ++in_next;
            if (next_len >= cur_len
                && 4 * static_cast<Int32>(next_len - cur_len)
                    + (static_cast<Int32>(bitScanReverse(cur_offset)) - static_cast<Int32>(bitScanReverse(next_offset))) > 2)
            {
                /// The next match is better: output a literal, and that match becomes the current one.
                chooseLiteral(c, *(in_next - 2), true, litrunlen);
                cur_len = next_len;
                cur_offset = next_offset;
                goto have_cur_match;
            }

            if (lazy2)
            {
                adjustMaxAndNiceLen(max_len, nice_len, in_end - in_next);
                next_len = mf.longestMatch(in_cur_base, in_next, window_size, cur_len - 1, max_len, nice_len, max_search_depth >> 2, next_hashes, next_offset);
                ++in_next;
                if (next_len >= cur_len
                    && 4 * static_cast<Int32>(next_len - cur_len)
                        + (static_cast<Int32>(bitScanReverse(cur_offset)) - static_cast<Int32>(bitScanReverse(next_offset))) > 6)
                {
                    /// There is a much better match two positions ahead: output two literals.
                    chooseLiteral(c, *(in_next - 3), true, litrunlen);
                    chooseLiteral(c, *(in_next - 2), true, litrunlen);
                    cur_len = next_len;
                    cur_offset = next_offset;
                    goto have_cur_match;
                }

                chooseMatch(c, cur_len, cur_offset, true, seq, litrunlen);
                if (cur_len > 3)
                {
                    if constexpr (limited_insertion)
                        mf.skipBytesLimited(in_cur_base, in_next, in_end, cur_len - 3, std::min(cur_len - 3, max_insert_length), next_hashes);
                    else
                        mf.skipBytes(in_cur_base, in_next, in_end, cur_len - 3, next_hashes);
                    in_next += cur_len - 3;
                }
            }
            else
            {
                chooseMatch(c, cur_len, cur_offset, true, seq, litrunlen);
                if constexpr (limited_insertion)
                    mf.skipBytesLimited(in_cur_base, in_next, in_end, cur_len - 2, std::min(cur_len - 2, max_insert_length), next_hashes);
                else
                    mf.skipBytes(in_cur_base, in_next, in_end, cur_len - 2, next_hashes);
                in_next += cur_len - 2;
            }
        } while (in_next < in_max_block_end
            && seq < sequences_end
            && !c.split_stats.shouldEndBlock(in_block_begin, in_next, in_end));

        seq->litrunlen_and_length = litrunlen;
        finishBlock(c, os, in_block_begin, static_cast<UInt32>(in_next - in_block_begin), sequences, in_next == in_end && is_final);
    } while (in_next != in_end && !os.overflow);

    c.in_cur_base = in_cur_base;
    c.next_hashes[0] = next_hashes[0];
    c.next_hashes[1] = next_hashes[1];
}

template <bool limited_insertion, bool full_window, typename MatchFinder>
void compressLazy(State & c, MatchFinder & mf, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    compressLazyGeneric<limited_insertion, full_window>(c, mf, in, in_size, is_final, os, false);
}

template <bool limited_insertion, bool full_window, typename MatchFinder>
void compressLazy2(State & c, MatchFinder & mf, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    compressLazyGeneric<limited_insertion, full_window>(c, mf, in, in_size, is_final, os, true);
}

/// The match finder with hash chains of a compressor with a window smaller than usual:
/// it always has rows of one link (see `Compressor::create`).
ALWAYS_INLINE HashChainsMatchFinder<1> & hashChainsOfOneLink(State & c)
{
    return *static_cast<HashChainsMatchFinder<1> *>(c.hc_mf); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
}

/// Call `f` with the match finder with hash chains of the compressor.
template <typename F>
ALWAYS_INLINE void withHashChains(State & c, F && f)
{
    /// The match finder exists if the parser that uses it was chosen.
    if (c.hc_links == 4)
        f(*static_cast<HashChainsMatchFinder<4> *>(c.hc_mf)); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
    else if (c.hc_links == 2)
        f(*static_cast<HashChainsMatchFinder<2> *>(c.hc_mf)); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
    else
        f(*static_cast<HashChainsMatchFinder<1> *>(c.hc_mf)); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
}


/// --- The levels 10 - 12: near-optimal parsing ---

/// Count the frequencies of the symbols of the cheapest path.
void tallyItemList(State & c, UInt32 block_length)
{
    const UInt32 * cur_node = &c.n->items[0];
    const UInt32 * const end_node = &c.n->items[block_length];

    do
    {
        const UInt32 length = *cur_node & ITEM_LEN_MASK;
        const UInt32 offset = *cur_node >> ITEM_OFFSET_SHIFT;

        if (length == 1)
        {
            ++c.freqs.litlen[offset];
        }
        else
        {
            ++c.freqs.litlen[FIRST_LEN_SYM + slot_tables.length_slot[length]];
            ++c.freqs.offset[slot_tables.offset_slot_full[offset]];
        }
        cur_node += length;
    } while (cur_node != end_node);

    ++c.freqs.litlen[END_OF_BLOCK];
}

void chooseAllLiterals(State & c, const UInt8 * block, UInt32 block_length)
{
    memset(&c.freqs, 0, sizeof(c.freqs));
    for (UInt32 i = 0; i < block_length; ++i)
        ++c.freqs.litlen[block[i]];
    ++c.freqs.litlen[END_OF_BLOCK];

    makeHuffmanCodes(c.freqs, c.codes);
}

/// The exact size, in bits, of a block with the dynamic codes `c.codes` for the symbols counted in `c.freqs`
/// (without the three bits of the header).
UInt32 computeTrueCost(State & c)
{
    UInt32 cost = 0;

    precomputeHuffmanHeader(c);

    cost += 5 + 5 + 4 + (3 * c.precode.num_explicit_lens);
    for (UInt32 sym = 0; sym < NUM_PRECODE_SYMS; ++sym)
        cost += c.precode.freqs[sym] * (c.precode.lens[sym] + EXTRA_PRECODE_BITS[sym]);

    for (UInt32 sym = 0; sym < FIRST_LEN_SYM; ++sym)
        cost += c.freqs.litlen[sym] * c.codes.lens.litlen[sym];

    for (UInt32 sym = FIRST_LEN_SYM; sym < FIRST_LEN_SYM + NUM_LEN_SYMS; ++sym)
        cost += c.freqs.litlen[sym] * (c.codes.lens.litlen[sym] + LENGTH_EXTRA_BITS[sym - FIRST_LEN_SYM]);

    for (UInt32 sym = 0; sym < NUM_VALID_OFFSET_SYMS; ++sym)
        cost += c.freqs.offset[sym] * (c.codes.lens.offset[sym] + OFFSET_EXTRA_BITS[sym]);

    return cost;
}

/// The costs of the symbols from the lengths of their codewords.
void setCostsFromCodes(State & c, const Lens & lens)
{
    for (UInt32 i = 0; i < NUM_LITERALS; ++i)
    {
        const UInt32 bits = lens.litlen[i] ? lens.litlen[i] : LITERAL_NOSTAT_BITS;
        c.n->costs.literal[i] = bits * BIT_COST;
    }

    for (UInt32 i = MIN_MATCH_LEN; i <= MAX_MATCH_LEN; ++i)
    {
        const UInt32 length_slot = slot_tables.length_slot[i];
        const UInt32 litlen_sym = FIRST_LEN_SYM + length_slot;
        UInt32 bits = lens.litlen[litlen_sym] ? lens.litlen[litlen_sym] : LENGTH_NOSTAT_BITS;

        bits += LENGTH_EXTRA_BITS[length_slot];
        c.n->costs.length[i] = bits * BIT_COST;
    }

    for (UInt32 i = 0; i < NUM_VALID_OFFSET_SYMS; ++i)
    {
        UInt32 bits = lens.offset[i] ? lens.offset[i] : OFFSET_NOSTAT_BITS;

        bits += OFFSET_EXTRA_BITS[i];
        c.n->costs.offset_slot[i] = bits * BIT_COST;
    }
}

/// The costs of a literal and of a length symbol to begin with, by the kind of the data.
void chooseDefaultLitlenCosts(State & c, const UInt8 * block_begin, UInt32 block_length, UInt32 & lit_cost, UInt32 & len_sym_cost)
{
    UInt32 num_used_literals = 0;
    UInt32 literal_freq = block_length;
    UInt32 match_freq = 0;

    /// The number of the distinct bytes of the block, not counting the very rare ones.
    memset(c.freqs.litlen, 0, NUM_LITERALS * sizeof(c.freqs.litlen[0]));
    const UInt32 cutoff = literal_freq >> 11;
    for (UInt32 i = 0; i < block_length; ++i)
        ++c.freqs.litlen[block_begin[i]];
    for (UInt32 i = 0; i < NUM_LITERALS; ++i)
        if (c.freqs.litlen[i] > cutoff)
            ++num_used_literals;
    if (num_used_literals == 0)
        num_used_literals = 1;

    /// The shares of literals and matches are estimated from what a greedy parser would take.
    UInt32 i = chooseMinMatchLen(num_used_literals, c.max_search_depth);
    for (; i < std::size(c.n->match_len_freqs); ++i)
    {
        match_freq += c.n->match_len_freqs[i];
        literal_freq -= i * c.n->match_len_freqs[i];
    }
    if (static_cast<Int32>(literal_freq) < 0)
        literal_freq = 0;

    if (match_freq > literal_freq)
        i = 2;
    else if (match_freq * 4 > literal_freq)
        i = 1;
    else
        i = 0;

    lit_cost = default_litlen_costs.used_lits_to_lit_cost[i][num_used_literals];
    len_sym_cost = default_litlen_costs.len_sym_cost[i];
}

ALWAYS_INLINE UInt32 defaultLengthCost(UInt32 len, UInt32 len_sym_cost)
{
    return len_sym_cost + LENGTH_EXTRA_BITS[slot_tables.length_slot[len]] * BIT_COST;
}

ALWAYS_INLINE UInt32 defaultOffsetSlotCost(UInt32 slot)
{
    /// All the 30 offset symbols are assumed to be equally probable: -log2(1/30) bits.
    const UInt32 offset_sym_cost = 4 * BIT_COST + (907 * BIT_COST) / 1000;
    return offset_sym_cost + OFFSET_EXTRA_BITS[slot] * BIT_COST;
}

void setDefaultCosts(State & c, UInt32 lit_cost, UInt32 len_sym_cost)
{
    for (UInt32 & cost : c.n->costs.literal)
        cost = lit_cost;

    for (UInt32 i = MIN_MATCH_LEN; i <= MAX_MATCH_LEN; ++i)
        c.n->costs.length[i] = defaultLengthCost(i, len_sym_cost);

    for (UInt32 i = 0; i < NUM_VALID_OFFSET_SYMS; ++i)
        c.n->costs.offset_slot[i] = defaultOffsetSlotCost(i);
}

ALWAYS_INLINE void adjustCost(UInt32 & cost, UInt32 default_cost, Int32 change_amount)
{
    if (change_amount == 0)
        cost = (default_cost + 3 * cost) / 4;
    else if (change_amount == 1)
        cost = (default_cost + cost) / 2;
    else if (change_amount == 2)
        cost = (5 * default_cost + 3 * cost) / 8;
    else
        cost = (3 * default_cost + cost) / 4;
}

ALWAYS_INLINE void adjustCostsImpl(State & c, UInt32 lit_cost, UInt32 len_sym_cost, Int32 change_amount)
{
    for (UInt32 & cost : c.n->costs.literal)
        adjustCost(cost, lit_cost, change_amount);

    for (UInt32 i = MIN_MATCH_LEN; i <= MAX_MATCH_LEN; ++i)
        adjustCost(c.n->costs.length[i], defaultLengthCost(i, len_sym_cost), change_amount);

    for (UInt32 i = 0; i < NUM_VALID_OFFSET_SYMS; ++i)
        adjustCost(c.n->costs.offset_slot[i], defaultOffsetSlotCost(i), change_amount);
}

/** The costs at the beginning of a block that is not the first one: a mix of the costs of the previous block
  * and of the default costs. The more the statistics of the block differ from the previous one,
  * the more of the default costs is taken.
  */
void adjustCosts(State & c, UInt32 lit_cost, UInt32 len_sym_cost)
{
    UInt64 total_delta = 0;
    for (UInt32 i = 0; i < NUM_OBSERVATION_TYPES; ++i)
    {
        const UInt64 prev = static_cast<UInt64>(c.n->prev_observations[i]) * c.split_stats.num_observations;
        const UInt64 cur = static_cast<UInt64>(c.split_stats.observations[i]) * c.n->prev_num_observations;
        total_delta += prev > cur ? prev - cur : cur - prev;
    }
    const UInt64 cutoff = (static_cast<UInt64>(c.n->prev_num_observations) * c.split_stats.num_observations * 200) / 512;

    if (total_delta > 3 * cutoff)
        setDefaultCosts(c, lit_cost, len_sym_cost);
    else if (4 * total_delta > 9 * cutoff)
        adjustCostsImpl(c, lit_cost, len_sym_cost, 3);
    else if (2 * total_delta > 3 * cutoff)
        adjustCostsImpl(c, lit_cost, len_sym_cost, 2);
    else if (2 * total_delta > cutoff)
        adjustCostsImpl(c, lit_cost, len_sym_cost, 1);
    else
        adjustCostsImpl(c, lit_cost, len_sym_cost, 0);
}

void setInitialCosts(State & c, const UInt8 * block_begin, UInt32 block_length, bool is_first_block)
{
    UInt32 lit_cost = 0;
    UInt32 len_sym_cost = 0;

    chooseDefaultLitlenCosts(c, block_begin, block_length, lit_cost, len_sym_cost);
    if (is_first_block)
        setDefaultCosts(c, lit_cost, len_sym_cost);
    else
        adjustCosts(c, lit_cost, len_sym_cost);
}

/** For the lengths [len, max_len] of a match with the given cost of the offset, find the cheapest way to the end
  * of the block: the cost of the length plus the cost to the end from the position after the match.
  * If it is cheaper than `best_cost`, update it and `best_len`. Among equal costs, the shortest length wins,
  * and the previous best one is kept if nothing is cheaper: it is what a loop over the lengths with a strict
  * comparison does, and the vectorized loops must do the same.
  */
ALWAYS_INLINE void findBestLength(
    const UInt32 * length_costs, const UInt32 * cost_to_end, UInt32 offset_cost, UInt32 len, UInt32 max_len,
    UInt32 & best_cost, UInt32 & best_len)
{
#if CH_SIMD_ARM
    for (; len + 3 <= max_len; len += 4)
    {
        const uint32x4_t costs = vaddq_u32(vld1q_u32(length_costs + len), vld1q_u32(cost_to_end + len));
        const UInt32 min_cost = vminvq_u32(costs) + offset_cost;
        if (min_cost < best_cost)
        {
            /// The first of the four that has the minimum.
            const uint16x4_t is_min = vmovn_u32(vceqq_u32(costs, vdupq_n_u32(min_cost - offset_cost)));
            best_cost = min_cost;
            best_len = len + (static_cast<UInt32>(std::countr_zero(vget_lane_u64(vreinterpret_u64_u16(is_min), 0))) >> 4);
        }
    }
#elif defined(__x86_64__) && defined(__SSE4_1__)
    for (; len + 3 <= max_len; len += 4)
    {
        const __m128i costs = _mm_add_epi32(
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(length_costs + len)),
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(cost_to_end + len)));
        __m128i min_vec = _mm_min_epu32(costs, _mm_shuffle_epi32(costs, 0x4E));
        min_vec = _mm_min_epu32(min_vec, _mm_shuffle_epi32(min_vec, 0xB1));
        const UInt32 min_cost = static_cast<UInt32>(_mm_cvtsi128_si32(min_vec)) + offset_cost;
        if (min_cost < best_cost)
        {
            const UInt32 is_min = static_cast<UInt32>(_mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(costs, _mm_shuffle_epi32(min_vec, 0)))));
            best_cost = min_cost;
            best_len = len + static_cast<UInt32>(std::countr_zero(is_min));
        }
    }
#endif
    for (; len <= max_len; ++len)
    {
        const UInt32 cost = offset_cost + length_costs[len] + cost_to_end[len];
        if (cost < best_cost)
        {
            best_cost = cost;
            best_len = len;
        }
    }
}

/** Find the cheapest path from the beginning of the block to its end in the graph of literals and matches,
  * with the current costs of the symbols: going backwards from the end, the cost to the end and the best choice
  * are calculated for every position. `cache_ptr` points after the matches of the last position of the block.
  * Then the symbols of the path are counted and the Huffman codes for them are made.
  */
void findMinCostPath(State & c, UInt32 block_length, const Match * cache_ptr)
{
    UInt32 * const cost_to_end = c.n->cost_to_end;
    UInt32 * const items = c.n->items;
    const Costs & costs = c.n->costs;
    UInt32 cur = block_length;

    cost_to_end[cur] = 0;
    do
    {
        --cur;
        --cache_ptr;

        const UInt32 num_matches = cache_ptr->length;
        const UInt32 literal = cache_ptr->offset;

        /// A literal is always possible.
        UInt32 best_cost_to_end = costs.literal[literal] + cost_to_end[cur + 1];
        UInt32 best_item = (literal << ITEM_OFFSET_SHIFT) | 1;

        if (num_matches)
        {
            /// Every length from the minimum to the length of the longest match is considered,
            /// with the smallest offset that gives this length.
            const Match * match = cache_ptr - num_matches;
            UInt32 len = MIN_MATCH_LEN;
            do
            {
                const UInt32 offset = match->offset;
                const UInt32 offset_cost = costs.offset_slot[slot_tables.offset_slot_full[offset]];
                const UInt32 max_len = match->length;

                UInt32 best_len = 0;
                findBestLength(costs.length, cost_to_end + cur, offset_cost, len, max_len, best_cost_to_end, best_len);
                if (best_len)
                    best_item = best_len | (offset << ITEM_OFFSET_SHIFT);
                len = max_len + 1;
                ++match;
            } while (match != cache_ptr);
            cache_ptr -= num_matches;
        }
        cost_to_end[cur] = best_cost_to_end;
        items[cur] = best_item;
    } while (cur != 0);

    memset(&c.freqs, 0, sizeof(c.freqs));
    tallyItemList(c, block_length);
    makeHuffmanCodes(c.freqs, c.codes);
}

/** Choose the literals and matches of a block and write it.
  *
  * The real costs of the symbols are known only when the Huffman codes are built, and the codes depend
  * on the chosen symbols, so the cheapest path is found in several passes: the first one with the default costs
  * (mixed with the costs of the previous block), and the next ones with the costs from the codes of the previous pass.
  * Using only literals, and the best choice for the static codes, are considered as well.
  */
void optimizeAndFlushBlock(
    State & c, OutputBitstream & os, const UInt8 * block_begin, UInt32 block_length, const Match * cache_ptr,
    bool is_first_block, bool is_final_block, bool & used_only_literals)
{
    UInt32 num_passes_remaining = c.n->max_optim_passes;
    UInt32 best_true_cost = UINT32_MAX;
    UInt32 true_cost = 0;
    UInt32 static_cost = UINT32_MAX;
    Sequence only_literals_seq{};
    const Sequence * seq = nullptr;

    chooseAllLiterals(c, block_begin, block_length);
    const UInt32 only_lits_cost = computeTrueCost(c);

    /// The block ends at its length even if matches go further.
    for (UInt32 i = block_length; i <= std::min<UInt32>(block_length - 1 + MAX_MATCH_LEN, static_cast<UInt32>(std::size(c.n->cost_to_end)) - 1); ++i)
        c.n->cost_to_end[i] = 0x80000000;

    if (block_length <= c.n->max_len_to_optimize_static_block)
    {
        c.n->costs_saved = c.n->costs;

        setCostsFromCodes(c, static_codes.lens);
        findMinCostPath(c, block_length, cache_ptr);
        static_cost = c.n->cost_to_end[0] / BIT_COST;
        static_cost += 7;

        c.n->costs = c.n->costs_saved;
    }

    setInitialCosts(c, block_begin, block_length, is_first_block);

    do
    {
        findMinCostPath(c, block_length, cache_ptr);

        true_cost = computeTrueCost(c);

        /// If the cost did not improve much, more passes will not help.
        if (true_cost + c.n->min_improvement_to_continue > best_true_cost)
            break;

        best_true_cost = true_cost;
        c.n->costs_saved = c.n->costs;
        setCostsFromCodes(c, c.codes.lens);
        --num_passes_remaining;
    } while (num_passes_remaining);

    used_only_literals = false;
    if (std::min(only_lits_cost, static_cost) < best_true_cost)
    {
        if (only_lits_cost < static_cost)
        {
            chooseAllLiterals(c, block_begin, block_length);
            setCostsFromCodes(c, c.codes.lens);
            only_literals_seq.litrunlen_and_length = block_length;
            seq = &only_literals_seq;
            used_only_literals = true;
        }
        else
        {
            setCostsFromCodes(c, static_codes.lens);
            findMinCostPath(c, block_length, cache_ptr);
        }
    }
    else if (true_cost >= best_true_cost + c.n->min_bits_to_use_nonfinal_path)
    {
        /// The path of the previous pass was better: restore it.
        c.n->costs = c.n->costs_saved;
        findMinCostPath(c, block_length, cache_ptr);
        setCostsFromCodes(c, c.codes.lens);
    }

    flushBlock(c, os, block_begin, block_length, seq, is_final_block);
}

void nearOptimalInitStats(State & c)
{
    c.split_stats.init();
    memset(c.n->new_match_len_freqs, 0, sizeof(c.n->new_match_len_freqs));
    memset(c.n->match_len_freqs, 0, sizeof(c.n->match_len_freqs));
}

void nearOptimalMergeStats(State & c)
{
    c.split_stats.mergeNewObservations();
    for (UInt32 i = 0; i < std::size(c.n->match_len_freqs); ++i)
    {
        c.n->match_len_freqs[i] += c.n->new_match_len_freqs[i];
        c.n->new_match_len_freqs[i] = 0;
    }
}

void nearOptimalSaveStats(State & c)
{
    for (UInt32 i = 0; i < NUM_OBSERVATION_TYPES; ++i)
        c.n->prev_observations[i] = c.split_stats.observations[i];
    c.n->prev_num_observations = c.split_stats.num_observations;
}

void nearOptimalClearOldStats(State & c)
{
    for (UInt32 & observation : c.split_stats.observations)
        observation = 0;
    c.split_stats.num_observations = 0;
    memset(c.n->match_len_freqs, 0, sizeof(c.n->match_len_freqs));
}

void compressNearOptimal(State & c, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    const UInt8 * in_next = in;
    const UInt8 * in_block_begin = in_next;
    const UInt8 * const in_end = in_next + in_size;
    const UInt8 * in_cur_base = c.in_cur_base;
    const UInt32 window_size = c.window_size;
    const UInt8 * in_next_slide = in_next + std::min<size_t>(in_end - in_next, MATCHFINDER_WINDOW_SIZE - (in_next - in_cur_base));
    UInt32 max_len = MAX_MATCH_LEN;
    UInt32 nice_len = std::min(c.nice_match_length, max_len);
    Match * cache_ptr = c.n->match_cache;
    UInt32 next_hashes[2] = {c.next_hashes[0], c.next_hashes[1]};
    bool prev_block_used_only_literals = false;
    BinaryTreesMatchFinder & mf = c.n->bt_mf;

    /** If more data follows this part, the positions that have less than `nice_len` bytes after them in this part
      * are not inserted into the trees, and they have no matches. The order of the nodes of a tree is defined
      * by the first `nice_len` bytes at their positions, and the search relies on it: it does not compare
      * the bytes that must be equal according to the order. A position that is inserted by a shorter prefix
      * can be in a wrong subtree for the searches from the next part, which see more bytes of it,
      * and they would find matches that are not matches.
      */
    const UInt8 * const in_insert_end = c.more_data_follows ? in_end - std::min<size_t>(in_size, nice_len - 1) : in_end;

    nearOptimalInitStats(c);

    do
    {
        const UInt8 * const in_max_block_end = chooseMaxBlockEnd(in_block_begin, in_end, SOFT_MAX_BLOCK_LENGTH);
        const UInt8 * prev_end_block_check = nullptr;
        bool change_detected = false;
        const UInt8 * next_observation = in_next;
        UInt32 min_len = 0;

        /// The minimum length of a match is used only for the statistics that are gathered while finding matches:
        /// the parser itself compares the costs. If the previous block was written with literals only,
        /// only literals are counted.
        if (prev_block_used_only_literals)
            min_len = MAX_MATCH_LEN + 1;
        else
            min_len = calculateMinMatchLen(in_block_begin, in_max_block_end - in_block_begin, c.max_search_depth);

        /// Find the matches until the block ends: by its length, by the number of matches, or by the statistics.
        while (true)
        {
            size_t remaining = in_end - in_next;

            if (in_next == in_next_slide)
            {
                mf.slideWindow();
                in_cur_base = in_next;
                in_next_slide = in_next + std::min<size_t>(remaining, MATCHFINDER_WINDOW_SIZE);
            }

            Match * const matches = cache_ptr;
            UInt32 best_len = 0;
            adjustMaxAndNiceLen(max_len, nice_len, remaining);
            if (max_len >= BinaryTreesMatchFinder::REQUIRED_BYTES && in_next < in_insert_end) [[likely]]
            {
                cache_ptr = mf.getMatches(in_cur_base, in_next - in_cur_base, window_size, max_len, nice_len, c.max_search_depth, next_hashes, matches);
                if (cache_ptr > matches)
                    best_len = cache_ptr[-1].length;
            }

            if (in_next >= next_observation)
            {
                if (best_len >= min_len)
                {
                    c.split_stats.observeMatch(best_len);
                    next_observation = in_next + best_len;
                    ++c.n->new_match_len_freqs[best_len];
                }
                else
                {
                    c.split_stats.observeLiteral(*in_next);
                    next_observation = in_next + 1;
                }
            }

            cache_ptr->length = static_cast<UInt16>(cache_ptr - matches);
            cache_ptr->offset = *in_next;
            ++in_next;
            ++cache_ptr;

            /// After a very long match, the matches of the positions that it covers are not searched for:
            /// otherwise, highly redundant data would have too many of them.
            if (best_len >= MIN_MATCH_LEN && best_len >= nice_len)
            {
                --best_len;
                do
                {
                    remaining = in_end - in_next;
                    if (in_next == in_next_slide)
                    {
                        mf.slideWindow();
                        in_cur_base = in_next;
                        in_next_slide = in_next + std::min<size_t>(remaining, MATCHFINDER_WINDOW_SIZE);
                    }
                    adjustMaxAndNiceLen(max_len, nice_len, remaining);
                    if (max_len >= BinaryTreesMatchFinder::REQUIRED_BYTES && in_next < in_insert_end)
                        mf.skipByte(in_cur_base, in_next - in_cur_base, window_size, nice_len, c.max_search_depth, next_hashes);

                    cache_ptr->length = 0;
                    cache_ptr->offset = *in_next;
                    ++in_next;
                    ++cache_ptr;
                    --best_len;
                } while (best_len);
            }

            if (in_next >= in_max_block_end)
                break;
            if (cache_ptr >= &c.n->match_cache[MATCH_CACHE_LENGTH])
                break;
            if (!c.split_stats.readyToCheckBlock(in_block_begin, in_next, in_end))
                continue;
            if (c.split_stats.doEndBlockCheck(static_cast<UInt32>(in_next - in_block_begin)))
            {
                change_detected = true;
                break;
            }
            nearOptimalMergeStats(c);
            prev_end_block_check = in_next;
        }

        if (change_detected && prev_end_block_check != nullptr)
        {
            /** The block ends because the recent data differs from the rest of it. So the block is ended before
              * that data, at the place of the previous check, and what was done after it (the matches and the statistics)
              * is kept for the next block.
              */
            Match * const orig_cache_ptr = cache_ptr;
            const UInt8 * const in_block_end = prev_end_block_check;
            const UInt32 block_length = static_cast<UInt32>(in_block_end - in_block_begin);
            const bool is_first = in_block_begin == in;
            UInt32 num_bytes_to_rewind = static_cast<UInt32>(in_next - in_block_end);

            do
            {
                --cache_ptr;
                cache_ptr -= cache_ptr->length;
                --num_bytes_to_rewind;
            } while (num_bytes_to_rewind);
            const size_t cache_len_rewound = orig_cache_ptr - cache_ptr;

            optimizeAndFlushBlock(c, os, in_block_begin, block_length, cache_ptr, is_first, false, prev_block_used_only_literals);
            memmove(c.n->match_cache, cache_ptr, cache_len_rewound * sizeof(*cache_ptr));
            cache_ptr = &c.n->match_cache[cache_len_rewound];
            nearOptimalSaveStats(c);
            nearOptimalClearOldStats(c);
            in_block_begin = in_block_end;
        }
        else
        {
            const UInt32 block_length = static_cast<UInt32>(in_next - in_block_begin);
            const bool is_first = in_block_begin == in;
            const bool is_final_block = in_next == in_end && is_final;

            nearOptimalMergeStats(c);
            optimizeAndFlushBlock(c, os, in_block_begin, block_length, cache_ptr, is_first, is_final_block, prev_block_used_only_literals);
            cache_ptr = &c.n->match_cache[0];
            nearOptimalSaveStats(c);
            nearOptimalInitStats(c);
            in_block_begin = in_next;
        }
    } while (in_next != in_end && !os.overflow);

    c.in_cur_base = in_cur_base;
    c.next_hashes[0] = next_hashes[0];
    c.next_hashes[1] = next_hashes[1];
}

#undef ADD_BITS
#undef FLUSH_BITS
#undef WRITE_MATCH
#undef ADD_LITERAL


/// The strategy without matches: the bytes are only encoded with a Huffman code.
void compressHuffmanOnly(State & c, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in + in_size;
    do
    {
        const UInt32 block_length = static_cast<UInt32>(chooseMaxBlockEnd(in_next, in_end, SOFT_MAX_BLOCK_LENGTH) - in_next);

        memset(&c.freqs, 0, sizeof(c.freqs));
        for (UInt32 i = 0; i < block_length; ++i)
            ++c.freqs.litlen[in_next[i]];

        Sequence seq{};
        seq.litrunlen_and_length = block_length;
        finishBlock(c, os, in_next, block_length, &seq, in_next + block_length == in_end && is_final);
        in_next += block_length;
    } while (in_next != in_end && !os.overflow);
}

/// The strategy with the matches of the offset 1 only: runs of equal bytes.
void compressRunLength(State & c, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in + in_size;
    /// The byte before the first one is known if the stream continues or has a dictionary.
    const bool has_previous_byte = c.stream_continues;

    do
    {
        const UInt8 * const in_block_begin = in_next;
        const UInt8 * const in_max_block_end = chooseMaxBlockEnd(in_next, in_end, SOFT_MAX_BLOCK_LENGTH);
        Sequence * seq = c.sequences;
        UInt32 litrunlen = 0;

        beginSequences(c, litrunlen);

        do
        {
            UInt32 length = 0;
            if (in_next != in || has_previous_byte)
            {
                const UInt8 previous = in_next[-1];
                const UInt32 max_len = static_cast<UInt32>(std::min<size_t>(in_end - in_next, MAX_MATCH_LEN));
                while (length < max_len && in_next[length] == previous)
                    ++length;
            }

            if (length >= MIN_MATCH_LEN)
            {
                chooseMatch(c, length, 1, false, seq, litrunlen);
                in_next += length;
            }
            else
            {
                chooseLiteral(c, *in_next, false, litrunlen);
                ++in_next;
            }
        } while (in_next < in_max_block_end && seq < &c.sequences[c.seq_store_length]);

        seq->litrunlen_and_length = litrunlen;
        finishBlock(c, os, in_block_begin, static_cast<UInt32>(in_next - in_block_begin), c.sequences, in_next == in_end && is_final);
    } while (in_next != in_end && !os.overflow);
}

/// Prepare the match finder for the next part of the data, and run the parser.
void runParser(State & c, const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    using Parser = State::Parser;

    if (c.strategy == CompressionStrategy::HuffmanOnly)
    {
        compressHuffmanOnly(c, in, in_size, is_final, os);
        return;
    }
    if (c.strategy == CompressionStrategy::RunLength)
    {
        compressRunLength(c, in, in_size, is_final, os);
        return;
    }

    /// A short stream that is given at once, in the quick mode with the usual window: see `SMALL_HASH_ORDER`.
    const bool small_table = c.parser == Parser::Fastest && c.max_search_depth == 1 && !c.stream_continues && is_final
        && in_size <= HashTableMatchFinder::SMALL_STREAM_SIZE && c.window_size == MATCHFINDER_WINDOW_SIZE;

    if (!c.stream_continues)
    {
        if (small_table)
            c.ht_mf->initSmall();
        else if (c.parser == Parser::Fastest)
            c.ht_mf->init();
        else if (c.parser == Parser::NearOptimal)
            c.n->bt_mf.init();
        else
            withHashChains(c, [](auto & mf) { mf.init(); });

        c.in_cur_base = in;
        c.next_hashes[0] = 0;
        c.next_hashes[1] = 0;
    }
    else
    {
        /// The previous part might have ended without moving the base: the last few positions of it
        /// are not inserted into the match finder.
        while (static_cast<size_t>(in - c.in_cur_base) >= MATCHFINDER_WINDOW_SIZE)
        {
            if (c.parser == Parser::Fastest)
                c.ht_mf->slideWindow();
            else if (c.parser == Parser::NearOptimal)
                c.n->bt_mf.slideWindow();
            else
                withHashChains(c, [](auto & mf) { mf.slideWindow(); });
            c.in_cur_base += MATCHFINDER_WINDOW_SIZE;
        }

        /// The hashes of the first position were not calculated with the previous part.
        if (in_size >= 4)
        {
            const UInt32 seq = loadLE32(in);
            if (c.parser == Parser::Fastest)
            {
                c.next_hashes[0] = hashBytes(seq, HashTableMatchFinder::HASH_ORDER);
            }
            else if (c.parser == Parser::NearOptimal)
            {
                c.next_hashes[0] = hashBytes(seq & 0xFFFFFF, BinaryTreesMatchFinder::HASH3_ORDER);
                c.next_hashes[1] = hashBytes(seq, BinaryTreesMatchFinder::HASH4_ORDER);
            }
            else
            {
                c.next_hashes[0] = hashBytes(seq & 0xFFFFFF, HashChainsMatchFinder<1>::HASH3_ORDER);
                c.next_hashes[1] = hashBytes(seq, HashChainsMatchFinder<1>::HASH4_ORDER);
            }
        }
    }

    /// The variants with a limit of the insertions are separate instances of the parsers, so the ones
    /// that give the output of libdeflate have nothing extra to do.
    const bool limited_insertion = c.max_insert_length < MAX_MATCH_LEN;
    /// So are the variants for the usual size of the window, where it is a constant.
    const bool full_window = c.window_size == MATCHFINDER_WINDOW_SIZE;

    switch (c.parser)
    {
        case Parser::None:
            break;
        case Parser::Fastest:
            if (c.max_search_depth == 1)
            {
                if (small_table)
                    compressFastest<true, true, true>(c, in, in_size, is_final, os);
                else if (c.window_size == MATCHFINDER_WINDOW_SIZE)
                    compressFastest<true, true>(c, in, in_size, is_final, os);
                else
                    compressFastest<true, false>(c, in, in_size, is_final, os);
            }
            else
            {
                if (c.window_size == MATCHFINDER_WINDOW_SIZE)
                    compressFastest<false, true>(c, in, in_size, is_final, os);
                else
                    compressFastest<false, false>(c, in, in_size, is_final, os);
            }
            break;
        case Parser::Greedy:
            if (!full_window && limited_insertion)
                compressGreedy<true, false>(c, hashChainsOfOneLink(c), in, in_size, is_final, os);
            else if (!full_window)
                compressGreedy<false, false>(c, hashChainsOfOneLink(c), in, in_size, is_final, os);
            else if (limited_insertion)
                withHashChains(c, [&](auto & mf) { compressGreedy<true, true>(c, mf, in, in_size, is_final, os); });
            else
                withHashChains(c, [&](auto & mf) { compressGreedy<false, true>(c, mf, in, in_size, is_final, os); });
            break;
        case Parser::Lazy:
            if (!full_window && limited_insertion)
                compressLazy<true, false>(c, hashChainsOfOneLink(c), in, in_size, is_final, os);
            else if (!full_window)
                compressLazy<false, false>(c, hashChainsOfOneLink(c), in, in_size, is_final, os);
            else if (limited_insertion)
                withHashChains(c, [&](auto & mf) { compressLazy<true, true>(c, mf, in, in_size, is_final, os); });
            else
                withHashChains(c, [&](auto & mf) { compressLazy<false, true>(c, mf, in, in_size, is_final, os); });
            break;
        case Parser::Lazy2:
            if (!full_window && limited_insertion)
                compressLazy2<true, false>(c, hashChainsOfOneLink(c), in, in_size, is_final, os);
            else if (!full_window)
                compressLazy2<false, false>(c, hashChainsOfOneLink(c), in, in_size, is_final, os);
            else if (limited_insertion)
                withHashChains(c, [&](auto & mf) { compressLazy2<true, true>(c, mf, in, in_size, is_final, os); });
            else
                withHashChains(c, [&](auto & mf) { compressLazy2<false, true>(c, mf, in, in_size, is_final, os); });
            break;
        case Parser::NearOptimal:
            compressNearOptimal(c, in, in_size, is_final, os);
            break;
    }
}

/// Write bits when there may be no room in the output.
bool writeBitsChecked(OutputBitstream & os, UInt64 bits, UInt32 count)
{
    os.bitbuf |= bits << os.bitcount;
    os.bitcount += count;
    while (os.bitcount >= 8)
    {
        if (os.next == os.end)
        {
            os.overflow = true;
            return false;
        }
        *os.next = static_cast<UInt8>(os.bitbuf);
        ++os.next;
        os.bitbuf >>= 8;
        os.bitcount -= 8;
    }
    return true;
}

/// Pad the output with zero bits to a byte boundary.
bool alignToByte(OutputBitstream & os)
{
    if (os.bitcount == 0)
        return true;
    return writeBitsChecked(os, 0, 8 - os.bitcount);
}

/// Uncompressed blocks starting at any bit position.
void writeStoredBlocks(const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    const UInt8 * in_next = in;
    const UInt8 * const in_end = in + in_size;
    do
    {
        size_t len = in_end - in_next;
        bool bfinal = is_final;
        if (len > MAX_STORED_BLOCK_SIZE)
        {
            len = MAX_STORED_BLOCK_SIZE;
            bfinal = false;
        }

        if (!writeBitsChecked(os, bfinal, 3) || !alignToByte(os))
            return;
        if (static_cast<size_t>(os.end - os.next) < 4 + len)
        {
            os.overflow = true;
            return;
        }
        storeLE16(os.next, static_cast<UInt16>(len));
        storeLE16(os.next + 2, static_cast<UInt16>(~len));
        os.next += 4;
        if (len)
            memcpy(os.next, in_next, len);
        os.next += len;
        in_next += len;
    } while (in_next != in_end);
}

void * defaultAllocate(void *, size_t size, bool zeroed)
{
    return zeroed ? calloc(size, 1) : malloc(size); /// NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc)
}

void defaultFree(void *, void * ptr, size_t)
{
    free(ptr); /// NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc)
}

constexpr size_t alignUp(size_t size, size_t alignment)
{
    return (size + alignment - 1) / alignment * alignment;
}

/// The parameters of the levels are the ones of libdeflate.
struct LevelParameters
{
    /// At the level 1 it is the number of the positions of a bucket of the hash table that are used: 0 means two.
    UInt32 max_search_depth;
    UInt32 nice_match_length;
    UInt32 max_optim_passes;
    UInt32 min_improvement;
    UInt32 max_len_to_optimize_static_block;
};

constexpr LevelParameters level_parameters[Compressor::MAX_LEVEL + 1] =
{
    {0, 0, 0, 0, 0},
    {0, 32, 0, 0, 0},
    {6, 10, 0, 0, 0},
    {12, 14, 0, 0, 0},
    {16, 30, 0, 0, 0},
    {16, 30, 0, 0, 0},
    {35, 65, 0, 0, 0},
    {100, 130, 0, 0, 0},
    {300, MAX_MATCH_LEN, 0, 0, 0},
    {600, MAX_MATCH_LEN, 0, 0, 0},
    {35, 75, 2, 32, 0},
    {100, 150, 4, 16, 1000},
    {300, MAX_MATCH_LEN, 10, 1, 10000},
};

}


Compressor::Compressor(int level, const CodecMemory & memory_functions)
{
    CompressorOptions options;
    options.level = level;
    options.memory_functions = memory_functions;
    create(options);
}

Compressor::Compressor(const CompressorOptions & options)
{
    create(options);
}

void Compressor::create(const CompressorOptions & options)
{
    using Parser = State::Parser;

    memory = options.memory_functions;
    const int level = options.level;

    if (!memory.allocate || !memory.free)
    {
        memory.allocate = defaultAllocate;
        memory.free = defaultFree;
    }

    if (level < MIN_LEVEL || level > MAX_LEVEL || options.window_size < 256 || options.window_size > MAX_MATCH_OFFSET)
        return;

    Parser parser = Parser::None;
    if (level == 0)
        parser = Parser::None;
    else if (level == 1)
        parser = Parser::Fastest;
    else if (level <= 4)
        parser = Parser::Greedy;
    else if (level <= 7)
        parser = Parser::Lazy;
    else if (level <= 9)
        parser = Parser::Lazy2;
    else
        parser = Parser::NearOptimal;

    /// The effective depth of the search. The parsers that look ahead search the next positions with a half
    /// and with a quarter of it, which must not become zero.
    UInt32 max_search_depth = options.max_search_depth ? options.max_search_depth : level_parameters[level].max_search_depth;
    if (parser == Parser::Lazy)
        max_search_depth = std::max<UInt32>(max_search_depth, 2);
    else if (parser == Parser::Lazy2)
        max_search_depth = std::max<UInt32>(max_search_depth, 4);

    /** How many links a row of the hash chains has: more of them for a deeper search. Where it pays off depends
      * on the CPU: on x86-64 (measured on Sapphire Rapids, which executes these loops at close to its full width)
      * the longer rows cost more than they save up to a larger depth than on AArch64 (measured on Neoverse V2).
      * The greedy parser inserts most of the positions without a search, which is cheaper with short rows,
      * so it needs a larger depth for the longer ones. The thresholds are chosen by the elapsed time on 13 kinds
      * of data, by the kind where a wider row helps the least rather than by the average.
      * The output does not depend on it.
      */
    /// A window smaller than usual is rare: it always has rows of one link, to have fewer instances of the parsers.
    const bool short_rows = options.window_size != MATCHFINDER_WINDOW_SIZE;
#if defined(__x86_64__)
    const UInt32 min_depth_for_two_links = parser == Parser::Greedy ? 20 : 16;
    const UInt32 hc_links = (short_rows || max_search_depth < min_depth_for_two_links) ? 1 : (max_search_depth < 40 ? 2 : 4);
#else
    const UInt32 hc_links = (short_rows || max_search_depth < 16) ? 1 : 4;
#endif

    /// The strategies without a search for matches need no match finder.
    const bool needs_match_finder = options.strategy == CompressionStrategy::Default || options.strategy == CompressionStrategy::FixedCodes;
    const bool needs_sequences = options.strategy != CompressionStrategy::HuffmanOnly;

    /// The number of matches of a block is limited by the size of the store of sequences;
    /// it can be smaller if the parts of the data are known to be small.
    UInt32 seq_store_length = parser == Parser::Fastest ? FAST_SEQ_STORE_LENGTH : SEQ_STORE_LENGTH;
    if (options.max_part_size)
        seq_store_length = static_cast<UInt32>(std::min<size_t>(seq_store_length, options.max_part_size / MIN_MATCH_LEN + 1));

    /// One block of memory: the state, then the data of the parser. The pointer to the block is kept before the state.
    const size_t state_size = alignUp(sizeof(State), MATCHFINDER_ALIGNMENT);
    size_t match_finder_size = 0;
    size_t sequences_size = 0;
    switch (parser)
    {
        case Parser::None:
            break;
        case Parser::Fastest:
            match_finder_size = alignUp(sizeof(HashTableMatchFinder), MATCHFINDER_ALIGNMENT);
            sequences_size = sizeof(Sequence) * (seq_store_length + 1);
            break;
        case Parser::Greedy:
        case Parser::Lazy:
        case Parser::Lazy2:
            match_finder_size = alignUp(hc_links == 4 ? sizeof(HashChainsMatchFinder<4>) : (hc_links == 2 ? sizeof(HashChainsMatchFinder<2>) : sizeof(HashChainsMatchFinder<1>)), MATCHFINDER_ALIGNMENT);
            sequences_size = sizeof(Sequence) * (seq_store_length + 1);
            break;
        case Parser::NearOptimal:
            match_finder_size = alignUp(sizeof(NearOptimalData), MATCHFINDER_ALIGNMENT);
            if (!needs_match_finder)
                sequences_size = sizeof(Sequence) * (seq_store_length + 1);
            break;
    }
    if (!needs_match_finder)
        match_finder_size = 0;
    if (!needs_sequences)
        sequences_size = 0;

    const size_t total_size = state_size + match_finder_size + sequences_size + MATCHFINDER_ALIGNMENT + sizeof(void *);
    void * const block = memory.allocate(memory.opaque, total_size, /* zeroed= */ false);
    if (!block)
        return;

    char * const aligned = reinterpret_cast<char *>(alignUp(reinterpret_cast<size_t>(block) + sizeof(void *), MATCHFINDER_ALIGNMENT));
    memcpy(aligned - sizeof(void *), &block, sizeof(void *));

    state = reinterpret_cast<State *>(aligned);
    State & c = *state;

    c.allocated_size = total_size;
    c.level = level;
    c.parser = parser;
    c.strategy = options.strategy;
    c.window_size = options.window_size;
    c.seq_store_length = seq_store_length;
    c.max_passthrough_size = level == 0 ? SIZE_MAX : 55 - (level * 4);
    c.max_search_depth = 0;
    c.nice_match_length = 0;
    c.in_cur_base = nullptr;
    c.next_hashes[0] = 0;
    c.next_hashes[1] = 0;
    c.stream_continues = false;
    c.more_data_follows = false;
    c.ht_mf = nullptr;
    c.hc_mf = nullptr;
    c.hc_links = hc_links;
    c.sequences = nullptr;
    c.n = nullptr;

    char * const parser_data = aligned + state_size;
    if (sequences_size)
        c.sequences = reinterpret_cast<Sequence *>(parser_data + match_finder_size);
    if (match_finder_size)
    {
        if (parser == Parser::Fastest)
            c.ht_mf = reinterpret_cast<HashTableMatchFinder *>(parser_data);
        else if (parser == Parser::NearOptimal)
            c.n = reinterpret_cast<NearOptimalData *>(parser_data);
        else
            c.hc_mf = parser_data;
    }

    c.max_search_depth = max_search_depth;
    c.nice_match_length = level_parameters[level].nice_match_length;
    c.max_insert_length = options.max_insert_length ? std::min<UInt32>(options.max_insert_length, MAX_MATCH_LEN) : MAX_MATCH_LEN;
    if (options.nice_match_length)
        c.nice_match_length = std::clamp<UInt32>(options.nice_match_length, MIN_MATCH_LEN, MAX_MATCH_LEN);
    if (c.n)
    {
        c.n->max_optim_passes = level_parameters[level].max_optim_passes;
        c.n->min_improvement_to_continue = level_parameters[level].min_improvement;
        c.n->min_bits_to_use_nonfinal_path = level_parameters[level].min_improvement;
        c.n->max_len_to_optimize_static_block = level_parameters[level].max_len_to_optimize_static_block;
    }
}

Compressor::~Compressor()
{
    if (state)
    {
        void * block = nullptr;
        memcpy(&block, reinterpret_cast<char *>(state) - sizeof(void *), sizeof(void *));
        memory.free(memory.opaque, block, state->allocated_size);
    }
}

Compressor::Compressor(Compressor && other) noexcept
    : state(std::exchange(other.state, nullptr))
    , memory(other.memory)
{
}

Compressor & Compressor::operator=(Compressor && other) noexcept
{
    std::swap(state, other.state);
    std::swap(memory, other.memory);
    return *this;
}

int Compressor::getLevel() const
{
    return state->level;
}

size_t Compressor::compress(const void * in, size_t in_size, void * out, size_t out_capacity)
{
    State & c = *state;
    const UInt8 * const in_bytes = static_cast<const UInt8 *>(in);
    UInt8 * const out_bytes = static_cast<UInt8 *>(out);

    /// A very short input is not worth compressing.
    if (in_size <= c.max_passthrough_size) [[unlikely]]
        return compressNone(in_bytes, in_size, out_bytes, out_capacity, true);

    OutputBitstream os;
    os.next = out_bytes;
    os.end = out_bytes + out_capacity;

    c.stream_continues = false;
    c.more_data_follows = false;
    runParser(c, in_bytes, in_size, true, os);

    if (os.overflow)
        return 0;

    /// The last bits. There is room for them: the last block would not be written otherwise.
    if (os.bitcount)
    {
        *os.next = static_cast<UInt8>(os.bitbuf);
        ++os.next;
    }

    return os.next - out_bytes;
}

size_t Compressor::compressChunk(const void * in, size_t in_size, void * out, size_t out_capacity)
{
    State & c = *state;
    const UInt8 * const in_bytes = static_cast<const UInt8 *>(in);
    UInt8 * const out_bytes = static_cast<UInt8 *>(out);

    OutputBitstream os;
    os.next = out_bytes;
    os.end = out_bytes + out_capacity;

    if (in_size > c.max_passthrough_size && c.parser != State::Parser::None)
    {
        c.stream_continues = false;
        c.more_data_follows = false;
        runParser(c, in_bytes, in_size, false, os);
        if (os.overflow)
            return 0;

        /// An empty uncompressed block: it aligns the output to a byte boundary (the "sync flush" of zlib).
        if (!writeBitsChecked(os, 0, 3) || !alignToByte(os) || os.end - os.next < 4)
            return 0;
        storeLE32(os.next, 0xFFFF0000);
        os.next += 4;
    }
    else
    {
        const UInt8 * in_next = in_bytes;
        const UInt8 * const in_end = in_bytes + in_size;
        do
        {
            const size_t len = std::min<size_t>(in_end - in_next, MAX_STORED_BLOCK_SIZE);
            if (static_cast<size_t>(os.end - os.next) < 5 + len)
                return 0;
            *os.next = 0;
            ++os.next;
            storeLE16(os.next, static_cast<UInt16>(len));
            storeLE16(os.next + 2, static_cast<UInt16>(~len));
            os.next += 4;
            if (len)
                memcpy(os.next, in_next, len);
            os.next += len;
            in_next += len;
        } while (in_next < in_end);
    }

    return os.next - out_bytes;
}

CompressorOptions Compressor::optionsForZlibLevel(int zlib_level, const CodecMemory & memory_functions)
{
    struct Parameters
    {
        /// It selects the algorithm: 1 - a hash table (with a depth of 1, its quick mode); 3 and 4 - hash chains,
        /// the longest match; 5 and 6 - also looks at the match at the next position; 8 - at the next two positions.
        int level;
        UInt32 max_search_depth;
        UInt32 nice_match_length;
        UInt32 max_insert_length;
    };

    /** Chosen by measurements on Sapphire Rapids (x86-64) and Neoverse V2 (AArch64) with ten kinds of data, against
      * the same level of zlib-ng: the fastest parameters with which the result is not larger, or, where a tie in size
      * means being slower on some kind of data on one of the CPUs (the levels 5 and 6), larger by at most 0.4%.
      * What limits the speed is highly compressible data (logs): a large part of the work there is to remember
      * every position of the long matches, hence the limits of the insertions at the levels 3 - 6.
      */
    static constexpr Parameters parameters[] =
    {
        {0, 0, 0, 0},
        {1, 1, 0, 2},
        {1, 0, 0, 0},
        {3, 7, 16, 32},
        {4, 28, 30, 80},
        {5, 28, 50, 128},
        {6, 50, 65, 160},
        {8, 80, 130, 0},
        {8, 160, 200, 0},
        {8, 180, 258, 0},
    };

    const Parameters & p = parameters[std::clamp(zlib_level, 0, 9)];

    CompressorOptions options;
    options.level = p.level;
    options.max_search_depth = p.max_search_depth;
    options.nice_match_length = p.nice_match_length;
    options.max_insert_length = p.max_insert_length;
    options.memory_functions = memory_functions;
    return options;
}

size_t Compressor::compressBound(size_t in_size)
{
    /** A compressed block is never used when an uncompressed one is smaller, so the worst case is when all the blocks
      * are uncompressed, and the blocks are not shorter than the minimum length, except for the last one.
      * An uncompressed block has 5 bytes of a header.
      */
    const size_t max_blocks = std::max<size_t>((in_size + MIN_BLOCK_LENGTH - 1) / MIN_BLOCK_LENGTH, 1);
    return 5 * max_blocks + in_size;
}

size_t Compressor::compressChunkBound(size_t in_size)
{
    /// Plus the empty block at the end.
    return compressBound(in_size) + 5;
}

size_t Compressor::compressBlocksBound(size_t in_size)
{
    /// Plus the bits that remained from the previous part, and an empty final block if the part is empty.
    return compressBound(in_size) + 8;
}

void Compressor::resetStream()
{
    state->stream_continues = false;
}

void Compressor::compressBlocks(const UInt8 * in, size_t in_size, bool is_final, OutputBitstream & os)
{
    State & c = *state;

    if (in_size == 0)
    {
        /// An empty block with the static codes: three bits of the header and the symbol of the end of a block.
        if (is_final)
            writeBitsChecked(os, 1 | (BLOCKTYPE_STATIC_HUFFMAN << 1), 3 + 7);
        return;
    }

    if (c.parser == State::Parser::None)
    {
        writeStoredBlocks(in, in_size, is_final, os);
        return;
    }

    c.more_data_follows = !is_final;
    runParser(c, in, in_size, is_final, os);
    c.stream_continues = true;
}

void Compressor::moveData(size_t distance)
{
    if (state->in_cur_base)
        state->in_cur_base -= distance;
}

void Compressor::resetStreamWithDictionary(const UInt8 * dictionary, size_t size)
{
    using Parser = State::Parser;
    State & c = *state;

    c.stream_continues = false;
    if (size == 0)
        return;

    /// The stream continues after the dictionary. Its positions are inserted into the match finder,
    /// except for the last ones that have not enough bytes after them.
    c.stream_continues = true;
    c.in_cur_base = dictionary;
    c.next_hashes[0] = 0;
    c.next_hashes[1] = 0;

    const bool has_match_finder = c.ht_mf || c.hc_mf || c.n;
    if (!has_match_finder || size < 6)
    {
        if (c.ht_mf)
            c.ht_mf->init();
        else if (c.n)
            c.n->bt_mf.init();
        else if (c.hc_mf)
            withHashChains(c, [](auto & mf) { mf.init(); });
        return;
    }

    const UInt8 * const dictionary_end = dictionary + size;
    const UInt32 seq = loadLE32(dictionary);
    const UInt32 count = static_cast<UInt32>(size - 5);

    if (c.parser == Parser::Fastest)
    {
        c.ht_mf->init(); /// NOLINT(clang-analyzer-core.CallAndMessage)
        c.next_hashes[0] = hashBytes(seq, HashTableMatchFinder::HASH_ORDER);
        c.ht_mf->skipBytes(c.in_cur_base, dictionary, dictionary_end, count, c.next_hashes[0]);
    }
    else if (c.parser == Parser::NearOptimal)
    {
        c.n->bt_mf.init();
        c.next_hashes[0] = hashBytes(seq & 0xFFFFFF, BinaryTreesMatchFinder::HASH3_ORDER);
        c.next_hashes[1] = hashBytes(seq, BinaryTreesMatchFinder::HASH4_ORDER);
        /// Only the positions that have `nice_len` bytes after them: see the comment in `compressNearOptimal`.
        const UInt32 nice_len = std::min(c.nice_match_length, MAX_MATCH_LEN);
        const UInt32 insert_count = size >= nice_len ? std::min(count, static_cast<UInt32>(size - nice_len + 1)) : 0;
        for (UInt32 pos = 0; pos < insert_count; ++pos)
            c.n->bt_mf.skipByte(dictionary, pos, c.window_size, nice_len, c.max_search_depth, c.next_hashes);
    }
    else
    {
        withHashChains(c, [&](auto & mf)
        {
            mf.init();
            c.next_hashes[0] = hashBytes(seq & 0xFFFFFF, HashChainsMatchFinder<1>::HASH3_ORDER);
            c.next_hashes[1] = hashBytes(seq, HashChainsMatchFinder<1>::HASH4_ORDER);
            mf.skipBytes(c.in_cur_base, dictionary, dictionary_end, count, c.next_hashes);
        });
    }
}

}
