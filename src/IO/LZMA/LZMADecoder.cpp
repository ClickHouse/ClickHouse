#include <IO/LZMA/LZMADecoder.h>

#include <base/sanitizer_defs.h>
#include <base/simd.h>

#include <algorithm>
#include <cstring>

/// The shuffle reads the bytes that are not written yet and discards them, which MemorySanitizer cannot always see.
#if defined(__SSSE3__) && !defined(MEMORY_SANITIZER)
#    define LZMA_PATTERN_SHUFFLE_X86 1
#    include <tmmintrin.h>
#elif CH_SIMD_ARM && !defined(MEMORY_SANITIZER)
#    define LZMA_PATTERN_SHUFFLE_ARM 1
#    include <arm_neon.h>
#endif

/// A step of a bit tree is written in assembly for x86-64, see `decodeBitTreeStep`.
/// MemorySanitizer does not see what the assembly does.
#if defined(__x86_64__) && !defined(MEMORY_SANITIZER)
#    define LZMA_BIT_TREE_STEP_X86 1
#endif


namespace DB::LZMA
{

namespace
{

/// The fast path can write a whole match and then up to this number of bytes more.
constexpr size_t COPY_OVERSHOOT = 32;
constexpr size_t FAST_OUTPUT_MARGIN = MATCH_LEN_MAX + COPY_OVERSHOOT;

/// The buffer of the dictionary is larger than the dictionary by this number of bytes, see `Dictionary::size`.
constexpr size_t DICT_EXTRA = 32;

/// The bytes that are accessible before and after the dictionary buffer.
constexpr size_t DICT_GUARD_BEFORE = 16;
constexpr size_t DICT_GUARD_AFTER = 64;

enum class Symbol : UInt8
{
    Literal,
    Match,
    EndMarker,
    Corrupted,
};

/// The fast path does not need to revert anything.
struct NoUndoLog
{
    ALWAYS_INLINE void save(Probability &) {}
};

/** When the input is about to end, it is not known in advance whether it contains the next symbol completely.
  * The symbol is decoded from a zero-padded copy of the input, and if it turns out to be incomplete,
  * the changes of the probabilities are reverted. This way the same code decodes symbols in both cases,
  * and the fast path has no checks for the end of input.
  */
struct UndoLog /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
{
    struct Entry
    {
        Probability * prob;
        Probability value;
    };

    /// A symbol updates at most 23 probabilities. The log is created for every symbol, so the entries are not cleared.
    Entry entries[32];
    UInt32 size = 0;

    ALWAYS_INLINE void save(Probability & prob)
    {
        entries[size] = {&prob, prob};
        ++size;
    }

    void rollback()
    {
        while (size)
        {
            --size;
            *entries[size].prob = entries[size].value;
        }
    }
};

struct RangeDecoder
{
    UInt32 range;
    UInt32 code;
    const UInt8 * in;

    ALWAYS_INLINE void normalize()
    {
        if (range < RC_TOP_VALUE)
        {
            range <<= RC_SHIFT_BITS;
            code = (code << RC_SHIFT_BITS) | *in;
            ++in;
        }
    }

    /// For the bits that are usually well predictable.
    template <typename Log>
    ALWAYS_INLINE UInt32 decodeBit(Probability & prob, Log & log)
    {
        normalize();
        UInt32 p = prob;
        log.save(prob);
        UInt32 bound = (range >> RC_BIT_MODEL_TOTAL_BITS) * p;
        if (code < bound)
        {
            range = bound;
            prob = static_cast<Probability>(p + ((RC_BIT_MODEL_TOTAL - p) >> RC_MOVE_BITS));
            return 0;
        }
        range -= bound;
        code -= bound;
        prob = static_cast<Probability>(p - (p >> RC_MOVE_BITS));
        return 1;
    }

    /** For the bits inside the bit trees. They are unpredictable, so they are decoded without branches.
      * The value of the probability is passed separately from its location: it is loaded in advance,
      * together with the other candidate for the same level of the tree, while the previous bit is being decoded.
      * This removes the load from the dependency chain between the consecutive bits.
      */
    template <typename Log>
    ALWAYS_INLINE UInt32 decodeBitBranchless(Probability & prob, UInt32 p, Log & log)
    {
        normalize();
        log.save(prob);
        const UInt32 bound = (range >> RC_BIT_MODEL_TOTAL_BITS) * p;
        const UInt32 new_range_1 = range - bound;
        /// The borrow of this subtraction is the negation of the bit: everything below is selected by it.
        UInt32 new_code_1 = 0;
        const bool bit = !__builtin_sub_overflow(code, bound, &new_code_1);
        range = __builtin_unpredictable(bit) ? new_range_1 : bound;
        code = __builtin_unpredictable(bit) ? new_code_1 : code;

        /** The probability moves towards zero by p >> 5 if the bit is one, and towards 2048 by (2048 - p) >> 5 if it is zero.
          * Both are p - ((p + offset) >> 5) in the arithmetic modulo 2^16, with the offset of 0 or of 31 - 2048,
          * so one value is selected instead of two, and the rest is the same for both: this is less work for x86-64.
          */
        static constexpr UInt32 offset_for_zero = (1U << RC_MOVE_BITS) - 1 - RC_BIT_MODEL_TOTAL;
        const UInt32 moved = __builtin_unpredictable(bit) ? p : p + offset_for_zero;
        prob = static_cast<Probability>(p - (moved >> RC_MOVE_BITS));
        return bit;
    }

#if defined(LZMA_BIT_TREE_STEP_X86)
    /** One step of a bit tree: the same as `decodeBitBranchless` and the two lines after it in `decodeBitTree`,
      * but in assembly. The compiler makes 24 instructions of that code for x86-64, because it calculates the flags
      * more than once and builds the bit in a separate register, and x86-64 has few registers.
      * Here it is 16 instructions (liblzma has similar assembly, and without it this decoder is not faster on x86-64):
      * everything is selected by the carry flag of one subtraction, including the next probability
      * and the bit that is added to the index.
      *
      * `p` is the value of `prob`, `next_p0` and `next_p1` are the probabilities for the next step if the bit is 0 or 1;
      * the selected one is left in `next_p0`, and `symbol` becomes 2 * symbol + bit.
      */
    ALWAYS_INLINE void decodeBitTreeStep(Probability & prob, UInt32 & p, UInt32 & next_p0, UInt32 next_p1, size_t & symbol)
    {
        UInt32 t0; /// NOLINT(cppcoreguidelines-init-variables)
        UInt64 t1; /// NOLINT(cppcoreguidelines-init-variables)
        __asm__(
            /// range = bound = (range >> 11) * p; t0 = range - bound.
            "movl %[range], %[t0]\n\t"
            "shrl $11, %[range]\n\t"
            "imull %[p], %[range]\n\t"
            "subl %[range], %[t0]\n\t"
            /// code -= bound; the carry flag is set if the bit is zero. Nothing below changes the flags before `sbbq`.
            "movl %[code], %k[t1]\n\t"
            "subl %[range], %[code]\n\t"
            "cmovael %[t0], %[range]\n\t"
            "cmovbl %k[t1], %[code]\n\t"
            /// p -= (p + (bit ? 0 : 31 - 2048)) >> 5, modulo 2^16.
            "leal -2017(%q[p]), %[t0]\n\t"
            "cmovael %[p], %[t0]\n\t"
            "cmovael %[next_p1], %[next_p0]\n\t"
            /// t1 = -1 if the bit is zero, else 0.
            "sbbq %[t1], %[t1]\n\t"
            "shrl $5, %[t0]\n\t"
            "subl %[t0], %[p]\n\t"
            "movw %w[p], %[prob]\n\t"
            /// The index is changed after the probability is stored: its register can be a part of the address.
            "leaq 1(%[t1],%[symbol],2), %[symbol]\n\t"
            : [range] "+&r"(range), [code] "+&r"(code), [p] "+&r"(p), [next_p0] "+&r"(next_p0), [symbol] "+&r"(symbol),
              [prob] "=m"(prob), [t0] "=&r"(t0), [t1] "=&r"(t1)
            : [next_p1] "r"(next_p1)
            : "cc");
    }
#endif

    /// Decodes `bits` bits, the highest first. Returns the index of the leaf: the value plus `1 << bits`.
    template <size_t bits, typename Log>
    ALWAYS_INLINE UInt32 decodeBitTree(Probability * tree, Log & log)
    {
        /// The index is of the size of a pointer, so it does not have to be extended for every access,
        /// and the bit is added to it, so it can come directly from the carry flag on x86-64.
        size_t symbol = 1;
        UInt32 p = tree[1];
        for (size_t i = 0; i < bits; ++i)
        {
            UInt32 next_p0 = 0;
            UInt32 next_p1 = 0;
            if (i + 1 < bits)
            {
                next_p0 = tree[2 * symbol];
                next_p1 = tree[2 * symbol + 1];
            }
#if defined(LZMA_BIT_TREE_STEP_X86)
            normalize();
            log.save(tree[symbol]);
            decodeBitTreeStep(tree[symbol], p, next_p0, next_p1, symbol);
            p = next_p0;
#else
            const UInt32 bit = decodeBitBranchless(tree[symbol], p, log);
            symbol = 2 * symbol + bit;
            p = __builtin_unpredictable(bit) ? next_p1 : next_p0;
#endif
        }
        return static_cast<UInt32>(symbol);
    }

    /// Decodes `bits` bits, the lowest first, and adds them to `value`.
    template <typename Log>
    ALWAYS_INLINE UInt32 decodeReverseBitTree(Probability * tree, UInt32 bits, UInt32 value, Log & log)
    {
        size_t index = 1;
        UInt32 bit_value = 1;
        UInt32 p = tree[1];
        do
        {
            UInt32 next_p0 = 0;
            UInt32 next_p1 = 0;
            if (bits != 1)
            {
                next_p0 = tree[2 * index];
                next_p1 = tree[2 * index + 1];
            }
            const UInt32 bit = decodeBitBranchless(tree[index], p, log);
            index = 2 * index + bit;
            p = __builtin_unpredictable(bit) ? next_p1 : next_p0;
            value += __builtin_unpredictable(bit) ? bit_value : 0;
            bit_value <<= 1;
            --bits;
        } while (bits);
        return value;
    }

    /// The literal after a match: the byte at the latest match distance selects the probabilities until the first difference.
    template <typename Log>
    ALWAYS_INLINE UInt32 decodeMatchedLiteral(Probability * coder, UInt32 match_byte, Log & log)
    {
        /** There are three tables of 0x100 probabilities: for the bits after the first difference from the match byte,
          * and for the bits before it when the bit of the match byte is zero and when it is one.
          * `offset` is 0x100 until the first difference and zero after it.
          */
        size_t symbol = 1;
        UInt32 offset = 0x100;
        match_byte <<= 1;
        UInt32 match_bit = match_byte & offset;
        size_t index = offset + match_bit + symbol;
        UInt32 p = coder[index];
        for (size_t i = 0; i < 8; ++i)
        {
            /// Both candidates for the next bit: the context of the match byte is kept by the bit that is equal to its bit.
            match_byte <<= 1;
            const UInt32 offset_0 = offset ^ match_bit;
            const UInt32 offset_1 = match_bit;
            UInt32 next_p0 = 0;
            UInt32 next_p1 = 0;
            if (i + 1 < 8)
            {
                next_p0 = coder[offset_0 + (match_byte & offset_0) + 2 * symbol];
                next_p1 = coder[offset_1 + (match_byte & offset_1) + 2 * symbol + 1];
            }

#if defined(LZMA_BIT_TREE_STEP_X86)
            normalize();
            log.save(coder[index]);
            decodeBitTreeStep(coder[index], p, next_p0, next_p1, symbol);
            p = next_p0;
            offset = __builtin_unpredictable(symbol & 1) ? offset_1 : offset_0;
#else
            const UInt32 bit = decodeBitBranchless(coder[index], p, log);
            symbol = 2 * symbol + bit;
            offset = __builtin_unpredictable(bit) ? offset_1 : offset_0;
            p = __builtin_unpredictable(bit) ? next_p1 : next_p0;
#endif
            match_bit = match_byte & offset;
            index = offset + match_bit + symbol;
        }
        return static_cast<UInt32>(symbol) - 256;
    }

    /// Bits with the fixed probability of one half.
    ALWAYS_INLINE UInt32 decodeDirectBits(UInt32 value, UInt32 count)
    {
        /// A short loop without branches on the data is better than what the unrolling makes of it.
        #pragma clang loop unroll(disable)
        do
        {
            normalize();
            range >>= 1;
            UInt32 new_code = 0;
            const bool bit = !__builtin_sub_overflow(code, range, &new_code);
            code = __builtin_unpredictable(bit) ? new_code : code;
            value = (value << 1) + bit;
            --count;
        } while (count);
        return value;
    }

    template <typename Log>
    ALWAYS_INLINE UInt32 decodeLength(LengthProbabilities & length, UInt32 pos_state, Log & log)
    {
        if (!decodeBit(length.choice, log))
            return MATCH_LEN_MIN - LEN_LOW_SYMBOLS + decodeBitTree<LEN_LOW_BITS>(length.low[pos_state], log);
        if (!decodeBit(length.choice2, log))
            return MATCH_LEN_MIN + LEN_LOW_SYMBOLS - LEN_MID_SYMBOLS + decodeBitTree<LEN_MID_BITS>(length.mid[pos_state], log);
        return MATCH_LEN_MIN + LEN_LOW_SYMBOLS + LEN_MID_SYMBOLS - LEN_HIGH_SYMBOLS + decodeBitTree<LEN_HIGH_BITS>(length.high, log);
    }
};

/// The context of the decoding of one symbol: everything that changes between symbols lives in local variables of the caller.
struct SymbolContext
{
    Probabilities & probs;
    const UInt8 * buf;
    size_t size;
    size_t max_distance;
    /// Whether the whole buffer contains valid data.
    bool wrapped;
    UInt32 lc;
    UInt32 literal_mask;
    UInt32 pos_mask;
};

ALWAYS_INLINE inline UInt8 byteAtDistance(const UInt8 * buf, size_t pos, size_t size, UInt32 distance)
{
    /// If the distance goes before the beginning of the buffer, the byte is at its end.
    const size_t index = distance < pos ? pos - distance - 1 : pos + size - distance - 1;
    return buf[index];
}

/** Decodes one symbol. For a literal (or a repeated match of one byte) `value` is the byte.
  * For a match `value` is the length and `rep0` is the distance.
  */
template <typename Log>
ALWAYS_INLINE inline Symbol decodeSymbol(
    const SymbolContext & ctx, RangeDecoder & rc, size_t pos,
    UInt32 & state, UInt32 & rep0, UInt32 & rep1, UInt32 & rep2, UInt32 & rep3,
    UInt32 & value, Log & log)
{
    Probabilities & probs = ctx.probs;
    UInt32 pos_state = static_cast<UInt32>(pos) & ctx.pos_mask;

    if (!rc.decodeBit(probs.is_match[state][pos_state], log))
    {
        Probability * coder = probs.literal + literalCoderOffset(ctx.lc, ctx.literal_mask, static_cast<UInt32>(pos), (ctx.buf + pos)[-1]);
        /// The state after a literal is calculated separately for the two ranges of the states: it is less work this way.
        if (isLiteralState(state))
        {
            value = rc.decodeBitTree<8>(coder, log) - 256;
            state = state <= STATE_SHORTREP_LIT_LIT ? STATE_LIT_LIT : state - 3;
        }
        else
        {
            value = rc.decodeMatchedLiteral(coder, byteAtDistance(ctx.buf, pos, ctx.size, rep0), log);
            state = state <= STATE_LIT_SHORTREP ? state - 3 : state - 6;
        }
        return Symbol::Literal;
    }

    UInt32 len = 0;
    if (!rc.decodeBit(probs.is_rep[state], log))
    {
        /// A match with a new distance.
        rep3 = rep2;
        rep2 = rep1;
        rep1 = rep0;
        state = stateAfterMatch(state);

        len = rc.decodeLength(probs.match_len, pos_state, log);
        UInt32 slot = rc.decodeBitTree<DIST_SLOT_BITS>(probs.dist_slot[distState(len)], log) - DIST_SLOTS;
        if (slot < DIST_MODEL_START)
        {
            rep0 = slot;
        }
        else
        {
            UInt32 footer_bits = (slot >> 1) - 1;
            UInt32 distance = 2 | (slot & 1);
            if (slot < DIST_MODEL_END)
            {
                /// A reverse bit tree with 1 to 5 bits. The trees of all the slots are stored one after another.
                distance <<= footer_bits;
                distance = rc.decodeReverseBitTree(probs.dist_special + distance - slot - 1, footer_bits, distance, log);
            }
            else
            {
                distance = rc.decodeDirectBits(distance, footer_bits - ALIGN_BITS);
                distance <<= ALIGN_BITS;

                /** Only the lowest four bits of the distance are unknown now, so the location of the source
                  * of the match is known up to a cache line. A far match is usually a cache miss,
                  * and what follows it depends on the copied data, so start loading it as early as possible.
                  */
                {
                    /// The distance is not validated yet: in damaged data it can be larger than the dictionary.
                    const size_t back = static_cast<size_t>(distance) + ALIGN_SIZE;
                    const size_t end = back <= pos ? pos : pos + ctx.size;
                    if (back <= end) [[likely]]
                        __builtin_prefetch(ctx.buf + (end - back));
                }
                distance = rc.decodeReverseBitTree(probs.dist_align, ALIGN_BITS, distance, log);
                if (distance == 0xFFFFFFFF)
                    return Symbol::EndMarker;
            }
            rep0 = distance;
        }

        if (unlikely(rep0 >= ctx.max_distance || (rep0 >= pos && !ctx.wrapped)))
            return Symbol::Corrupted;
    }
    else
    {
        /// A match with one of the latest distances. It is not possible if nothing was decoded yet.
        if (unlikely(pos == 0 && !ctx.wrapped))
            return Symbol::Corrupted;

        if (!rc.decodeBit(probs.is_rep0[state], log))
        {
            if (!rc.decodeBit(probs.is_rep0_long[state][pos_state], log))
            {
                state = stateAfterShortRep(state);
                value = byteAtDistance(ctx.buf, pos, ctx.size, rep0);
                return Symbol::Literal;
            }
        }
        else
        {
            UInt32 distance = 0;
            if (!rc.decodeBit(probs.is_rep1[state], log))
            {
                distance = rep1;
            }
            else
            {
                if (!rc.decodeBit(probs.is_rep2[state], log))
                {
                    distance = rep2;
                }
                else
                {
                    distance = rep3;
                    rep3 = rep2;
                }
                rep2 = rep1;
            }
            rep1 = rep0;
            rep0 = distance;
        }
        state = stateAfterLongRep(state);
        len = rc.decodeLength(probs.rep_len, pos_state, log);
    }

    value = len;
    return Symbol::Match;
}

ALWAYS_INLINE inline void copy16(UInt8 * dst, const UInt8 * src)
{
    __builtin_memcpy(dst, src, 16);
}

#if defined(LZMA_PATTERN_SHUFFLE_X86) || defined(LZMA_PATTERN_SHUFFLE_ARM)
/// For every period from 1 to 15: which of the first bytes of the pattern goes to every one of 16 bytes.
alignas(16) constexpr uint8_t PATTERN_SHUFFLE[16][16] =
{
    {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
    {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
    {0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1},
    {0, 1, 2, 0, 1, 2, 0, 1, 2, 0, 1, 2, 0, 1, 2, 0},
    {0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3},
    {0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0},
    {0, 1, 2, 3, 4, 5, 0, 1, 2, 3, 4, 5, 0, 1, 2, 3},
    {0, 1, 2, 3, 4, 5, 6, 0, 1, 2, 3, 4, 5, 6, 0, 1},
    {0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 0, 1, 2, 3, 4, 5, 6},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0, 1, 2, 3, 4, 5},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 0, 1, 2, 3, 4},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 0, 1, 2, 3},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0, 1, 2},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 0, 1},
    {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0},
};
#endif

/// Writes 16 bytes that repeat the `period` bytes before `dst`, the period is from 1 to 15.
ALWAYS_INLINE inline void fill16WithPattern(UInt8 * dst, size_t period)
{
    const UInt8 * src = dst - period;
#if defined(LZMA_PATTERN_SHUFFLE_X86)
    const __m128i pattern = _mm_loadu_si128(reinterpret_cast<const __m128i *>(src));
    const __m128i shuffle = _mm_load_si128(reinterpret_cast<const __m128i *>(PATTERN_SHUFFLE[period]));
    _mm_storeu_si128(reinterpret_cast<__m128i *>(dst), _mm_shuffle_epi8(pattern, shuffle));
#elif defined(LZMA_PATTERN_SHUFFLE_ARM)
    const uint8x16_t pattern = vld1q_u8(reinterpret_cast<const uint8_t *>(src));
    vst1q_u8(reinterpret_cast<uint8_t *>(dst), vqtbl1q_u8(pattern, vld1q_u8(PATTERN_SHUFFLE[period])));
#else
    for (size_t i = 0; i < 16; ++i)
        dst[i] = src[i];
#endif
}

/** Copies a match inside the dictionary. Can write up to `COPY_OVERSHOOT` bytes after the end of the match,
  * so it is used only far enough from the limit.
  */
ALWAYS_INLINE inline void copyMatchFast(UInt8 * buf, size_t pos, size_t size, UInt32 distance, UInt32 len)
{
    UInt8 * dst = buf + pos;
    if (likely(distance < pos))
    {
        const UInt8 * src = dst - distance - 1;
        if (likely(distance >= 15))
        {
            /// The source and the destination of every 16 bytes do not overlap.
            copy16(dst, src);
            if (unlikely(len > 16))
            {
                UInt8 * end = dst + len;
                do
                {
                    dst += 16;
                    src += 16;
                    copy16(dst, src);
                } while (end - dst > 16);
            }
            return;
        }

        /// A short period, including a run of one byte. The first 16 bytes are the pattern repeated,
        /// then it repeats with a period that is a multiple of the distance and at least 16,
        /// so it can be copied in pieces of 16 bytes.
        const size_t period = distance + 1;
        fill16WithPattern(dst, period);
        if (len > 16)
        {
            size_t long_period = period * ((15 + period) / period);
            UInt8 * end = dst + len;
            dst += 16;
            src = dst - long_period;
            do
            {
                copy16(dst, src);
                dst += 16;
                src += 16;
            } while (dst < end);
        }
        return;
    }

    /// The source wraps around the end of the buffer.
    size_t index = pos + size - distance - 1;
    do
    {
        *dst = buf[index];
        ++dst;
        ++index;
        if (index == size)
            index = 0;
        --len;
    } while (len);
}

/// The variables that change with every symbol.
struct LocalState
{
    RangeDecoder rc;
    size_t pos;
    UInt32 state;
    UInt32 rep0;
    UInt32 rep1;
    UInt32 rep2;
    UInt32 rep3;
};

/** The main loop. It runs while there are at least `MAX_SYMBOL_INPUT` bytes of input
  * and `FAST_OUTPUT_MARGIN` bytes of room in the dictionary, so nothing has to be checked inside a symbol.
  * Returns the kind of the last symbol; if it is not a literal or a match, the symbol is not processed yet.
  */
NO_INLINE Symbol decodeFast(const SymbolContext & ctx, LocalState & local, const UInt8 * in_fast_end, size_t pos_fast_limit)
{
    RangeDecoder rc = local.rc;
    size_t pos = local.pos;
    UInt32 state = local.state;
    UInt32 rep0 = local.rep0;
    UInt32 rep1 = local.rep1;
    UInt32 rep2 = local.rep2;
    UInt32 rep3 = local.rep3;

    UInt8 * const buf = const_cast<UInt8 *>(ctx.buf);
    const size_t size = ctx.size;
    NoUndoLog log;
    Symbol symbol = Symbol::Corrupted;

    do
    {
        UInt32 value = 0;
        symbol = decodeSymbol(ctx, rc, pos, state, rep0, rep1, rep2, rep3, value, log);
        if (symbol == Symbol::Literal)
        {
            buf[pos] = static_cast<UInt8>(value);
            ++pos;
        }
        else if (symbol == Symbol::Match)
        {
            copyMatchFast(buf, pos, size, rep0, value);
            pos += value;
        }
        else
        {
            break;
        }
    } while (rc.in <= in_fast_end && pos <= pos_fast_limit);

    local.rc = rc;
    local.pos = pos;
    local.state = state;
    local.rep0 = rep0;
    local.rep1 = rep1;
    local.rep2 = rep2;
    local.rep3 = rep3;
    return symbol;
}

/// Copies exactly `len` bytes.
inline void copyMatchExact(UInt8 * buf, size_t pos, size_t size, UInt32 distance, size_t len)
{
    UInt8 * dst = buf + pos;
    size_t index = distance < pos ? pos - distance - 1 : pos + size - distance - 1;
    while (len)
    {
        *dst = buf[index];
        ++dst;
        ++index;
        if (index == size)
            index = 0;
        --len;
    }
}

}


void LZMADecoder::reset(UInt32 lc_, UInt32 lp_, UInt32 pb_)
{
    lc = lc_;
    literal_mask = literalMask(lc_, lp_);
    pos_mask = (1U << pb_) - 1;
    probs.reset(lc_, lp_);

    state = STATE_LIT_LIT;
    rep0 = 0;
    rep1 = 0;
    rep2 = 0;
    rep3 = 0;
    pending_len = 0;
    has_pending_literal = false;
    resetRangeDecoder();
}

void LZMADecoder::resetRangeDecoder()
{
    range = 0xFFFFFFFF;
    code = 0;
    init_bytes_left = 5;
    end_marker_seen = false;
    tail_size = 0;
}

void LZMADecoder::setUncompressedSize(UInt64 size, bool allow_end_marker_)
{
    uncompressed_size = size;
    allow_end_marker = allow_end_marker_ || size == UNKNOWN_SIZE;
}

Status LZMADecoder::decode(Dictionary & dict, const UInt8 *& in_ref, const UInt8 * in_end)
{
    const UInt8 * in = in_ref;

    while (init_bytes_left)
    {
        if (in == in_end)
        {
            in_ref = in;
            return Status::Ok;
        }
        /// The first byte of the range coder output is always zero.
        if (init_bytes_left == 5 && *in != 0)
        {
            in_ref = in;
            return Status::DataError;
        }
        code = (code << 8) | *in;
        ++in;
        --init_bytes_left;
    }

    UInt8 * const buf = dict.buf;
    size_t pos = dict.pos;
    const size_t start_pos = pos;
    size_t limit = dict.limit;

    /// If the uncompressed size is known and all the remaining data fits, do not decode past it.
    bool limited_by_size = false;
    if (uncompressed_size != UNKNOWN_SIZE && uncompressed_size <= limit - pos)
    {
        limit = pos + static_cast<size_t>(uncompressed_size);
        limited_by_size = true;
    }

    SymbolContext ctx{
        .probs = probs,
        .buf = buf,
        .size = dict.size,
        .max_distance = dict.max_distance,
        .wrapped = dict.wrapped,
        .lc = lc,
        .literal_mask = literal_mask,
        .pos_mask = pos_mask};

    RangeDecoder rc{.range = range, .code = code, .in = in};
    UInt32 local_state = state;
    UInt32 local_rep0 = rep0;
    UInt32 local_rep1 = rep1;
    UInt32 local_rep2 = rep2;
    UInt32 local_rep3 = rep3;

    /// The end marker is required if the size is unknown. Otherwise it can only follow all the data.
    bool end_marker_valid = uncompressed_size == UNKNOWN_SIZE;
    Status status = Status::Ok;

    while (true)
    {
        if (end_marker_seen)
        {
            /// The range decoder has to be in its final state.
            if (rc.range < RC_TOP_VALUE)
            {
                if (rc.in == in_end)
                    break;
                rc.normalize();
            }
            status = rc.code == 0 ? Status::StreamEnd : Status::DataError;
            break;
        }

        if (has_pending_literal)
        {
            if (pos == limit)
                break;
            buf[pos] = pending_literal;
            ++pos;
            has_pending_literal = false;
        }

        if (pending_len)
        {
            size_t len = std::min<size_t>(pending_len, limit - pos);
            copyMatchExact(buf, pos, dict.size, local_rep0, len);
            pos += len;
            pending_len -= static_cast<UInt32>(len);
            if (pending_len)
            {
                /// A match cannot cross the end of the data.
                if (limited_by_size)
                    status = Status::DataError;
                break;
            }
        }

        /** If there is no room in the dictionary, but the data is not finished, the next symbol is decoded anyway
          * and its result is kept until the next call. This is what liblzma does, and it matters for the callers:
          * the end of the stream and the errors are reported without the need to provide more room in the output.
          */
        if (pos == limit && limited_by_size)
        {
            /// All the data is decoded. Sometimes there is one more byte that has to be read.
            if (rc.range < RC_TOP_VALUE)
            {
                if (rc.in == in_end)
                    break;
                rc.normalize();
            }

            if (rc.code == 0)
            {
                status = Status::StreamEnd;
                break;
            }

            if (!allow_end_marker)
            {
                status = Status::DataError;
                break;
            }

            /// The only symbol that can follow is the end marker.
            end_marker_valid = true;
        }

        Symbol symbol = Symbol::Corrupted;
        UInt32 value = 0;
        size_t in_avail = static_cast<size_t>(in_end - rc.in);

        if (tail_size == 0 && in_avail >= MAX_SYMBOL_INPUT)
        {
            if (limit - pos >= FAST_OUTPUT_MARGIN)
            {
                /// The fast path: no checks of the input and the output inside a symbol.
                LocalState local{rc, pos, local_state, local_rep0, local_rep1, local_rep2, local_rep3};
                symbol = decodeFast(ctx, local, in_end - MAX_SYMBOL_INPUT, limit - FAST_OUTPUT_MARGIN);
                rc = local.rc;
                pos = local.pos;
                local_state = local.state;
                local_rep0 = local.rep0;
                local_rep1 = local.rep1;
                local_rep2 = local.rep2;
                local_rep3 = local.rep3;

                if (symbol == Symbol::Literal || symbol == Symbol::Match)
                    continue;
            }
            else
            {
                /// Enough input, but the output is about to end: the copying has to be exact.
                NoUndoLog log;
                symbol = decodeSymbol(ctx, rc, pos, local_state, local_rep0, local_rep1, local_rep2, local_rep3, value, log);
            }
        }
        else
        {
            /// The input is about to end. Decode from a zero-padded copy and revert if the symbol is incomplete.
            UInt8 window[2 * MAX_SYMBOL_INPUT];
            size_t window_size = std::min<size_t>(tail_size + in_avail, MAX_SYMBOL_INPUT);
            memcpy(window, tail, tail_size);
            memcpy(window + tail_size, rc.in, window_size - tail_size);
            memset(window + window_size, 0, sizeof(window) - window_size);

            const UInt8 * const real_in = rc.in;
            const RangeDecoder saved_rc = rc;
            const UInt32 saved_state = local_state;
            const UInt32 saved_rep0 = local_rep0;
            const UInt32 saved_rep1 = local_rep1;
            const UInt32 saved_rep2 = local_rep2;
            const UInt32 saved_rep3 = local_rep3;

            UndoLog log;
            rc.in = window;
            symbol = decodeSymbol(ctx, rc, pos, local_state, local_rep0, local_rep1, local_rep2, local_rep3, value, log);
            size_t consumed = static_cast<size_t>(rc.in - window);

            if (consumed > window_size)
            {
                /// The symbol needs more input than there is. Keep what we have and wait for more.
                log.rollback();
                rc = saved_rc;
                local_state = saved_state;
                local_rep0 = saved_rep0;
                local_rep1 = saved_rep1;
                local_rep2 = saved_rep2;
                local_rep3 = saved_rep3;

                memcpy(tail + tail_size, real_in, in_avail);
                tail_size += static_cast<UInt32>(in_avail);
                rc.in = in_end;
                break;
            }

            if (consumed >= tail_size)
            {
                rc.in = real_in + (consumed - tail_size);
                tail_size = 0;
            }
            else
            {
                memmove(tail, tail + consumed, tail_size - consumed);
                tail_size -= static_cast<UInt32>(consumed);
                rc.in = real_in;
            }
        }

        if (symbol == Symbol::Literal)
        {
            if (pos == limit)
            {
                if (limited_by_size)
                {
                    /// Only the end marker was allowed here.
                    status = Status::DataError;
                    break;
                }
                pending_literal = static_cast<UInt8>(value);
                has_pending_literal = true;
                break;
            }
            buf[pos] = static_cast<UInt8>(value);
            ++pos;
        }
        else if (symbol == Symbol::Match)
        {
            /// It is copied on the next iteration, as much as fits.
            pending_len = value;
        }
        else if (symbol == Symbol::EndMarker)
        {
            if (!end_marker_valid)
            {
                status = Status::DataError;
                break;
            }
            end_marker_seen = true;
        }
        else
        {
            status = Status::DataError;
            break;
        }
    }

    range = rc.range;
    code = rc.code;
    state = local_state;
    rep0 = local_rep0;
    rep1 = local_rep1;
    rep2 = local_rep2;
    rep3 = local_rep3;

    in_ref = rc.in;
    dict.pos = pos;

    if (uncompressed_size != UNKNOWN_SIZE)
        uncompressed_size -= pos - start_pos;

    if (status == Status::StreamEnd)
        resetRangeDecoder();

    return status;
}


DictionaryDecoder::DictionaryDecoder(UInt32 dict_size, const CodecMemory & memory)
{
    /// The same rounding as in liblzma: it defines what distances are accepted.
    size_t size = std::max<size_t>(dict_size, DICT_SIZE_MIN);
    size = (size + 15) & ~static_cast<size_t>(15);

    buffer_holder = allocateCodecArray<UInt8>(memory, DICT_GUARD_BEFORE + size + DICT_EXTRA + DICT_GUARD_AFTER);
    dict.buf = buffer_holder.get() + DICT_GUARD_BEFORE;
    dict.size = size + DICT_EXTRA;
    dict.max_distance = size;
    resetDictionary();
}

DictionaryDecoder::~DictionaryDecoder() = default;

UInt64 DictionaryDecoder::memoryUsage(UInt32 dict_size)
{
    /// The same accounting as in liblzma (which does not round the size of the dictionary here),
    /// so the memory limits of the callers behave in the same way.
    return static_cast<UInt64>(dict_size) + 4880;
}

void DictionaryDecoder::resetDictionary()
{
    dict.pos = 0;
    dict.wrapped = false;
    dict.need_reset = false;
    dict.buf[-1] = 0;
}

Status DictionaryDecoder::decode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end)
{
    while (true)
    {
        if (dict.pos == dict.size)
        {
            dict.pos = 0;
            dict.wrapped = true;
            dict.buf[-1] = dict.buf[dict.size - 1];
        }

        const size_t start = dict.pos;
        dict.limit = start + std::min<size_t>(out_end - out, dict.size - start);

        Status status = decodeToDictionary(in, in_end);

        const size_t decoded = dict.pos - start;
        if (decoded)
        {
            memcpy(out, dict.buf + start, decoded);
            out += decoded;
        }

        if (dict.need_reset)
        {
            resetDictionary();
            if (status != Status::Ok || out == out_end)
                return status;
        }
        else if (status != Status::Ok || out == out_end || dict.pos < dict.size)
        {
            return status;
        }
    }
}


LZMA1Decoder::LZMA1Decoder(const LZMAOptions & options, bool has_ext_size, const CodecMemory & memory)
    : DictionaryDecoder(options.dict_size, memory)
    , lzma(std::make_unique_for_overwrite<LZMADecoder>())
{
    lzma->reset(options.lc, options.lp, options.pb);
    if (has_ext_size)
        lzma->setUncompressedSize(options.uncompressed_size, options.allow_end_marker);
    else
        lzma->setUncompressedSize(UNKNOWN_SIZE, true);
}

Status LZMA1Decoder::decodeToDictionary(const UInt8 *& in, const UInt8 * in_end)
{
    return lzma->decode(dict, in, in_end);
}


LZMA2Decoder::LZMA2Decoder(const LZMAOptions & options, const CodecMemory & memory)
    : DictionaryDecoder(options.dict_size, memory)
    , lzma(std::make_unique_for_overwrite<LZMADecoder>())
{
}

Status LZMA2Decoder::decodeToDictionary(const UInt8 *& in, const UInt8 * in_end)
{
    while (in != in_end || sequence == Sequence::LZMA)
    {
        switch (sequence)
        {
            case Sequence::Control:
            {
                const UInt32 control = *in;
                ++in;

                if (control == 0x00)
                    return Status::StreamEnd;

                if (control >= 0xE0 || control == 1)
                {
                    /// The dictionary reset implies that new properties are needed.
                    need_properties = true;
                    need_dictionary_reset = true;
                }
                else if (need_dictionary_reset)
                {
                    return Status::DataError;
                }

                if (control >= 0x80)
                {
                    /// An LZMA chunk. The highest five bits of the uncompressed size are in the control byte.
                    uncompressed_size = (control & 0x1F) << 16;
                    sequence = Sequence::Uncompressed1;

                    if (control >= 0xC0)
                    {
                        /// New properties follow, and the state is reset.
                        need_properties = false;
                        next_sequence = Sequence::Properties;
                    }
                    else if (need_properties)
                    {
                        return Status::DataError;
                    }
                    else
                    {
                        next_sequence = Sequence::LZMA;
                        if (control >= 0xA0)
                            lzma->reset(lc, lp, pb);
                    }
                }
                else
                {
                    /// An uncompressed chunk.
                    if (control > 2)
                        return Status::DataError;
                    sequence = Sequence::Compressed0;
                    next_sequence = Sequence::Copy;
                }

                if (need_dictionary_reset)
                {
                    /// The data decoded so far has to be taken out first.
                    need_dictionary_reset = false;
                    dict.need_reset = true;
                    return Status::Ok;
                }
                break;
            }

            case Sequence::Uncompressed1:
                uncompressed_size += static_cast<UInt32>(*in) << 8;
                ++in;
                sequence = Sequence::Uncompressed2;
                break;

            case Sequence::Uncompressed2:
                uncompressed_size += *in + 1U;
                ++in;
                sequence = Sequence::Compressed0;
                lzma->setUncompressedSize(uncompressed_size, false);
                break;

            case Sequence::Compressed0:
                compressed_size = static_cast<UInt32>(*in) << 8;
                ++in;
                sequence = Sequence::Compressed1;
                break;

            case Sequence::Compressed1:
                compressed_size += *in + 1U;
                ++in;
                sequence = next_sequence;
                break;

            case Sequence::Properties:
                if (!decodeLcLpPb(*in, lc, lp, pb))
                    return Status::DataError;
                ++in;
                lzma->reset(lc, lp, pb);
                sequence = Sequence::LZMA;
                break;

            case Sequence::LZMA:
            {
                /** The decoder is allowed to read one byte more than the chunk has. A valid chunk never needs it,
                  * and if it is read, the chunk is corrupted. This way the corruption is detected at the same point
                  * and with the same amount of the decoded data as in liblzma.
                  */
                const UInt8 * const in_start = in;
                const UInt8 * const chunk_end = in + std::min<size_t>(in_end - in, static_cast<size_t>(compressed_size) + 1);
                Status status = lzma->decode(dict, in, chunk_end);

                const size_t used = static_cast<size_t>(in - in_start);
                if (used > compressed_size)
                    return Status::DataError;
                compressed_size -= static_cast<UInt32>(used);

                if (status != Status::StreamEnd)
                    return status;

                if (compressed_size != 0)
                    return Status::DataError;

                sequence = Sequence::Control;
                break;
            }

            case Sequence::Copy:
            {
                size_t size = std::min<size_t>({static_cast<size_t>(in_end - in), compressed_size, dict.limit - dict.pos});
                memcpy(dict.buf + dict.pos, in, size);
                dict.pos += size;
                in += size;
                compressed_size -= static_cast<UInt32>(size);
                if (compressed_size != 0)
                    return Status::Ok;
                sequence = Sequence::Control;
                break;
            }
        }
    }

    return Status::Ok;
}

}
