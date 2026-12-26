#pragma once

#include <base/defines.h>
#include <base/types.h>


/// Definitions of the LZMA model that are common to the encoder and the decoder.
namespace DB::LZMA
{

/// A probability of a bit being zero, in 11-bit fixed point.
using Probability = UInt16;

inline constexpr UInt32 RC_SHIFT_BITS = 8;
inline constexpr UInt32 RC_TOP_BITS = 24;
inline constexpr UInt32 RC_TOP_VALUE = 1U << RC_TOP_BITS;
inline constexpr UInt32 RC_BIT_MODEL_TOTAL_BITS = 11;
inline constexpr UInt32 RC_BIT_MODEL_TOTAL = 1U << RC_BIT_MODEL_TOTAL_BITS;
inline constexpr UInt32 RC_MOVE_BITS = 5;
inline constexpr Probability RC_PROBABILITY_INIT = RC_BIT_MODEL_TOTAL / 2;

inline constexpr UInt32 POS_STATES_MAX = 1U << 4;

/** The state tracks the kinds of the latest symbols: a literal, a match,
  * a long repeated match (with one of the four latest distances), or a short repeated match (of one byte).
  */
inline constexpr UInt32 STATES = 12;
inline constexpr UInt32 LIT_STATES = 7;

inline constexpr UInt32 STATE_LIT_LIT = 0;
inline constexpr UInt32 STATE_SHORTREP_LIT_LIT = 3;
inline constexpr UInt32 STATE_LIT_MATCH = 7;
inline constexpr UInt32 STATE_LIT_LONGREP = 8;
inline constexpr UInt32 STATE_LIT_SHORTREP = 9;
inline constexpr UInt32 STATE_NONLIT_MATCH = 10;
inline constexpr UInt32 STATE_NONLIT_REP = 11;

ALWAYS_INLINE inline bool isLiteralState(UInt32 state) { return state < LIT_STATES; }

ALWAYS_INLINE inline UInt32 stateAfterLiteral(UInt32 state)
{
    return state <= STATE_SHORTREP_LIT_LIT ? STATE_LIT_LIT : (state <= STATE_LIT_SHORTREP ? state - 3 : state - 6);
}

ALWAYS_INLINE inline UInt32 stateAfterMatch(UInt32 state) { return state < LIT_STATES ? STATE_LIT_MATCH : STATE_NONLIT_MATCH; }
ALWAYS_INLINE inline UInt32 stateAfterLongRep(UInt32 state) { return state < LIT_STATES ? STATE_LIT_LONGREP : STATE_NONLIT_REP; }
ALWAYS_INLINE inline UInt32 stateAfterShortRep(UInt32 state) { return state < LIT_STATES ? STATE_LIT_SHORTREP : STATE_NONLIT_REP; }

/** Every literal coder has three parts:
  * 0x001-0x0FF: without a match byte;
  * 0x101-0x1FF: with a match byte, the bit of the match byte is 0;
  * 0x201-0x2FF: with a match byte, the bit of the match byte is 1.
  */
inline constexpr UInt32 LITERAL_CODER_SIZE = 0x300;
inline constexpr UInt32 LITERAL_CODERS_MAX = 1U << 4;

ALWAYS_INLINE inline UInt32 literalMask(UInt32 lc, UInt32 lp) { return (0x100U << lp) - (0x100U >> lc); }

/// The offset of the literal coder for a position and the previous byte.
ALWAYS_INLINE inline UInt32 literalCoderOffset(UInt32 lc, UInt32 literal_mask, UInt32 pos, UInt32 prev_byte)
{
    return 3 * ((((pos << 8) + prev_byte) & literal_mask) << lc);
}

inline constexpr UInt32 MATCH_LEN_MIN = 2;
inline constexpr UInt32 LEN_LOW_BITS = 3;
inline constexpr UInt32 LEN_LOW_SYMBOLS = 1U << LEN_LOW_BITS;
inline constexpr UInt32 LEN_MID_BITS = 3;
inline constexpr UInt32 LEN_MID_SYMBOLS = 1U << LEN_MID_BITS;
inline constexpr UInt32 LEN_HIGH_BITS = 8;
inline constexpr UInt32 LEN_HIGH_SYMBOLS = 1U << LEN_HIGH_BITS;
inline constexpr UInt32 LEN_SYMBOLS = LEN_LOW_SYMBOLS + LEN_MID_SYMBOLS + LEN_HIGH_SYMBOLS;
inline constexpr UInt32 MATCH_LEN_MAX = MATCH_LEN_MIN + LEN_SYMBOLS - 1;

/// The lengths 2, 3, 4 and all the longer ones have separate sets of probabilities for the distance.
inline constexpr UInt32 DIST_STATES = 4;

ALWAYS_INLINE inline UInt32 distState(UInt32 len) { return len < DIST_STATES + MATCH_LEN_MIN ? len - MATCH_LEN_MIN : DIST_STATES - 1; }

inline constexpr UInt32 DIST_SLOT_BITS = 6;
inline constexpr UInt32 DIST_SLOTS = 1U << DIST_SLOT_BITS;
/// The first distance slot that needs additional bits.
inline constexpr UInt32 DIST_MODEL_START = 4;
/// The first distance slot whose additional bits are not all coded with probabilities.
inline constexpr UInt32 DIST_MODEL_END = 14;
inline constexpr UInt32 FULL_DISTANCES_BITS = DIST_MODEL_END / 2;
inline constexpr UInt32 FULL_DISTANCES = 1U << FULL_DISTANCES_BITS;
inline constexpr UInt32 ALIGN_BITS = 4;
inline constexpr UInt32 ALIGN_SIZE = 1U << ALIGN_BITS;
inline constexpr UInt32 ALIGN_MASK = ALIGN_SIZE - 1;

inline constexpr UInt32 REPS = 4;

/// The probabilities of the length coder.
struct LengthProbabilities
{
    Probability choice;
    Probability choice2;
    Probability low[POS_STATES_MAX][LEN_LOW_SYMBOLS];
    Probability mid[POS_STATES_MAX][LEN_MID_SYMBOLS];
    Probability high[LEN_HIGH_SYMBOLS];
};

/// All the adaptive probabilities of the LZMA model.
struct Probabilities
{
    Probability is_match[STATES][POS_STATES_MAX];
    Probability is_rep[STATES];
    Probability is_rep0[STATES];
    Probability is_rep1[STATES];
    Probability is_rep2[STATES];
    Probability is_rep0_long[STATES][POS_STATES_MAX];
    Probability dist_slot[DIST_STATES][DIST_SLOTS];
    Probability dist_special[FULL_DISTANCES - DIST_MODEL_END];
    Probability dist_align[ALIGN_SIZE];
    LengthProbabilities match_len;
    LengthProbabilities rep_len;
    Probability literal[LITERAL_CODERS_MAX * LITERAL_CODER_SIZE];

    void reset(UInt32 lc, UInt32 lp)
    {
        /// Everything except the unused part of the literal coders.
        size_t count = (offsetof(Probabilities, literal) / sizeof(Probability)) + (static_cast<size_t>(LITERAL_CODER_SIZE) << (lc + lp));
        Probability * probs = reinterpret_cast<Probability *>(this);
        for (size_t i = 0; i < count; ++i)
            probs[i] = RC_PROBABILITY_INIT;
    }
};

/// Decodes the byte with `lc`, `lp`, `pb`. Returns false if it is invalid.
inline bool decodeLcLpPb(UInt8 byte, UInt32 & lc, UInt32 & lp, UInt32 & pb)
{
    if (byte > (4 * 5 + 4) * 9 + 8)
        return false;
    pb = byte / (9 * 5);
    byte -= pb * 9 * 5;
    lp = byte / 9;
    lc = byte - lp * 9;
    return lc + lp <= 4;
}

inline bool isLcLpPbValid(UInt32 lc, UInt32 lp, UInt32 pb)
{
    return lc <= 4 && lp <= 4 && lc + lp <= 4 && pb <= 4;
}

}
