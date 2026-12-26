#pragma once

#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/LZMACommon.h>
#include <IO/LZMA/MatchFinder.h>


namespace DB::LZMA
{

/// The limits of one chunk of LZMA2.
inline constexpr UInt32 LZMA2_CHUNK_MAX = 1U << 16;
inline constexpr UInt32 LZMA2_UNCOMPRESSED_MAX = 1U << 21;
inline constexpr UInt32 LZMA2_HEADER_MAX = 6;
inline constexpr UInt32 LZMA2_HEADER_UNCOMPRESSED = 3;

/** The encoder of the raw LZMA stream: it takes the data from the window of the match finder,
  * chooses how to represent it as a sequence of literals and matches, and encodes them with the range coder.
  *
  * There are two ways of choosing. The fast one looks only at the current position and at the next one.
  * The normal one evaluates the prices in bits of the different sequences for several kilobytes ahead
  * and takes the cheapest one.
  *
  * The decisions are exactly the same as in liblzma.
  */
/// The large tables are filled before they are used, so they are not cleared when the object is created.
class LZMAEncoder /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
{
public:
    enum class Result : UInt8
    {
        /// The window has no more data that can be processed.
        NeedInput,
        /// The output buffer is about to become full.
        NeedOutput,
        /// The stream (or the chunk of LZMA2) is complete.
        Finished,
    };

    /// `NO_LIMIT` is for LZMA1: the stream is not split into chunks.
    static constexpr UInt32 NO_LIMIT = 0xFFFFFFFF;

    /// The encoder needs at most this number of bytes in the output buffer to encode one symbol and to finish the stream.
    static constexpr size_t OUTPUT_MARGIN = 256;

    /// Returns false if the options are not supported. Fills the options of the match finder.
    bool init(const LZMAOptions & options, FilterID id, MatchFinder::Options & mf_options);

    /// Resets the state of the model, as at the beginning of the stream.
    bool reset(const LZMAOptions & options);

    static bool fillMatchFinderOptions(const LZMAOptions & options, MatchFinder::Options & mf_options);

    /** Encodes to `out`, appending at `out_pos`.
      * If `limit` is not `NO_LIMIT`, this is LZMA2: the encoding stops when the position in the window reaches `limit`,
      * or when the compressed size approaches the maximum size of a chunk; the buffer has to have `LZMA2_CHUNK_MAX` bytes.
      * Otherwise the encoding stops when there is less than `OUTPUT_MARGIN` plus the number of pending bytes left in the buffer.
      */
    Result encode(MatchFinder & mf, UInt8 * out, size_t & out_pos, size_t out_size, UInt32 limit);

    /// The number of the bytes that the range coder holds back because of a possible carry.
    [[nodiscard]] size_t pendingBytes() const { return static_cast<size_t>(cache_size) + 5 - 1; }

private:
    static constexpr UInt32 OPTS = 1U << 12;
    /// The maximum number of bytes that one iteration of the main loop can take from the window.
    static constexpr UInt32 LOOP_INPUT_MAX = OPTS + 1;
    static constexpr UInt32 INFINITY_PRICE = 1U << 30;

    struct LengthPrices
    {
        UInt32 prices[POS_STATES_MAX][LEN_SYMBOLS];
        UInt32 table_size;
        UInt32 counters[POS_STATES_MAX];
    };

    /// A node of the graph of the possible encodings: the cheapest way to reach a position.
    struct Optimal
    {
        UInt32 state;

        bool prev_1_is_literal;
        bool prev_2;

        UInt32 pos_prev_2;
        UInt32 back_prev_2;

        UInt32 price;
        UInt32 pos_prev;
        UInt32 back_prev;

        UInt32 backs[REPS];
    };

    /// The range coder.
    ALWAYS_INLINE void shiftLow();
    ALWAYS_INLINE void encodeBit(Probability & prob, UInt32 bit);
    ALWAYS_INLINE void encodeBitTree(Probability * tree, UInt32 bit_count, UInt32 symbol);
    ALWAYS_INLINE void encodeBitTreeReverse(Probability * tree, UInt32 bit_count, UInt32 symbol);
    ALWAYS_INLINE void encodeDirectBits(UInt32 value, UInt32 bit_count);
    void flushRangeCoder();
    void resetRangeCoder();

    /// The symbols.
    ALWAYS_INLINE void encodeLiteral(MatchFinder & mf, UInt32 position);
    ALWAYS_INLINE void encodeMatchedLiteral(Probability * coder, UInt32 match_byte, UInt32 symbol);
    ALWAYS_INLINE void encodeLength(LengthProbabilities & probs_len, LengthPrices & prices, UInt32 pos_state, UInt32 len);
    ALWAYS_INLINE void encodeMatch(UInt32 pos_state, UInt32 distance, UInt32 len);
    ALWAYS_INLINE void encodeRepMatch(UInt32 pos_state, UInt32 rep, UInt32 len);
    ALWAYS_INLINE void encodeSymbol(MatchFinder & mf, UInt32 back, UInt32 len, UInt32 position);
    void encodeEndMarker(UInt32 position);

    /// The prices.
    void updateLengthPrices(const LengthProbabilities & probs_len, LengthPrices & prices, UInt32 pos_state);
    void resetLength(LengthProbabilities & probs_len, LengthPrices & prices, UInt32 num_pos_states);
    void fillDistPrices();
    void fillAlignPrices();

    [[nodiscard]] ALWAYS_INLINE UInt32 getLiteralPrice(UInt32 pos, UInt32 prev_byte, bool match_mode, UInt32 match_byte, UInt32 symbol) const;
    [[nodiscard]] ALWAYS_INLINE UInt32 getShortRepPrice(UInt32 state_, UInt32 pos_state) const;
    [[nodiscard]] ALWAYS_INLINE UInt32 getPureRepPrice(UInt32 rep_index, UInt32 state_, UInt32 pos_state) const;
    [[nodiscard]] ALWAYS_INLINE UInt32 getRepPrice(UInt32 rep_index, UInt32 len, UInt32 state_, UInt32 pos_state) const;
    [[nodiscard]] ALWAYS_INLINE UInt32 getDistLenPrice(UInt32 dist, UInt32 len, UInt32 pos_state) const;

    /// The choice of the symbols. `back` is the index of the repeated distance, or the distance plus `REPS`,
    /// or all ones for a literal.
    void optimumFast(MatchFinder & mf, UInt32 & back_res, UInt32 & len_res);
    void optimumNormal(MatchFinder & mf, UInt32 & back_res, UInt32 & len_res, UInt32 position);
    ALWAYS_INLINE UInt32 optimumNormalStart(MatchFinder & mf, UInt32 & back_res, UInt32 & len_res, UInt32 position);
    ALWAYS_INLINE UInt32 optimumNormalStep(
        UInt32 * reps_, const UInt8 * buf, UInt32 len_end, UInt32 position, UInt32 cur, UInt32 nice_len, UInt32 buf_avail_full);
    void backward(UInt32 & len_res, UInt32 & back_res, UInt32 cur);

    /// The state of the range coder.
    UInt64 low = 0;
    UInt64 cache_size = 1;
    UInt32 range = 0xFFFFFFFF;
    UInt8 cache = 0;
    UInt8 * rc_out = nullptr;
    size_t rc_out_pos = 0;

    /// The number of the bytes that were encoded as symbols. It is used as the position for the context of the model.
    UInt64 uncomp_size = 0;

    UInt32 state = 0;
    UInt32 reps[REPS] = {};

    /// The matches for the current position, and for the next position if the match finder has run ahead.
    Match matches[MATCH_LEN_MAX + 1];
    UInt32 matches_count = 0;
    UInt32 longest_match_length = 0;

    bool fast_mode = false;
    bool is_initialized = false;
    bool use_end_marker = false;

    UInt32 pos_mask = 0;
    UInt32 literal_context_bits = 0;
    UInt32 literal_mask = 0;

    Probabilities probs;

    LengthPrices match_len_prices;
    LengthPrices rep_len_prices;

    UInt32 dist_slot_prices[DIST_STATES][DIST_SLOTS];
    UInt32 dist_prices[DIST_STATES][FULL_DISTANCES];
    UInt32 dist_table_size = 0;
    UInt32 match_price_count = 0;

    UInt32 align_prices[ALIGN_SIZE];
    UInt32 align_price_count = 0;

    UInt32 opts_end_index = 0;
    UInt32 opts_current_index = 0;
    Optimal opts[OPTS];
};

}
