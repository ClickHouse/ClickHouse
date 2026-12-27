#include <IO/LZMA/LZMAEncoder.h>

#include <algorithm>
#include <bit>
#include <cstring>


namespace DB::LZMA
{

namespace
{

constexpr UInt32 MOVE_REDUCING_BITS = 4;
constexpr UInt32 BIT_PRICE_SHIFT_BITS = 4;
constexpr UInt32 PRICE_TABLE_SIZE = RC_BIT_MODEL_TOTAL >> MOVE_REDUCING_BITS;

/** The prices of coding a bit with a given probability, in 1/16 of a bit: -log2(probability).
  * The values have to be exactly the same as in liblzma, otherwise the encoder will make other decisions.
  */
constexpr UInt8 price_table[PRICE_TABLE_SIZE] = {
    128, 103, 91, 84, 78, 73, 69, 66,
    63, 61, 58, 56, 54, 52, 51, 49,
    48, 46, 45, 44, 43, 42, 41, 40,
    39, 38, 37, 36, 35, 34, 34, 33,
    32, 31, 31, 30, 29, 29, 28, 28,
    27, 26, 26, 25, 25, 24, 24, 23,
    23, 22, 22, 22, 21, 21, 20, 20,
    19, 19, 19, 18, 18, 17, 17, 17,
    16, 16, 16, 15, 15, 15, 14, 14,
    14, 13, 13, 13, 12, 12, 12, 11,
    11, 11, 11, 10, 10, 10, 10, 9,
    9, 9, 9, 8, 8, 8, 8, 7,
    7, 7, 7, 6, 6, 6, 6, 5,
    5, 5, 5, 5, 4, 4, 4, 4,
    3, 3, 3, 3, 3, 2, 2, 2,
    2, 2, 2, 1, 1, 1, 1, 1,
};

ALWAYS_INLINE inline UInt32 bitPrice(Probability prob, UInt32 bit)
{
    return price_table[(prob ^ ((0U - bit) & (RC_BIT_MODEL_TOTAL - 1))) >> MOVE_REDUCING_BITS];
}

ALWAYS_INLINE inline UInt32 bit0Price(Probability prob)
{
    return price_table[prob >> MOVE_REDUCING_BITS];
}

ALWAYS_INLINE inline UInt32 bit1Price(Probability prob)
{
    return price_table[(prob ^ (RC_BIT_MODEL_TOTAL - 1)) >> MOVE_REDUCING_BITS];
}

ALWAYS_INLINE inline UInt32 bitTreePrice(const Probability * tree, UInt32 bit_levels, UInt32 symbol)
{
    UInt32 price = 0;
    symbol += 1U << bit_levels;
    do
    {
        const UInt32 bit = symbol & 1;
        symbol >>= 1;
        price += bitPrice(tree[symbol], bit);
    } while (symbol != 1);
    return price;
}

ALWAYS_INLINE inline UInt32 bitTreeReversePrice(const Probability * tree, UInt32 bit_levels, UInt32 symbol)
{
    UInt32 price = 0;
    UInt32 model_index = 1;
    do
    {
        const UInt32 bit = symbol & 1;
        symbol >>= 1;
        price += bitPrice(tree[model_index], bit);
        model_index = (model_index << 1) + bit;
        --bit_levels;
    } while (bit_levels != 0);
    return price;
}

ALWAYS_INLINE inline UInt32 directPrice(UInt32 bits)
{
    return bits << BIT_PRICE_SHIFT_BITS;
}

/// The distance slot: the position of the highest bit of the distance and the value of the next bit.
ALWAYS_INLINE inline UInt32 distSlot(UInt32 dist)
{
    if (dist <= 4)
        return dist;
    const UInt32 i = 31 - static_cast<UInt32>(std::countl_zero(dist));
    return (i + i) + ((dist >> (i - 1)) & 1);
}

ALWAYS_INLINE inline bool notEqual16(const UInt8 * lhs, const UInt8 * rhs)
{
    return unalignedLoad<UInt16>(lhs) != unalignedLoad<UInt16>(rhs);
}

UInt32 hashBytes(MatchFinderType type)
{
    return static_cast<UInt32>(type) & 0x0F;
}

bool isOptionsValid(const LZMAOptions & options)
{
    return isLcLpPbValid(options.lc, options.lp, options.pb) && options.nice_len >= MATCH_LEN_MIN && options.nice_len <= MATCH_LEN_MAX
        && (options.mode == Mode::Fast || options.mode == Mode::Normal);
}

}


/// The range coder.

void LZMAEncoder::resetRangeCoder()
{
    low = 0;
    cache_size = 1;
    range = 0xFFFFFFFF;
    cache = 0;
}

void LZMAEncoder::shiftLow()
{
    if (static_cast<UInt32>(low) < 0xFF000000U || static_cast<UInt32>(low >> 32) != 0)
    {
        /// The carry is known now, so the bytes that were held back can be written.
        do
        {
            rc_out[rc_out_pos] = static_cast<UInt8>(cache + static_cast<UInt8>(low >> 32));
            ++rc_out_pos;
            cache = 0xFF;
            --cache_size;
        } while (cache_size != 0);

        cache = static_cast<UInt8>((low >> 24) & 0xFF);
    }

    ++cache_size;
    low = (low & 0x00FFFFFF) << RC_SHIFT_BITS;
}

/** The normalization is done before coding a bit and not after it. It does not change the output,
  * but the number of the written bytes at the moments between the symbols is the same as in liblzma,
  * and the decisions about the boundaries of the LZMA2 chunks depend on it.
  */
void LZMAEncoder::encodeBit(Probability & prob, UInt32 bit)
{
    if (range < RC_TOP_VALUE)
    {
        shiftLow();
        range <<= RC_SHIFT_BITS;
    }

    const UInt32 p = prob;
    const UInt32 bound = (range >> RC_BIT_MODEL_TOTAL_BITS) * p;
    if (bit == 0)
    {
        range = bound;
        prob = static_cast<Probability>(p + ((RC_BIT_MODEL_TOTAL - p) >> RC_MOVE_BITS));
    }
    else
    {
        low += bound;
        range -= bound;
        prob = static_cast<Probability>(p - (p >> RC_MOVE_BITS));
    }
}

void LZMAEncoder::encodeBitTree(Probability * tree, UInt32 bit_count, UInt32 symbol)
{
    UInt32 model_index = 1;
    do
    {
        --bit_count;
        const UInt32 bit = (symbol >> bit_count) & 1;
        encodeBit(tree[model_index], bit);
        model_index = (model_index << 1) + bit;
    } while (bit_count != 0);
}

void LZMAEncoder::encodeBitTreeReverse(Probability * tree, UInt32 bit_count, UInt32 symbol)
{
    UInt32 model_index = 1;
    do
    {
        const UInt32 bit = symbol & 1;
        symbol >>= 1;
        encodeBit(tree[model_index], bit);
        model_index = (model_index << 1) + bit;
        --bit_count;
    } while (bit_count != 0);
}

void LZMAEncoder::encodeDirectBits(UInt32 value, UInt32 bit_count)
{
    do
    {
        if (range < RC_TOP_VALUE)
        {
            shiftLow();
            range <<= RC_SHIFT_BITS;
        }

        range >>= 1;
        --bit_count;
        if ((value >> bit_count) & 1)
            low += range;
    } while (bit_count != 0);
}

void LZMAEncoder::flushRangeCoder()
{
    if (range < RC_TOP_VALUE)
    {
        shiftLow();
        range <<= RC_SHIFT_BITS;
    }

    for (size_t i = 0; i < 5; ++i)
        shiftLow();

    resetRangeCoder();
}


/// The symbols.

void LZMAEncoder::encodeMatchedLiteral(Probability * coder, UInt32 match_byte, UInt32 symbol)
{
    UInt32 offset = 0x100;
    symbol += 1U << 8;

    do
    {
        match_byte <<= 1;
        const UInt32 match_bit = match_byte & offset;
        const UInt32 coder_index = offset + match_bit + (symbol >> 8);
        const UInt32 bit = (symbol >> 7) & 1;
        encodeBit(coder[coder_index], bit);

        symbol <<= 1;
        offset &= ~(match_byte ^ symbol);
    } while (symbol < (1U << 16));
}

void LZMAEncoder::encodeLiteral(MatchFinder & mf, UInt32 position)
{
    const UInt8 cur_byte = mf.buffer[mf.read_pos - mf.read_ahead];
    Probability * coder = probs.literal
        + literalCoderOffset(literal_context_bits, literal_mask, position, mf.buffer[mf.read_pos - mf.read_ahead - 1]);

    if (isLiteralState(state))
    {
        state = stateAfterLiteral(state);
        encodeBitTree(coder, 8, cur_byte);
    }
    else
    {
        state = stateAfterLiteral(state);
        const UInt8 match_byte = mf.buffer[mf.read_pos - reps[0] - 1 - mf.read_ahead];
        encodeMatchedLiteral(coder, match_byte, cur_byte);
    }
}

void LZMAEncoder::updateLengthPrices(const LengthProbabilities & probs_len, LengthPrices & prices, UInt32 pos_state)
{
    const UInt32 table_size = prices.table_size;
    prices.counters[pos_state] = table_size;

    const UInt32 a0 = bit0Price(probs_len.choice);
    const UInt32 a1 = bit1Price(probs_len.choice);
    const UInt32 b0 = a1 + bit0Price(probs_len.choice2);
    const UInt32 b1 = a1 + bit1Price(probs_len.choice2);
    UInt32 * const table = prices.prices[pos_state];

    UInt32 i = 0;
    for (i = 0; i < table_size && i < LEN_LOW_SYMBOLS; ++i)
        table[i] = a0 + bitTreePrice(probs_len.low[pos_state], LEN_LOW_BITS, i);

    for (; i < table_size && i < LEN_LOW_SYMBOLS + LEN_MID_SYMBOLS; ++i)
        table[i] = b0 + bitTreePrice(probs_len.mid[pos_state], LEN_MID_BITS, i - LEN_LOW_SYMBOLS);

    for (; i < table_size; ++i)
        table[i] = b1 + bitTreePrice(probs_len.high, LEN_HIGH_BITS, i - LEN_LOW_SYMBOLS - LEN_MID_SYMBOLS);
}

void LZMAEncoder::encodeLength(LengthProbabilities & probs_len, LengthPrices & prices, UInt32 pos_state, UInt32 len)
{
    /** The prices are recalculated after a number of uses, only in the mode that needs them.
      * It is done before coding the length, so the prices do not reflect it yet. In liblzma the bits of a symbol
      * are first collected and then coded, and the prices are recalculated in between; the result has to be the same.
      */
    if (!fast_mode)
    {
        --prices.counters[pos_state];
        if (prices.counters[pos_state] == 0)
            updateLengthPrices(probs_len, prices, pos_state);
    }

    len -= MATCH_LEN_MIN;

    if (len < LEN_LOW_SYMBOLS)
    {
        encodeBit(probs_len.choice, 0);
        encodeBitTree(probs_len.low[pos_state], LEN_LOW_BITS, len);
    }
    else
    {
        encodeBit(probs_len.choice, 1);
        len -= LEN_LOW_SYMBOLS;

        if (len < LEN_MID_SYMBOLS)
        {
            encodeBit(probs_len.choice2, 0);
            encodeBitTree(probs_len.mid[pos_state], LEN_MID_BITS, len);
        }
        else
        {
            encodeBit(probs_len.choice2, 1);
            len -= LEN_MID_SYMBOLS;
            encodeBitTree(probs_len.high, LEN_HIGH_BITS, len);
        }
    }
}

void LZMAEncoder::encodeMatch(UInt32 pos_state, UInt32 distance, UInt32 len)
{
    state = stateAfterMatch(state);

    encodeLength(probs.match_len, match_len_prices, pos_state, len);

    const UInt32 dist_slot = distSlot(distance);
    const UInt32 dist_state = distState(len);
    encodeBitTree(probs.dist_slot[dist_state], DIST_SLOT_BITS, dist_slot);

    if (dist_slot >= DIST_MODEL_START)
    {
        const UInt32 footer_bits = (dist_slot >> 1) - 1;
        const UInt32 base = (2 | (dist_slot & 1)) << footer_bits;
        const UInt32 dist_reduced = distance - base;

        if (dist_slot < DIST_MODEL_END)
        {
            /// The trees of all the slots are stored one after another, and the index inside a tree starts from one.
            encodeBitTreeReverse(probs.dist_special + base - dist_slot - 1, footer_bits, dist_reduced);
        }
        else
        {
            encodeDirectBits(dist_reduced >> ALIGN_BITS, footer_bits - ALIGN_BITS);
            encodeBitTreeReverse(probs.dist_align, ALIGN_BITS, dist_reduced & ALIGN_MASK);
            ++align_price_count;
        }
    }

    reps[3] = reps[2];
    reps[2] = reps[1];
    reps[1] = reps[0];
    reps[0] = distance;
    ++match_price_count;
}

void LZMAEncoder::encodeRepMatch(UInt32 pos_state, UInt32 rep, UInt32 len)
{
    if (rep == 0)
    {
        encodeBit(probs.is_rep0[state], 0);
        encodeBit(probs.is_rep0_long[state][pos_state], len != 1);
    }
    else
    {
        const UInt32 distance = reps[rep];
        encodeBit(probs.is_rep0[state], 1);

        if (rep == 1)
        {
            encodeBit(probs.is_rep1[state], 0);
        }
        else
        {
            encodeBit(probs.is_rep1[state], 1);
            encodeBit(probs.is_rep2[state], rep - 2);

            if (rep == 3)
                reps[3] = reps[2];

            reps[2] = reps[1];
        }

        reps[1] = reps[0];
        reps[0] = distance;
    }

    if (len == 1)
    {
        state = stateAfterShortRep(state);
    }
    else
    {
        encodeLength(probs.rep_len, rep_len_prices, pos_state, len);
        state = stateAfterLongRep(state);
    }
}

void LZMAEncoder::encodeSymbol(MatchFinder & mf, UInt32 back, UInt32 len, UInt32 position)
{
    const UInt32 pos_state = position & pos_mask;

    if (back == 0xFFFFFFFF)
    {
        encodeBit(probs.is_match[state][pos_state], 0);
        encodeLiteral(mf, position);
    }
    else
    {
        encodeBit(probs.is_match[state][pos_state], 1);

        if (back < REPS)
        {
            encodeBit(probs.is_rep[state], 1);
            encodeRepMatch(pos_state, back, len);
        }
        else
        {
            encodeBit(probs.is_rep[state], 0);
            encodeMatch(pos_state, back - REPS, len);
        }
    }

    mf.read_ahead -= len;
}

void LZMAEncoder::encodeEndMarker(UInt32 position)
{
    /// A match with the distance that cannot exist.
    const UInt32 pos_state = position & pos_mask;
    encodeBit(probs.is_match[state][pos_state], 1);
    encodeBit(probs.is_rep[state], 0);
    encodeMatch(pos_state, 0xFFFFFFFF, MATCH_LEN_MIN);
}

LZMAEncoder::Result LZMAEncoder::encode(MatchFinder & mf, UInt8 * out, size_t & out_pos, size_t out_size, UInt32 limit)
{
    rc_out = out;
    rc_out_pos = out_pos;

    /// The buffer of the range coder is updated in the caller on every exit.
    auto finish = [&](Result result)
    {
        out_pos = rc_out_pos;
        return result;
    };

    if (!is_initialized)
    {
        if (mf.read_pos == mf.read_limit)
        {
            if (!mf.finishing)
                return finish(Result::NeedInput);
            /// The input is empty.
        }
        else
        {
            /// The first byte is always a literal: there is nothing to refer to.
            mf.skip(1);
            mf.read_ahead = 0;
            encodeBit(probs.is_match[0][0], 0);
            encodeBitTree(probs.literal, 8, mf.buffer[0]);
            ++uncomp_size;
        }

        is_initialized = true;
    }

    while (true)
    {
        if (limit != NO_LIMIT)
        {
            /// The compressed size of a chunk has to fit in 16 bits, so the chunk is finished
            /// when it gets close to the limit.
            if (mf.read_pos - mf.read_ahead >= limit || rc_out_pos + pendingBytes() >= LZMA2_CHUNK_MAX - LOOP_INPUT_MAX)
                break;
        }
        else if (out_size - rc_out_pos < OUTPUT_MARGIN + cache_size)
        {
            return finish(Result::NeedOutput);
        }

        if (mf.read_pos >= mf.read_limit)
        {
            if (!mf.finishing)
                return finish(Result::NeedInput);

            if (mf.read_ahead == 0)
                break;
        }

        UInt32 len = 0;
        UInt32 back = 0;

        if (fast_mode)
            optimumFast(mf, back, len);
        else
            optimumNormal(mf, back, len, static_cast<UInt32>(uncomp_size));

        encodeSymbol(mf, back, len, static_cast<UInt32>(uncomp_size));

        uncomp_size += len;
    }

    if (use_end_marker)
        encodeEndMarker(static_cast<UInt32>(uncomp_size));

    flushRangeCoder();
    return finish(Result::Finished);
}


/// The initialization.

bool LZMAEncoder::fillMatchFinderOptions(const LZMAOptions & options, MatchFinder::Options & mf_options)
{
    if (!isOptionsValid(options))
        return false;

    mf_options.before_size = OPTS;
    mf_options.dict_size = options.dict_size;
    mf_options.after_size = LOOP_INPUT_MAX;
    mf_options.match_len_max = MATCH_LEN_MAX;
    mf_options.nice_len = std::max(hashBytes(options.match_finder), options.nice_len);
    mf_options.type = options.match_finder;
    mf_options.depth = options.depth;
    return true;
}

void LZMAEncoder::resetLength(LengthProbabilities & probs_len, LengthPrices & prices, UInt32 num_pos_states)
{
    /// The probabilities were already reset, together with all the others.
    if (!fast_mode)
        for (UInt32 pos_state = 0; pos_state < num_pos_states; ++pos_state)
            updateLengthPrices(probs_len, prices, pos_state);
}

bool LZMAEncoder::reset(const LZMAOptions & options)
{
    if (!isOptionsValid(options))
        return false;

    pos_mask = (1U << options.pb) - 1;
    literal_context_bits = options.lc;
    literal_mask = literalMask(options.lc, options.lp);

    resetRangeCoder();

    state = STATE_LIT_LIT;
    for (UInt32 & rep : reps)
        rep = 0;

    probs.reset(options.lc, options.lp);

    resetLength(probs.match_len, match_len_prices, 1U << options.pb);
    resetLength(probs.rep_len, rep_len_prices, 1U << options.pb);

    /// Large values, so the tables of the prices are calculated before the first use.
    match_price_count = 0xFFFFFFFF / 2;
    align_price_count = 0xFFFFFFFF / 2;

    opts_end_index = 0;
    opts_current_index = 0;

    return true;
}

bool LZMAEncoder::init(const LZMAOptions & options, FilterID id, MatchFinder::Options & mf_options)
{
    if (!isOptionsValid(options))
        return false;

    switch (options.mode)
    {
        case Mode::Fast:
            fast_mode = true;
            break;

        case Mode::Normal:
        {
            fast_mode = false;

            if (options.dict_size > (1U << 30) + (1U << 29))
                return false;

            UInt32 log_size = 0;
            while ((1U << log_size) < options.dict_size)
                ++log_size;

            dist_table_size = log_size * 2;

            const UInt32 nice_len = std::max(hashBytes(options.match_finder), options.nice_len);
            match_len_prices.table_size = nice_len + 1 - MATCH_LEN_MIN;
            rep_len_prices.table_size = nice_len + 1 - MATCH_LEN_MIN;
            break;
        }
    }

    is_initialized = false;
    uncomp_size = 0;

    /// The end marker is always written in the plain LZMA1 stream, and never inside LZMA2.
    use_end_marker = id == FilterID::LZMA1;
    if (id == FilterID::LZMA1Ext)
        use_end_marker = options.allow_end_marker;

    if (!fillMatchFinderOptions(options, mf_options))
        return false;

    return reset(options);
}


/// The prices.

UInt32 LZMAEncoder::getLiteralPrice(UInt32 pos, UInt32 prev_byte, bool match_mode, UInt32 match_byte, UInt32 symbol) const
{
    const Probability * const coder = probs.literal + literalCoderOffset(literal_context_bits, literal_mask, pos, prev_byte);

    UInt32 price = 0;

    if (!match_mode)
    {
        price = bitTreePrice(coder, 8, symbol);
    }
    else
    {
        UInt32 offset = 0x100;
        symbol += 1U << 8;

        do
        {
            match_byte <<= 1;

            const UInt32 match_bit = match_byte & offset;
            const UInt32 coder_index = offset + match_bit + (symbol >> 8);
            const UInt32 bit = (symbol >> 7) & 1;
            price += bitPrice(coder[coder_index], bit);

            symbol <<= 1;
            offset &= ~(match_byte ^ symbol);
        } while (symbol < (1U << 16));
    }

    return price;
}

UInt32 LZMAEncoder::getShortRepPrice(UInt32 state_, UInt32 pos_state) const
{
    return bit0Price(probs.is_rep0[state_]) + bit0Price(probs.is_rep0_long[state_][pos_state]);
}

UInt32 LZMAEncoder::getPureRepPrice(UInt32 rep_index, UInt32 state_, UInt32 pos_state) const
{
    UInt32 price = 0;

    if (rep_index == 0)
    {
        price = bit0Price(probs.is_rep0[state_]);
        price += bit1Price(probs.is_rep0_long[state_][pos_state]);
    }
    else
    {
        price = bit1Price(probs.is_rep0[state_]);

        if (rep_index == 1)
        {
            price += bit0Price(probs.is_rep1[state_]);
        }
        else
        {
            price += bit1Price(probs.is_rep1[state_]);
            price += bitPrice(probs.is_rep2[state_], rep_index - 2);
        }
    }

    return price;
}

UInt32 LZMAEncoder::getRepPrice(UInt32 rep_index, UInt32 len, UInt32 state_, UInt32 pos_state) const
{
    return rep_len_prices.prices[pos_state][len - MATCH_LEN_MIN] + getPureRepPrice(rep_index, state_, pos_state);
}

UInt32 LZMAEncoder::getDistLenPrice(UInt32 dist, UInt32 len, UInt32 pos_state) const
{
    const UInt32 dist_state = distState(len);
    UInt32 price = 0;

    if (dist < FULL_DISTANCES)
    {
        price = dist_prices[dist_state][dist];
    }
    else
    {
        const UInt32 dist_slot = distSlot(dist);
        price = dist_slot_prices[dist_state][dist_slot] + align_prices[dist & ALIGN_MASK];
    }

    price += match_len_prices.prices[pos_state][len - MATCH_LEN_MIN];

    return price;
}

void LZMAEncoder::fillDistPrices()
{
    for (UInt32 dist_state = 0; dist_state < DIST_STATES; ++dist_state)
    {
        UInt32 * const slot_prices = dist_slot_prices[dist_state];

        /// The price of the distance slot.
        for (UInt32 dist_slot = 0; dist_slot < dist_table_size; ++dist_slot)
            slot_prices[dist_slot] = bitTreePrice(probs.dist_slot[dist_state], DIST_SLOT_BITS, dist_slot);

        /// For the big distances, the bits that are coded without the probabilities.
        for (UInt32 dist_slot = DIST_MODEL_END; dist_slot < dist_table_size; ++dist_slot)
            slot_prices[dist_slot] += directPrice(((dist_slot >> 1) - 1) - ALIGN_BITS);

        /// The distances that are fully described by the slot.
        for (UInt32 i = 0; i < DIST_MODEL_START; ++i)
            dist_prices[dist_state][i] = slot_prices[i];
    }

    /// The small distances that have a few more bits coded with the probabilities.
    for (UInt32 i = DIST_MODEL_START; i < FULL_DISTANCES; ++i)
    {
        const UInt32 dist_slot = distSlot(i);
        const UInt32 footer_bits = (dist_slot >> 1) - 1;
        const UInt32 base = (2 | (dist_slot & 1)) << footer_bits;
        const UInt32 price = bitTreeReversePrice(probs.dist_special + base - dist_slot - 1, footer_bits, i - base);

        for (UInt32 dist_state = 0; dist_state < DIST_STATES; ++dist_state)
            dist_prices[dist_state][i] = price + dist_slot_prices[dist_state][dist_slot];
    }

    match_price_count = 0;
}

void LZMAEncoder::fillAlignPrices()
{
    for (UInt32 i = 0; i < ALIGN_SIZE; ++i)
        align_prices[i] = bitTreeReversePrice(probs.dist_align, ALIGN_BITS, i);

    align_price_count = 0;
}


/// The fast way to choose the symbols.

void LZMAEncoder::optimumFast(MatchFinder & mf, UInt32 & back_res, UInt32 & len_res)
{
    const UInt32 nice_len = mf.nice_len;

    UInt32 len_main = 0;
    UInt32 count = 0;
    if (mf.read_ahead == 0)
    {
        len_main = mf.find(count, matches);
    }
    else
    {
        /// The matches were found by the previous call.
        len_main = longest_match_length;
        count = matches_count;
    }

    const UInt8 * buf = mf.ptr() - 1;
    const UInt32 buf_avail = std::min(mf.avail() + 1, MATCH_LEN_MAX);

    if (buf_avail < 2)
    {
        /// There is not enough input left to encode a match.
        back_res = 0xFFFFFFFF;
        len_res = 1;
        return;
    }

    /// Look for the repeated matches; prefer them if they are long enough.
    UInt32 rep_len = 0;
    UInt32 rep_index = 0;

    for (UInt32 i = 0; i < REPS; ++i)
    {
        const UInt8 * const buf_back = buf - reps[i] - 1;

        if (notEqual16(buf, buf_back))
            continue;

        const UInt32 len = commonPrefixLength(buf, buf_back, 2, buf_avail);

        if (len >= nice_len)
        {
            back_res = i;
            len_res = len;
            mf.skip(len - 1);
            return;
        }

        if (len > rep_len)
        {
            rep_index = i;
            rep_len = len;
        }
    }

    /// A long enough match is taken without looking further.
    if (len_main >= nice_len)
    {
        back_res = matches[count - 1].dist + REPS;
        len_res = len_main;
        mf.skip(len_main - 1);
        return;
    }

    UInt32 back_main = 0;
    if (len_main >= 2)
    {
        back_main = matches[count - 1].dist;

        /// A shorter match with a much smaller distance is better than a match that is longer by one byte.
        while (count > 1 && len_main == matches[count - 2].len + 1)
        {
            if (!((back_main >> 7) > matches[count - 2].dist))
                break;

            --count;
            len_main = matches[count - 1].len;
            back_main = matches[count - 1].dist;
        }

        if (len_main == 2 && back_main >= 0x80)
            len_main = 1;
    }

    if (rep_len >= 2)
    {
        if (rep_len + 1 >= len_main || (rep_len + 2 >= len_main && back_main > (1U << 9))
            || (rep_len + 3 >= len_main && back_main > (1U << 15)))
        {
            back_res = rep_index;
            len_res = rep_len;
            mf.skip(rep_len - 1);
            return;
        }
    }

    if (len_main < 2 || buf_avail <= 2)
    {
        back_res = 0xFFFFFFFF;
        len_res = 1;
        return;
    }

    /// Check if the next position has a better match: then the current byte becomes a literal.
    longest_match_length = mf.find(matches_count, matches);

    if (longest_match_length >= 2)
    {
        const UInt32 new_dist = matches[matches_count - 1].dist;

        if ((longest_match_length >= len_main && new_dist < back_main)
            || (longest_match_length == len_main + 1 && !((new_dist >> 7) > back_main))
            || (longest_match_length > len_main + 1)
            || (longest_match_length + 1 >= len_main && len_main >= 3 && ((back_main >> 7) > new_dist)))
        {
            back_res = 0xFFFFFFFF;
            len_res = 1;
            return;
        }
    }

    /// The same for the repeated matches at the next position.
    ++buf;

    const UInt32 limit = std::max<UInt32>(2, len_main - 1);

    for (UInt32 rep : reps)
    {
        if (memcmp(buf, buf - rep - 1, limit) == 0)
        {
            back_res = 0xFFFFFFFF;
            len_res = 1;
            return;
        }
    }

    back_res = back_main + REPS;
    len_res = len_main;
    mf.skip(len_main - 2);
}


/// The normal way to choose the symbols.

void LZMAEncoder::backward(UInt32 & len_res, UInt32 & back_res, UInt32 cur)
{
    /// Reverses the links, so the path can be followed from the beginning.
    opts_end_index = cur;

    UInt32 pos_mem = opts[cur].pos_prev;
    UInt32 back_mem = opts[cur].back_prev;

    do
    {
        if (opts[cur].prev_1_is_literal)
        {
            opts[pos_mem].back_prev = 0xFFFFFFFF;
            opts[pos_mem].prev_1_is_literal = false;
            opts[pos_mem].pos_prev = pos_mem - 1;

            if (opts[cur].prev_2)
            {
                opts[pos_mem - 1].prev_1_is_literal = false;
                opts[pos_mem - 1].pos_prev = opts[cur].pos_prev_2;
                opts[pos_mem - 1].back_prev = opts[cur].back_prev_2;
            }
        }

        const UInt32 pos_prev = pos_mem;
        const UInt32 back_cur = back_mem;

        back_mem = opts[pos_prev].back_prev;
        pos_mem = opts[pos_prev].pos_prev;

        opts[pos_prev].back_prev = back_cur;
        opts[pos_prev].pos_prev = cur;
        cur = pos_prev;
    } while (cur != 0);

    opts_current_index = opts[0].pos_prev;
    len_res = opts[0].pos_prev;
    back_res = opts[0].back_prev;
}

UInt32 LZMAEncoder::optimumNormalStart(MatchFinder & mf, UInt32 & back_res, UInt32 & len_res, UInt32 position)
{
    const UInt32 nice_len = mf.nice_len;

    UInt32 len_main = 0;
    UInt32 count = 0;

    if (mf.read_ahead == 0)
    {
        len_main = mf.find(count, matches);
    }
    else
    {
        len_main = longest_match_length;
        count = matches_count;
    }

    const UInt32 buf_avail = std::min(mf.avail() + 1, MATCH_LEN_MAX);
    if (buf_avail < 2)
    {
        back_res = 0xFFFFFFFF;
        len_res = 1;
        return 0xFFFFFFFF;
    }

    const UInt8 * const buf = mf.ptr() - 1;

    UInt32 rep_lens[REPS];
    UInt32 rep_max_index = 0;

    for (UInt32 i = 0; i < REPS; ++i)
    {
        const UInt8 * const buf_back = buf - reps[i] - 1;

        if (notEqual16(buf, buf_back))
        {
            rep_lens[i] = 0;
            continue;
        }

        rep_lens[i] = commonPrefixLength(buf, buf_back, 2, buf_avail);

        if (rep_lens[i] > rep_lens[rep_max_index])
            rep_max_index = i;
    }

    if (rep_lens[rep_max_index] >= nice_len)
    {
        back_res = rep_max_index;
        len_res = rep_lens[rep_max_index];
        mf.skip(len_res - 1);
        return 0xFFFFFFFF;
    }

    if (len_main >= nice_len)
    {
        back_res = matches[count - 1].dist + REPS;
        len_res = len_main;
        mf.skip(len_main - 1);
        return 0xFFFFFFFF;
    }

    const UInt8 current_byte = *buf;
    const UInt8 match_byte = *(buf - reps[0] - 1);

    if (len_main < 2 && current_byte != match_byte && rep_lens[rep_max_index] < 2)
    {
        back_res = 0xFFFFFFFF;
        len_res = 1;
        return 0xFFFFFFFF;
    }

    opts[0].state = state;

    const UInt32 pos_state = position & pos_mask;

    opts[1].price = bit0Price(probs.is_match[state][pos_state])
        + getLiteralPrice(position, buf[-1], !isLiteralState(state), match_byte, current_byte);

    opts[1].back_prev = 0xFFFFFFFF;
    opts[1].prev_1_is_literal = false;

    const UInt32 match_price = bit1Price(probs.is_match[state][pos_state]);
    const UInt32 rep_match_price = match_price + bit1Price(probs.is_rep[state]);

    if (match_byte == current_byte)
    {
        const UInt32 short_rep_price = rep_match_price + getShortRepPrice(state, pos_state);

        if (short_rep_price < opts[1].price)
        {
            opts[1].price = short_rep_price;
            opts[1].back_prev = 0;
            opts[1].prev_1_is_literal = false;
        }
    }

    const UInt32 len_end = std::max(len_main, rep_lens[rep_max_index]);

    if (len_end < 2)
    {
        back_res = opts[1].back_prev;
        len_res = 1;
        return 0xFFFFFFFF;
    }

    opts[1].pos_prev = 0;

    for (UInt32 i = 0; i < REPS; ++i)
        opts[0].backs[i] = reps[i];

    UInt32 len = len_end;
    do
    {
        opts[len].price = INFINITY_PRICE;
        --len;
    } while (len >= 2);

    for (UInt32 i = 0; i < REPS; ++i)
    {
        UInt32 rep_len = rep_lens[i];
        if (rep_len < 2)
            continue;

        const UInt32 price = rep_match_price + getPureRepPrice(i, state, pos_state);

        do
        {
            const UInt32 cur_and_len_price = price + rep_len_prices.prices[pos_state][rep_len - MATCH_LEN_MIN];

            if (cur_and_len_price < opts[rep_len].price)
            {
                opts[rep_len].price = cur_and_len_price;
                opts[rep_len].pos_prev = 0;
                opts[rep_len].back_prev = i;
                opts[rep_len].prev_1_is_literal = false;
            }
            --rep_len;
        } while (rep_len >= 2);
    }

    const UInt32 normal_match_price = match_price + bit0Price(probs.is_rep[state]);

    len = rep_lens[0] >= 2 ? rep_lens[0] + 1 : 2;
    if (len <= len_main)
    {
        UInt32 i = 0;
        while (len > matches[i].len)
            ++i;

        for (;; ++len)
        {
            const UInt32 dist = matches[i].dist;
            const UInt32 cur_and_len_price = normal_match_price + getDistLenPrice(dist, len, pos_state);

            if (cur_and_len_price < opts[len].price)
            {
                opts[len].price = cur_and_len_price;
                opts[len].pos_prev = 0;
                opts[len].back_prev = dist + REPS;
                opts[len].prev_1_is_literal = false;
            }

            if (len == matches[i].len)
            {
                ++i;
                if (i == count)
                    break;
            }
        }
    }

    return len_end;
}

UInt32 LZMAEncoder::optimumNormalStep(
    UInt32 * reps_, const UInt8 * buf, UInt32 len_end, UInt32 position, const UInt32 cur, const UInt32 nice_len, const UInt32 buf_avail_full)
{
    UInt32 count = matches_count;
    UInt32 new_len = longest_match_length;
    UInt32 pos_prev = opts[cur].pos_prev;
    UInt32 state_ = 0;

    if (opts[cur].prev_1_is_literal)
    {
        --pos_prev;

        if (opts[cur].prev_2)
        {
            state_ = opts[opts[cur].pos_prev_2].state;

            if (opts[cur].back_prev_2 < REPS)
                state_ = stateAfterLongRep(state_);
            else
                state_ = stateAfterMatch(state_);
        }
        else
        {
            state_ = opts[pos_prev].state;
        }

        state_ = stateAfterLiteral(state_);
    }
    else
    {
        state_ = opts[pos_prev].state;
    }

    if (pos_prev == cur - 1)
    {
        if (opts[cur].back_prev == 0)
            state_ = stateAfterShortRep(state_);
        else
            state_ = stateAfterLiteral(state_);
    }
    else
    {
        UInt32 pos = 0;
        if (opts[cur].prev_1_is_literal && opts[cur].prev_2)
        {
            pos_prev = opts[cur].pos_prev_2;
            pos = opts[cur].back_prev_2;
            state_ = stateAfterLongRep(state_);
        }
        else
        {
            pos = opts[cur].back_prev;
            if (pos < REPS)
                state_ = stateAfterLongRep(state_);
            else
                state_ = stateAfterMatch(state_);
        }

        if (pos < REPS)
        {
            reps_[0] = opts[pos_prev].backs[pos];

            UInt32 i = 0;
            for (i = 1; i <= pos; ++i)
                reps_[i] = opts[pos_prev].backs[i - 1];

            for (; i < REPS; ++i)
                reps_[i] = opts[pos_prev].backs[i];
        }
        else
        {
            reps_[0] = pos - REPS;

            for (UInt32 i = 1; i < REPS; ++i)
                reps_[i] = opts[pos_prev].backs[i - 1];
        }
    }

    opts[cur].state = state_;

    for (UInt32 i = 0; i < REPS; ++i)
        opts[cur].backs[i] = reps_[i];

    const UInt32 cur_price = opts[cur].price;

    const UInt8 current_byte = *buf;
    const UInt8 match_byte = *(buf - reps_[0] - 1);

    const UInt32 pos_state = position & pos_mask;

    const UInt32 cur_and_1_price = cur_price + bit0Price(probs.is_match[state_][pos_state])
        + getLiteralPrice(position, buf[-1], !isLiteralState(state_), match_byte, current_byte);

    bool next_is_literal = false;

    if (cur_and_1_price < opts[cur + 1].price)
    {
        opts[cur + 1].price = cur_and_1_price;
        opts[cur + 1].pos_prev = cur;
        opts[cur + 1].back_prev = 0xFFFFFFFF;
        opts[cur + 1].prev_1_is_literal = false;
        next_is_literal = true;
    }

    const UInt32 match_price = cur_price + bit1Price(probs.is_match[state_][pos_state]);
    const UInt32 rep_match_price = match_price + bit1Price(probs.is_rep[state_]);

    if (match_byte == current_byte && !(opts[cur + 1].pos_prev < cur && opts[cur + 1].back_prev == 0))
    {
        const UInt32 short_rep_price = rep_match_price + getShortRepPrice(state_, pos_state);

        if (short_rep_price <= opts[cur + 1].price)
        {
            opts[cur + 1].price = short_rep_price;
            opts[cur + 1].pos_prev = cur;
            opts[cur + 1].back_prev = 0;
            opts[cur + 1].prev_1_is_literal = false;
            next_is_literal = true;
        }
    }

    if (buf_avail_full < 2)
        return len_end;

    const UInt32 buf_avail = std::min(buf_avail_full, nice_len);

    if (!next_is_literal && match_byte != current_byte)
    {
        /// Try a literal followed by a repeated match with the latest distance.
        const UInt8 * const buf_back = buf - reps_[0] - 1;
        const UInt32 limit = std::min(buf_avail_full, nice_len + 1);

        const UInt32 len_test = commonPrefixLength(buf, buf_back, 1, limit) - 1;

        if (len_test >= 2)
        {
            UInt32 state_2 = stateAfterLiteral(state_);

            const UInt32 pos_state_next = (position + 1) & pos_mask;
            const UInt32 next_rep_match_price
                = cur_and_1_price + bit1Price(probs.is_match[state_2][pos_state_next]) + bit1Price(probs.is_rep[state_2]);

            const UInt32 offset = cur + 1 + len_test;

            while (len_end < offset)
            {
                ++len_end;
                opts[len_end].price = INFINITY_PRICE;
            }

            const UInt32 cur_and_len_price = next_rep_match_price + getRepPrice(0, len_test, state_2, pos_state_next);

            if (cur_and_len_price < opts[offset].price)
            {
                opts[offset].price = cur_and_len_price;
                opts[offset].pos_prev = cur + 1;
                opts[offset].back_prev = 0;
                opts[offset].prev_1_is_literal = true;
                opts[offset].prev_2 = false;
            }
        }
    }

    UInt32 start_len = 2;

    for (UInt32 rep_index = 0; rep_index < REPS; ++rep_index)
    {
        const UInt8 * const buf_back = buf - reps_[rep_index] - 1;
        if (notEqual16(buf, buf_back))
            continue;

        UInt32 len_test = commonPrefixLength(buf, buf_back, 2, buf_avail);

        while (len_end < cur + len_test)
        {
            ++len_end;
            opts[len_end].price = INFINITY_PRICE;
        }

        const UInt32 len_test_temp = len_test;
        const UInt32 price = rep_match_price + getPureRepPrice(rep_index, state_, pos_state);

        do
        {
            const UInt32 cur_and_len_price = price + rep_len_prices.prices[pos_state][len_test - MATCH_LEN_MIN];

            if (cur_and_len_price < opts[cur + len_test].price)
            {
                opts[cur + len_test].price = cur_and_len_price;
                opts[cur + len_test].pos_prev = cur;
                opts[cur + len_test].back_prev = rep_index;
                opts[cur + len_test].prev_1_is_literal = false;
            }
            --len_test;
        } while (len_test >= 2);

        len_test = len_test_temp;

        if (rep_index == 0)
            start_len = len_test + 1;

        /// Try the repeated match, a literal, and the same repeated match again.
        UInt32 len_test_2 = len_test + 1;
        const UInt32 limit = std::min(buf_avail_full, len_test_2 + nice_len);
        if (len_test_2 < limit)
            len_test_2 = commonPrefixLength(buf, buf_back, len_test_2, limit);

        len_test_2 -= len_test + 1;

        if (len_test_2 >= 2)
        {
            UInt32 state_2 = stateAfterLongRep(state_);

            UInt32 pos_state_next = (position + len_test) & pos_mask;

            const UInt32 cur_and_len_literal_price = price + rep_len_prices.prices[pos_state][len_test - MATCH_LEN_MIN]
                + bit0Price(probs.is_match[state_2][pos_state_next])
                + getLiteralPrice(position + len_test, buf[len_test - 1], true, buf_back[len_test], buf[len_test]);

            state_2 = stateAfterLiteral(state_2);

            pos_state_next = (position + len_test + 1) & pos_mask;

            const UInt32 next_rep_match_price
                = cur_and_len_literal_price + bit1Price(probs.is_match[state_2][pos_state_next]) + bit1Price(probs.is_rep[state_2]);

            const UInt32 offset = cur + len_test + 1 + len_test_2;

            while (len_end < offset)
            {
                ++len_end;
                opts[len_end].price = INFINITY_PRICE;
            }

            const UInt32 cur_and_len_price = next_rep_match_price + getRepPrice(0, len_test_2, state_2, pos_state_next);

            if (cur_and_len_price < opts[offset].price)
            {
                opts[offset].price = cur_and_len_price;
                opts[offset].pos_prev = cur + len_test + 1;
                opts[offset].back_prev = 0;
                opts[offset].prev_1_is_literal = true;
                opts[offset].prev_2 = true;
                opts[offset].pos_prev_2 = cur;
                opts[offset].back_prev_2 = rep_index;
            }
        }
    }

    if (new_len > buf_avail)
    {
        new_len = buf_avail;

        count = 0;
        while (new_len > matches[count].len)
            ++count;

        matches[count].len = new_len;
        ++count;
    }

    if (new_len >= start_len)
    {
        const UInt32 normal_match_price = match_price + bit0Price(probs.is_rep[state_]);

        while (len_end < cur + new_len)
        {
            ++len_end;
            opts[len_end].price = INFINITY_PRICE;
        }

        UInt32 i = 0;
        while (start_len > matches[i].len)
            ++i;

        for (UInt32 len_test = start_len;; ++len_test)
        {
            const UInt32 cur_back = matches[i].dist;
            UInt32 cur_and_len_price = normal_match_price + getDistLenPrice(cur_back, len_test, pos_state);

            if (cur_and_len_price < opts[cur + len_test].price)
            {
                opts[cur + len_test].price = cur_and_len_price;
                opts[cur + len_test].pos_prev = cur;
                opts[cur + len_test].back_prev = cur_back + REPS;
                opts[cur + len_test].prev_1_is_literal = false;
            }

            if (len_test == matches[i].len)
            {
                /// Try the match, a literal, and a repeated match with the same distance.
                const UInt8 * const buf_back = buf - cur_back - 1;
                UInt32 len_test_2 = len_test + 1;
                const UInt32 limit = std::min(buf_avail_full, len_test_2 + nice_len);

                if (len_test_2 < limit)
                    len_test_2 = commonPrefixLength(buf, buf_back, len_test_2, limit);

                len_test_2 -= len_test + 1;

                if (len_test_2 >= 2)
                {
                    UInt32 state_2 = stateAfterMatch(state_);
                    UInt32 pos_state_next = (position + len_test) & pos_mask;

                    const UInt32 cur_and_len_literal_price = cur_and_len_price + bit0Price(probs.is_match[state_2][pos_state_next])
                        + getLiteralPrice(position + len_test, buf[len_test - 1], true, buf_back[len_test], buf[len_test]);

                    state_2 = stateAfterLiteral(state_2);
                    pos_state_next = (pos_state_next + 1) & pos_mask;

                    const UInt32 next_rep_match_price
                        = cur_and_len_literal_price + bit1Price(probs.is_match[state_2][pos_state_next]) + bit1Price(probs.is_rep[state_2]);

                    const UInt32 offset = cur + len_test + 1 + len_test_2;

                    while (len_end < offset)
                    {
                        ++len_end;
                        opts[len_end].price = INFINITY_PRICE;
                    }

                    cur_and_len_price = next_rep_match_price + getRepPrice(0, len_test_2, state_2, pos_state_next);

                    if (cur_and_len_price < opts[offset].price)
                    {
                        opts[offset].price = cur_and_len_price;
                        opts[offset].pos_prev = cur + len_test + 1;
                        opts[offset].back_prev = 0;
                        opts[offset].prev_1_is_literal = true;
                        opts[offset].prev_2 = true;
                        opts[offset].pos_prev_2 = cur;
                        opts[offset].back_prev_2 = cur_back + REPS;
                    }
                }

                ++i;
                if (i == count)
                    break;
            }
        }
    }

    return len_end;
}

void LZMAEncoder::optimumNormal(MatchFinder & mf, UInt32 & back_res, UInt32 & len_res, UInt32 position)
{
    /// If the previous call has found a sequence of several symbols, return them one by one.
    if (opts_end_index != opts_current_index)
    {
        len_res = opts[opts_current_index].pos_prev - opts_current_index;
        back_res = opts[opts_current_index].back_prev;
        opts_current_index = opts[opts_current_index].pos_prev;
        return;
    }

    /// The tables of the prices are updated only between the sequences, when the match finder has not run ahead.
    if (mf.read_ahead == 0)
    {
        if (match_price_count >= (1U << 7))
            fillDistPrices();

        if (align_price_count >= ALIGN_SIZE)
            fillAlignPrices();
    }

    UInt32 len_end = optimumNormalStart(mf, back_res, len_res, position);
    if (len_end == 0xFFFFFFFF)
        return;

    UInt32 local_reps[REPS];
    memcpy(local_reps, reps, sizeof(local_reps));

    UInt32 cur = 0;
    for (cur = 1; cur < len_end; ++cur)
    {
        longest_match_length = mf.find(matches_count, matches);

        if (longest_match_length >= mf.nice_len)
            break;

        len_end = optimumNormalStep(
            local_reps, mf.ptr() - 1, len_end, position + cur, cur, mf.nice_len, std::min(mf.avail() + 1, OPTS - 1 - cur));
    }

    backward(len_res, back_res, cur);
}

}
