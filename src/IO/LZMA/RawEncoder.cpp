#include <IO/LZMA/RawEncoder.h>

#include <algorithm>
#include <cstring>


namespace DB::LZMA
{

namespace
{

/// The window is moved a bit earlier than it becomes full, so there is always room for the bytes kept by the filters.
constexpr UInt32 WINDOW_SLACK = 256;

constexpr size_t LZMA1_BUFFER_SIZE = 1 << 16;

bool isEncoderDictSizeValid(UInt32 dict_size)
{
    return dict_size >= DICT_SIZE_MIN && dict_size <= (1U << 30) + (1U << 29);
}

}


bool LZMAOptions::setPreset(UInt32 preset)
{
    const UInt32 level = preset & PRESET_LEVEL_MASK;
    const UInt32 flags = preset & ~PRESET_LEVEL_MASK;

    if (level > 9 || (flags & ~PRESET_EXTREME))
        return false;

    lc = 3;
    lp = 0;
    pb = 2;

    static constexpr UInt8 dict_pow2[] = {18, 20, 21, 22, 22, 23, 23, 24, 25, 26};
    dict_size = 1U << dict_pow2[level];

    if (level <= 3)
    {
        mode = Mode::Fast;
        match_finder = level == 0 ? MatchFinderType::HC3 : MatchFinderType::HC4;
        nice_len = level <= 1 ? 128 : 273;
        static constexpr UInt8 depths[] = {4, 8, 24, 48};
        depth = depths[level];
    }
    else
    {
        mode = Mode::Normal;
        match_finder = MatchFinderType::BT4;
        nice_len = level == 4 ? 16 : (level == 5 ? 32 : 64);
        depth = 0;
    }

    if (flags & PRESET_EXTREME)
    {
        mode = Mode::Normal;
        match_finder = MatchFinderType::BT4;
        if (level == 3 || level == 5)
        {
            nice_len = 192;
            depth = 0;
        }
        else
        {
            nice_len = 273;
            depth = 512;
        }
    }

    return true;
}


Status RawEncoder::init(const FilterChain & chain)
{
    if (!chain.isValid())
        return Status::OptionsError;

    const Filter & last = chain.filters[chain.size - 1];
    is_lzma2 = last.id == FilterID::LZMA2;
    options = last.lzma;

    if (!isEncoderDictSizeValid(options.dict_size))
        return Status::OptionsError;

    if (!filters.init(chain.filters, chain.size - 1, true))
        return Status::OptionsError;

    if (!lzma)
        lzma = std::make_unique_for_overwrite<LZMAEncoder>();

    MatchFinder::Options mf_options;
    if (!lzma->init(options, last.id, mf_options))
        return Status::OptionsError;

    if (is_lzma2)
    {
        /// An uncompressed chunk is copied from the window, so the window has to keep at least one chunk.
        if (mf_options.before_size + mf_options.dict_size < LZMA2_CHUNK_MAX)
            mf_options.before_size = LZMA2_CHUNK_MAX - mf_options.dict_size;
    }

    if (!mf.init(mf_options))
        return Status::OptionsError;

    const size_t capacity = is_lzma2 ? LZMA2_HEADER_MAX + LZMA2_CHUNK_MAX : LZMA1_BUFFER_SIZE;
    if (buf_capacity != capacity)
    {
        buf = std::make_unique_for_overwrite<UInt8[]>(capacity);
        buf_capacity = capacity;
    }

    sequence = Sequence::Init;
    need_properties = true;
    need_state_reset = false;
    need_dictionary_reset = true;
    uncompressed_size = 0;
    compressed_size = 0;
    buf_pos = 0;

    lzma1_size = 0;
    lzma1_pos = 0;
    lzma1_finished = false;

    return Status::Ok;
}

UInt64 RawEncoder::memoryUsage(const FilterChain & chain)
{
    if (!chain.isValid())
        return UNKNOWN_SIZE;

    const Filter & last = chain.filters[chain.size - 1];
    if (!isEncoderDictSizeValid(last.lzma.dict_size))
        return UNKNOWN_SIZE;

    MatchFinder::Options mf_options;
    if (!LZMAEncoder::fillMatchFinderOptions(last.lzma, mf_options))
        return UNKNOWN_SIZE;

    UInt64 mf_usage = MatchFinder::memoryUsage(mf_options);
    if (mf_usage == UNKNOWN_SIZE)
        return UNKNOWN_SIZE;

    return 32768 + mf_usage + sizeof(LZMAEncoder) + sizeof(RawEncoder) + LZMA2_HEADER_MAX + LZMA2_CHUNK_MAX + (chain.size - 1) * 1024;
}

void RawEncoder::fillWindow(const UInt8 *& in, const UInt8 * in_end, Action action)
{
    /// Moving the window earlier or later does not change the result.
    if (mf.read_pos >= mf.size - mf.keep_size_after - WINDOW_SLACK)
        mf.moveWindow();

    UInt8 * const dst = mf.buffer + mf.write_pos;
    UInt8 * pos = dst + filters.putTails(dst);

    const size_t to_copy = std::min<size_t>(in_end - in, mf.buffer + mf.size - pos);
    memcpy(pos, in, to_copy);
    in += to_copy;
    pos += to_copy;

    const bool input_finished = action == Action::Finish && in == in_end;

    /// The bytes that the filters could not process yet are not visible to the encoder.
    UInt8 * const end = filters.apply(dst, pos, input_finished);
    mf.write_pos = static_cast<UInt32>(end - mf.buffer);

    /// The comparison of the matches can read a few bytes after the end of the data.
    memset(mf.buffer + mf.write_pos, 0, MATCH_FINDER_PADDING);

    if (input_finished)
    {
        mf.finishing = true;
        mf.read_limit = mf.write_pos;
    }
    else if (mf.write_pos > mf.keep_size_after)
    {
        /// The encoder looks ahead, so it does not process the latest bytes until more data arrives.
        mf.read_limit = mf.write_pos - mf.keep_size_after;
    }

    mf.processPending();
}

Status RawEncoder::encode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action)
{
    while (out != out_end && (in != in_end || action != Action::Run))
    {
        if (!mf.finishing && mf.read_pos >= mf.read_limit)
            fillWindow(in, in_end, action);

        Status status = encodeFromWindow(out, out_end);
        if (status != Status::Ok)
            return status;
    }

    return Status::Ok;
}

Status RawEncoder::encodeFromWindow(UInt8 *& out, UInt8 * out_end)
{
    return is_lzma2 ? encodeLZMA2(out, out_end) : encodeLZMA1(out, out_end);
}

Status RawEncoder::encodeLZMA1(UInt8 *& out, UInt8 * out_end)
{
    while (true)
    {
        const size_t to_copy = std::min<size_t>(out_end - out, lzma1_size - lzma1_pos);
        memcpy(out, buf.get() + lzma1_pos, to_copy);
        out += to_copy;
        lzma1_pos += to_copy;

        if (lzma1_pos < lzma1_size)
            return Status::Ok;

        if (lzma1_finished)
            return Status::StreamEnd;

        lzma1_pos = 0;
        lzma1_size = 0;

        LZMAEncoder::Result result = lzma->encode(mf, buf.get(), lzma1_size, buf_capacity, LZMAEncoder::NO_LIMIT);

        if (result == LZMAEncoder::Result::Finished)
        {
            lzma1_finished = true;
        }
        else if (lzma1_size == 0)
        {
            if (result == LZMAEncoder::Result::NeedInput)
                return Status::Ok;

            /// The range coder holds back more bytes than the buffer can take: a very long run of carries.
            const size_t new_capacity = buf_capacity * 2 + lzma->pendingBytes();
            buf = std::make_unique_for_overwrite<UInt8[]>(new_capacity);
            buf_capacity = new_capacity;
        }
    }
}

void RawEncoder::writeLZMA2Header()
{
    /// The header is written right before the compressed data, and its size depends on whether the properties are needed.
    size_t pos = 0;

    if (need_properties)
    {
        pos = 0;

        if (need_dictionary_reset)
            buf[pos] = 0x80 + (3 << 5);
        else
            buf[pos] = 0x80 + (2 << 5);
    }
    else
    {
        pos = 1;

        if (need_state_reset)
            buf[pos] = 0x80 + (1 << 5);
        else
            buf[pos] = 0x80;
    }

    buf_pos = pos;

    size_t size = uncompressed_size - 1;
    buf[pos] = static_cast<UInt8>(buf[pos] + (size >> 16));
    ++pos;
    buf[pos] = static_cast<UInt8>((size >> 8) & 0xFF);
    ++pos;
    buf[pos] = static_cast<UInt8>(size & 0xFF);
    ++pos;

    size = compressed_size - 1;
    buf[pos] = static_cast<UInt8>(size >> 8);
    ++pos;
    buf[pos] = static_cast<UInt8>(size & 0xFF);
    ++pos;

    if (need_properties)
        buf[pos] = static_cast<UInt8>((options.pb * 5 + options.lp) * 9 + options.lc);

    need_properties = false;
    need_state_reset = false;
    need_dictionary_reset = false;

    /// From now on this is the end of the data in the buffer.
    compressed_size += LZMA2_HEADER_MAX;
}

void RawEncoder::writeLZMA2UncompressedHeader()
{
    if (need_dictionary_reset)
        buf[0] = 1;
    else
        buf[0] = 2;

    need_dictionary_reset = false;

    buf[1] = static_cast<UInt8>((uncompressed_size - 1) >> 8);
    buf[2] = static_cast<UInt8>((uncompressed_size - 1) & 0xFF);

    buf_pos = 0;
}

Status RawEncoder::encodeLZMA2(UInt8 *& out, UInt8 * out_end)
{
    while (out != out_end)
    {
        switch (sequence)
        {
            case Sequence::Init:
            {
                if (mf.unencoded() == 0)
                {
                    /// The end marker of LZMA2.
                    if (mf.finishing)
                    {
                        *out = 0;
                        ++out;
                    }
                    return mf.finishing ? Status::StreamEnd : Status::Ok;
                }

                if (need_state_reset)
                    lzma->reset(options);

                uncompressed_size = 0;
                compressed_size = 0;
                sequence = Sequence::LZMAEncode;
                [[fallthrough]];
            }

            case Sequence::LZMAEncode:
            {
                /// How much more uncompressed data the chunk can take.
                const UInt32 left = LZMA2_UNCOMPRESSED_MAX - static_cast<UInt32>(uncompressed_size);
                UInt32 limit = 0;

                if (left < mf.match_len_max)
                    limit = 0;
                else
                    limit = mf.read_pos - mf.read_ahead + left - mf.match_len_max;

                const UInt32 read_start = mf.read_pos - mf.read_ahead;

                LZMAEncoder::Result result = lzma->encode(mf, buf.get() + LZMA2_HEADER_MAX, compressed_size, LZMA2_CHUNK_MAX, limit);

                uncompressed_size += mf.read_pos - mf.read_ahead - read_start;

                if (result != LZMAEncoder::Result::Finished)
                    return Status::Ok;

                /// If the chunk did not become smaller, it is stored as is.
                if (compressed_size >= uncompressed_size)
                {
                    uncompressed_size += mf.read_ahead;
                    mf.read_ahead = 0;
                    writeLZMA2UncompressedHeader();
                    need_state_reset = true;
                    sequence = Sequence::UncompressedHeader;
                    break;
                }

                writeLZMA2Header();
                sequence = Sequence::LZMACopy;
                [[fallthrough]];
            }

            case Sequence::LZMACopy:
            {
                const size_t to_copy = std::min<size_t>(out_end - out, compressed_size - buf_pos);
                memcpy(out, buf.get() + buf_pos, to_copy);
                out += to_copy;
                buf_pos += to_copy;
                if (buf_pos != compressed_size)
                    return Status::Ok;

                sequence = Sequence::Init;
                break;
            }

            case Sequence::UncompressedHeader:
            {
                const size_t to_copy = std::min<size_t>(out_end - out, LZMA2_HEADER_UNCOMPRESSED - buf_pos);
                memcpy(out, buf.get() + buf_pos, to_copy);
                out += to_copy;
                buf_pos += to_copy;
                if (buf_pos != LZMA2_HEADER_UNCOMPRESSED)
                    return Status::Ok;

                sequence = Sequence::UncompressedCopy;
                [[fallthrough]];
            }

            case Sequence::UncompressedCopy:
            {
                /// The data is still in the window, right before the current position.
                const size_t to_copy = std::min<size_t>(out_end - out, uncompressed_size);
                memcpy(out, mf.buffer + mf.read_pos - uncompressed_size, to_copy);
                out += to_copy;
                uncompressed_size -= to_copy;
                if (uncompressed_size != 0)
                    return Status::Ok;

                sequence = Sequence::Init;
                break;
            }
        }
    }

    return Status::Ok;
}

}
