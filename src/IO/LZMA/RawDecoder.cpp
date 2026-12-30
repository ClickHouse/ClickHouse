#include <IO/LZMA/RawDecoder.h>

#include <algorithm>
#include <cstring>


namespace DB::LZMA
{

Status RawDecoder::init(const FilterChain & chain)
{
    if (!chain.isValid())
        return Status::OptionsError;

    const Filter & last = chain.filters[chain.size - 1];

    /// Free the dictionary of the previous block before allocating the new one,
    /// so that the memory of two dictionaries is not used at the same time.
    lz.reset();

    switch (last.id)
    {
        case FilterID::LZMA2:
            lz = std::make_unique<LZMA2Decoder>(last.lzma, memory);
            break;
        case FilterID::LZMA1:
            lz = std::make_unique<LZMA1Decoder>(last.lzma, false, memory);
            break;
        case FilterID::LZMA1Ext:
            lz = std::make_unique<LZMA1Decoder>(last.lzma, true, memory);
            break;
        default:
            return Status::OptionsError;
    }

    const size_t num_filters = chain.size - 1;
    Filter reversed[InPlaceFilterChain::MAX_FILTERS];
    for (size_t i = 0; i < num_filters; ++i)
        reversed[i] = chain.filters[num_filters - 1 - i];
    if (!filters.init(reversed, num_filters, false))
        return Status::OptionsError;

    lz_finished = false;
    pending_pos = 0;
    pending_size = 0;
    if (num_filters && !pending)
        pending = std::make_unique_for_overwrite<UInt8[]>(PENDING_BUFFER_SIZE);

    return Status::Ok;
}

UInt64 RawDecoder::memoryUsage(const FilterChain & chain)
{
    if (!chain.isValid())
        return UNKNOWN_SIZE;

    /// The same base value as in liblzma, so the limits behave similarly.
    UInt64 result = 32768;
    result += DictionaryDecoder::memoryUsage(chain.filters[chain.size - 1].lzma.dict_size) + LZMA_DECODER_MEMORY_USAGE;
    if (chain.filters[chain.size - 1].id == FilterID::LZMA2)
        result += 160;
    result += (chain.size - 1) * 1024;
    return result;
}

Status RawDecoder::decodeStep(const UInt8 *& in, const UInt8 * in_end, UInt8 * dst, UInt8 * dst_end, size_t & produced)
{
    UInt8 * pos = dst + filters.putTails(dst);

    /// In case of an error, the data that was decoded before it is still processed and returned.
    Status status = lz->decode(in, in_end, pos, dst_end);
    if (status == Status::StreamEnd)
        lz_finished = true;

    UInt8 * end = filters.apply(dst, pos, lz_finished);
    produced = static_cast<size_t>(end - dst);
    return status;
}

Status RawDecoder::decode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end)
{
    if (filters.size() == 0)
        return lz->decode(in, in_end, out, out_end);

    while (true)
    {
        if (pending_pos < pending_size)
        {
            size_t size = std::min<size_t>(pending_size - pending_pos, out_end - out);
            memcpy(out, pending.get() + pending_pos, size);
            out += size;
            pending_pos += size;
            if (pending_pos < pending_size)
                return Status::Ok;
        }

        if (lz_finished)
            return Status::StreamEnd;

        const UInt8 * const in_before = in;
        size_t produced = 0;
        Status status = Status::Ok;

        if (static_cast<size_t>(out_end - out) >= MIN_DIRECT_OUTPUT)
        {
            status = decodeStep(in, in_end, out, out_end, produced);
            out += produced;
        }
        else
        {
            /// Even if there is no room in the output at all, the decoder may need to read the end of the stream.
            status = decodeStep(in, in_end, pending.get(), pending.get() + PENDING_BUFFER_SIZE, produced);
            pending_pos = 0;
            pending_size = produced;
        }

        if (status != Status::Ok && status != Status::StreamEnd)
        {
            /// Return as much as possible of what was decoded before the error.
            size_t size = std::min<size_t>(pending_size - pending_pos, out_end - out);
            memcpy(out, pending.get() + pending_pos, size);
            out += size;
            pending_pos += size;
            return status;
        }

        if (status == Status::Ok && in == in_before && produced == 0)
            return Status::Ok;

        if (status == Status::Ok && out == out_end && pending_pos == pending_size)
            return Status::Ok;
    }
}

}
