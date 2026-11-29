#include <IO/LZMA/Check.h>
#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/RawEncoder.h>
#include <IO/LZMA/XZFormat.h>

#include <base/unaligned.h>

#include <algorithm>
#include <cstring>
#include <vector>


namespace DB::LZMA
{

namespace
{

/// Copies as much as possible from the buffer of an element of the format to the output.
void flushBuffer(const UInt8 * buffer, size_t & pos, size_t size, UInt8 *& out, UInt8 * out_end)
{
    size_t to_copy = std::min<size_t>(out_end - out, size - pos);
    memcpy(out, buffer + pos, to_copy);
    out += to_copy;
    pos += to_copy;
}


/// The `.xz` format: the header, the blocks, the index, the footer.
class StreamEncoder final : public Coder
{
public:
    Status init(const FilterChain & filters_, CheckType check_)
    {
        filters = filters_;
        check_id = static_cast<UInt8>(check_);

        /// The encoder of the first block is created right away to report the unsupported options early.
        Status status = raw.init(filters);
        if (status != Status::Ok)
            return status;
        block_encoder_is_initialized = true;

        block.filters = filters;
        block.compressed_size = UNKNOWN_SIZE;
        block.uncompressed_size = UNKNOWN_SIZE;
        if (!encodeBlockHeader(block, buffer))
            return Status::OptionsError;

        StreamFlags flags;
        flags.check = check_id;
        encodeStreamHeader(flags, buffer);
        buffer_size = STREAM_HEADER_SIZE;
        buffer_pos = 0;
        sequence = Sequence::StreamHeader;

        memory_usage = RawEncoder::memoryUsage(filters);
        return Status::Ok;
    }

    UInt64 memoryUsage() const override { return memory_usage; }

private:
    enum class Sequence : UInt8
    {
        StreamHeader,
        BlockInit,
        BlockHeader,
        BlockEncode,
        BlockPadding,
        BlockCheck,
        Index,
        StreamFooter,
    };

    struct IndexRecord
    {
        UInt64 unpadded_size;
        UInt64 uncompressed_size;
    };

    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action) override
    {
        while (out != out_end)
        {
            switch (sequence)
            {
                case Sequence::StreamHeader:
                case Sequence::BlockHeader:
                case Sequence::StreamFooter:
                {
                    flushBuffer(buffer, buffer_pos, buffer_size, out, out_end);
                    if (buffer_pos < buffer_size)
                        return Status::Ok;

                    if (sequence == Sequence::StreamFooter)
                        return Status::StreamEnd;

                    buffer_pos = 0;
                    sequence = sequence == Sequence::StreamHeader ? Sequence::BlockInit : Sequence::BlockEncode;
                    break;
                }

                case Sequence::BlockInit:
                {
                    if (in == in_end)
                    {
                        /// If there is no more input, the block is not started: an empty stream has no blocks.
                        if (action != Action::Finish)
                            return Status::Ok;

                        encodeIndex();
                        sequence = Sequence::Index;
                        break;
                    }

                    if (!block_encoder_is_initialized)
                    {
                        Status status = raw.init(filters);
                        if (status != Status::Ok)
                            return status;
                    }
                    block_encoder_is_initialized = false;

                    /// The sizes are not known in advance, so they are not written to the header.
                    block.filters = filters;
                    block.compressed_size = UNKNOWN_SIZE;
                    block.uncompressed_size = UNKNOWN_SIZE;
                    if (!encodeBlockHeader(block, buffer))
                        return Status::ProgramError;

                    buffer_size = block.header_size;
                    compressed_size = 0;
                    uncompressed_size = 0;
                    check.init(check_id);
                    sequence = Sequence::BlockHeader;
                    break;
                }

                case Sequence::BlockEncode:
                {
                    const UInt8 * const in_start = in;
                    UInt8 * const out_start = out;

                    Status status = raw.encode(in, in_end, out, out_end, action);

                    const size_t in_used = static_cast<size_t>(in - in_start);
                    compressed_size += static_cast<size_t>(out - out_start);
                    uncompressed_size += in_used;

                    if (compressed_size > UNPADDED_SIZE_MAX - BLOCK_HEADER_SIZE_MAX - Check::MAX_SIZE || uncompressed_size > VLI_MAX)
                        return Status::DataError;

                    if (in_used)
                        check.update(in_start, in_used);

                    if (status != Status::StreamEnd)
                        return status;

                    sequence = Sequence::BlockPadding;
                    padded_size = compressed_size;
                    [[fallthrough]];
                }

                case Sequence::BlockPadding:
                {
                    while (padded_size & 3)
                    {
                        if (out == out_end)
                            return Status::Ok;
                        *out = 0x00;
                        ++out;
                        ++padded_size;
                    }

                    check.finish(buffer);
                    buffer_size = Check::size(check_id);
                    buffer_pos = 0;
                    sequence = Sequence::BlockCheck;
                    [[fallthrough]];
                }

                case Sequence::BlockCheck:
                {
                    flushBuffer(buffer, buffer_pos, buffer_size, out, out_end);
                    if (buffer_pos < buffer_size)
                        return Status::Ok;
                    buffer_pos = 0;

                    index.push_back({block.header_size + compressed_size + Check::size(check_id), uncompressed_size});
                    sequence = Sequence::BlockInit;
                    break;
                }

                case Sequence::Index:
                {
                    flushBuffer(index_data.data(), buffer_pos, index_data.size(), out, out_end);
                    if (buffer_pos < index_data.size())
                        return Status::Ok;

                    StreamFlags flags;
                    flags.check = check_id;
                    flags.backward_size = index_data.size();
                    encodeStreamFooter(flags, buffer);
                    buffer_size = STREAM_HEADER_SIZE;
                    buffer_pos = 0;
                    sequence = Sequence::StreamFooter;
                    break;
                }
            }
        }

        return Status::Ok;
    }

    void encodeIndex()
    {
        index_data.clear();
        index_data.push_back(INDEX_INDICATOR);

        UInt8 vli[VLI_BYTES_MAX];
        size_t size = encodeVLI(index.size(), vli);
        index_data.insert(index_data.end(), vli, vli + size);

        for (const IndexRecord & record : index)
        {
            size = encodeVLI(record.unpadded_size, vli);
            index_data.insert(index_data.end(), vli, vli + size);
            size = encodeVLI(record.uncompressed_size, vli);
            index_data.insert(index_data.end(), vli, vli + size);
        }

        while (index_data.size() & 3)
            index_data.push_back(0x00);

        UInt32 crc = crc32(index_data.data(), index_data.size());
        UInt8 crc_bytes[4];
        unalignedStoreLittleEndian<UInt32>(crc_bytes, crc);
        index_data.insert(index_data.end(), crc_bytes, crc_bytes + 4);

        buffer_pos = 0;
    }

    FilterChain filters;
    UInt8 check_id = 0;
    UInt64 memory_usage = 0;

    Sequence sequence = Sequence::StreamHeader;
    bool block_encoder_is_initialized = false;

    RawEncoder raw;
    BlockHeader block;
    Check check;

    UInt64 compressed_size = 0;
    UInt64 uncompressed_size = 0;
    UInt64 padded_size = 0;

    std::vector<IndexRecord> index;
    std::vector<UInt8> index_data;

    size_t buffer_pos = 0;
    size_t buffer_size = 0;
    UInt8 buffer[BLOCK_HEADER_SIZE_MAX];
};


/// The `.lzma` format: 13 bytes of the header, then the LZMA1 stream with the end marker.
class AloneEncoder final : public Coder
{
public:
    Status init(const LZMAOptions & options)
    {
        if (!isLcLpPbValid(options.lc, options.lp, options.pb))
            return Status::OptionsError;
        header[0] = static_cast<UInt8>((options.pb * 5 + options.lp) * 9 + options.lc);

        if (options.dict_size < DICT_SIZE_MIN)
            return Status::OptionsError;

        /// The dictionary size is rounded up to 2^n or 2^n + 2^(n-1): the decoders can refuse other values.
        UInt32 d = options.dict_size - 1;
        d |= d >> 2;
        d |= d >> 3;
        d |= d >> 4;
        d |= d >> 8;
        d |= d >> 16;
        if (d != 0xFFFFFFFF)
            ++d;
        unalignedStoreLittleEndian<UInt32>(header + 1, d);

        /// The uncompressed size is unknown.
        memset(header + 5, 0xFF, 8);

        FilterChain chain;
        Filter filter;
        filter.id = FilterID::LZMA1;
        filter.lzma = options;
        chain.add(filter);

        memory_usage = RawEncoder::memoryUsage(chain);
        return raw.init(chain);
    }

    UInt64 memoryUsage() const override { return memory_usage; }

private:
    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action) override
    {
        if (header_pos < sizeof(header))
        {
            flushBuffer(header, header_pos, sizeof(header), out, out_end);
            if (header_pos < sizeof(header))
                return Status::Ok;
        }

        return raw.encode(in, in_end, out, out_end, action);
    }

    RawEncoder raw;
    UInt64 memory_usage = 0;
    UInt8 header[13];
    size_t header_pos = 0;
};


class RawEncoderCoder final : public Coder
{
public:
    Status init(const FilterChain & filters)
    {
        memory_usage = RawEncoder::memoryUsage(filters);
        return raw.init(filters);
    }

    UInt64 memoryUsage() const override { return memory_usage; }

private:
    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action) override
    {
        return raw.encode(in, in_end, out, out_end, action);
    }

    RawEncoder raw;
    UInt64 memory_usage = 0;
};

}


CoderPtr createStreamEncoder(const FilterChain & filters, CheckType check, Status & status)
{
    /// In the container, only LZMA2 can be the last filter.
    if (!filters.isValid() || filters.filters[filters.size - 1].id != FilterID::LZMA2 || !Check::isSupported(static_cast<UInt8>(check)))
    {
        status = Status::OptionsError;
        return nullptr;
    }

    auto encoder = std::make_unique<StreamEncoder>();
    status = encoder->init(filters, check);
    if (status != Status::Ok)
        return nullptr;
    return encoder;
}

CoderPtr createAloneEncoder(const LZMAOptions & options, Status & status)
{
    auto encoder = std::make_unique<AloneEncoder>();
    status = encoder->init(options);
    if (status != Status::Ok)
        return nullptr;
    return encoder;
}

CoderPtr createRawEncoder(const FilterChain & filters, Status & status)
{
    auto encoder = std::make_unique<RawEncoderCoder>();
    status = encoder->init(filters);
    if (status != Status::Ok)
        return nullptr;
    return encoder;
}

UInt64 rawEncoderMemoryUsage(const FilterChain & filters)
{
    return RawEncoder::memoryUsage(filters);
}

}
