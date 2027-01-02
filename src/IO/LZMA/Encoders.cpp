#include <IO/LZMA/Check.h>
#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/RawEncoder.h>
#include <IO/LZMA/XZFormat.h>

#include <base/unaligned.h>

#include <algorithm>
#include <cstring>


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
    explicit StreamEncoder(const CodecMemory & memory) : raw(memory) {}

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

    [[nodiscard]] UInt64 memoryUsage() const override { return memory_usage; }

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

    /// Without the actions that flush a block, a stream has one block, or none if the input is empty.
    /// So the index has at most one record: the indicator, the number of records, two sizes, the padding, and CRC32.
    static constexpr size_t INDEX_SIZE_MAX = 1 + 1 + 2 * VLI_BYTES_MAX + 3 + 4;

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

                    /// More input after the end of the block: the input was continued after `Action::Finish`.
                    if (has_block)
                        return Status::ProgramError;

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

                    has_block = true;
                    block_unpadded_size = block.header_size + compressed_size + Check::size(check_id);
                    sequence = Sequence::BlockInit;
                    break;
                }

                case Sequence::Index:
                {
                    flushBuffer(index_data, buffer_pos, index_size, out, out_end);
                    if (buffer_pos < index_size)
                        return Status::Ok;

                    StreamFlags flags;
                    flags.check = check_id;
                    flags.backward_size = index_size;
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
        index_size = 0;
        index_data[index_size] = INDEX_INDICATOR;
        ++index_size;
        /// The number of records.
        index_data[index_size] = has_block ? 1 : 0;
        ++index_size;

        if (has_block)
        {
            index_size += encodeVLI(block_unpadded_size, index_data + index_size);
            index_size += encodeVLI(uncompressed_size, index_data + index_size);
        }

        while (index_size & 3)
        {
            index_data[index_size] = 0x00;
            ++index_size;
        }

        unalignedStoreLittleEndian<UInt32>(index_data + index_size, crc32(index_data, index_size));
        index_size += 4;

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

    bool has_block = false;
    UInt64 block_unpadded_size = 0;
    UInt8 index_data[INDEX_SIZE_MAX]{};
    size_t index_size = 0;

    size_t buffer_pos = 0;
    size_t buffer_size = 0;
    UInt8 buffer[BLOCK_HEADER_SIZE_MAX]{};
};


/// The `.lzma` format: 13 bytes of the header, then the LZMA1 stream with the end marker.
class AloneEncoder final : public Coder
{
public:
    explicit AloneEncoder(const CodecMemory & memory) : raw(memory) {}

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

    [[nodiscard]] UInt64 memoryUsage() const override { return memory_usage; }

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
    UInt8 header[13]{};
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

    [[nodiscard]] UInt64 memoryUsage() const override { return memory_usage; }

private:
    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action) override
    {
        return raw.encode(in, in_end, out, out_end, action);
    }

    RawEncoder raw;
    UInt64 memory_usage = 0;
};

}


CoderPtr createStreamEncoder(const FilterChain & filters, CheckType check, Status & status, const CodecMemory & memory)
{
    /// In the container, only LZMA2 can be the last filter.
    if (!filters.isValid() || filters.filters[filters.size - 1].id != FilterID::LZMA2 || !Check::isSupported(static_cast<UInt8>(check)))
    {
        status = Status::OptionsError;
        return nullptr;
    }

    auto encoder = std::make_unique<StreamEncoder>(memory);
    status = encoder->init(filters, check);
    if (status != Status::Ok)
        return nullptr;
    return encoder;
}

CoderPtr createAloneEncoder(const LZMAOptions & options, Status & status, const CodecMemory & memory)
{
    auto encoder = std::make_unique<AloneEncoder>(memory);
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
