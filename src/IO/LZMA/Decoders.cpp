#include <IO/LZMA/Check.h>
#include <IO/LZMA/LZMA.h>
#include <IO/LZMA/RawDecoder.h>
#include <IO/LZMA/XZFormat.h>

#include <algorithm>
#include <cstring>


namespace DB::LZMA
{

Status Coder::code(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action)
{
    if (failed)
        return Status::ProgramError;
    if (finished)
        return Status::StreamEnd;

    /// After the input was declared complete, it cannot be continued.
    if (action == Action::Finish)
        finishing = true;
    else if (finishing)
        return Status::ProgramError;

    /** A caller that has no input or no room for the output can pass null pointers.
      * They are replaced, because the functions for copying memory do not accept null pointers, even with zero sizes.
      */
    static constexpr UInt8 no_input = 0;
    static UInt8 no_output = 0;

    const UInt8 * const in_before = in ? in : &no_input;
    UInt8 * const out_before = out ? out : &no_output;
    const UInt8 * in_pos = in_before;
    UInt8 * out_pos = out_before;

    Status status = codeImpl(in_pos, in ? in_end : in_before, out_pos, out ? out_end : out_before, action);

    const bool has_progress = in_pos != in_before || out_pos != out_before;
    if (in)
        in = in_pos;
    if (out)
        out = out_pos;

    switch (status)
    {
        case Status::Ok:
            /// It is normal to make no progress once, for example, when the caller has no more input yet.
            if (!has_progress)
            {
                if (allow_buffer_error)
                    status = Status::BufferError;
                else
                    allow_buffer_error = true;
            }
            else
            {
                allow_buffer_error = false;
            }
            break;
        case Status::StreamEnd:
            finished = true;
            break;
        case Status::MemoryLimitError:
        case Status::BufferError:
            allow_buffer_error = false;
            break;
        default:
            failed = true;
            break;
    }

    return status;
}


namespace
{

/// Copies as much as possible to the buffer of a fixed-size element of the format.
void accumulate(const UInt8 *& in, const UInt8 * in_end, UInt8 * buffer, size_t & pos, size_t size)
{
    size_t to_copy = std::min<size_t>(in_end - in, size - pos);
    memcpy(buffer + pos, in, to_copy);
    in += to_copy;
    pos += to_copy;
}


class StreamDecoder final : public Coder
{
public:
    StreamDecoder(UInt64 memory_limit_, UInt32 flags, const CodecMemory & memory)
        : memory_limit(std::max<UInt64>(memory_limit_, 1))
        , concatenated(flags & DECODER_CONCATENATED)
        , ignore_check(flags & DECODER_IGNORE_CHECK)
        , raw(memory)
    {
    }

    [[nodiscard]] UInt64 memoryUsage() const override { return memory_usage; }

private:
    enum class Sequence : UInt8
    {
        StreamHeader,
        BlockHeader,
        BlockInit,
        BlockRun,
        BlockPadding,
        BlockCheck,
        Index,
        StreamFooter,
        StreamPadding,
    };

    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action) override
    {
        while (true)
        {
            switch (sequence)
            {
                case Sequence::StreamHeader:
                {
                    accumulate(in, in_end, buffer, pos, STREAM_HEADER_SIZE);
                    if (pos < STREAM_HEADER_SIZE)
                        return Status::Ok;
                    pos = 0;

                    Status status = decodeStreamHeader(stream_flags, buffer);
                    if (status != Status::Ok)
                    {
                        /// Garbage after a valid stream is corrupted data, not another format.
                        return status == Status::FormatError && !first_stream ? Status::DataError : status;
                    }

                    first_stream = false;
                    sequence = Sequence::BlockHeader;
                    [[fallthrough]];
                }

                case Sequence::BlockHeader:
                {
                    if (in == in_end)
                        return Status::Ok;

                    if (pos == 0)
                    {
                        if (*in == INDEX_INDICATOR)
                        {
                            sequence = Sequence::Index;
                            break;
                        }
                        block.header_size = static_cast<UInt32>(decodeBlockHeaderSize(*in));
                    }

                    accumulate(in, in_end, buffer, pos, block.header_size);
                    if (pos < block.header_size)
                        return Status::Ok;
                    pos = 0;
                    sequence = Sequence::BlockInit;
                    [[fallthrough]];
                }

                case Sequence::BlockInit:
                {
                    Status status = decodeBlockHeader(block, stream_flags.check, buffer);
                    if (status != Status::Ok)
                        return status;

                    UInt64 usage = RawDecoder::memoryUsage(block.filters);
                    if (usage == UNKNOWN_SIZE)
                        return Status::OptionsError;
                    memory_usage = usage;
                    if (usage > memory_limit)
                        return Status::MemoryLimitError;

                    status = raw.init(block.filters);
                    if (status != Status::Ok)
                        return status;

                    compressed_size = 0;
                    uncompressed_size = 0;
                    compressed_limit = block.compressed_size == UNKNOWN_SIZE
                        ? (VLI_MAX & ~3ULL) - block.header_size - Check::size(stream_flags.check)
                        : block.compressed_size;
                    uncompressed_limit = block.uncompressed_size == UNKNOWN_SIZE ? VLI_MAX : block.uncompressed_size;
                    check.init(stream_flags.check);
                    sequence = Sequence::BlockRun;
                    [[fallthrough]];
                }

                case Sequence::BlockRun:
                {
                    const UInt8 * const in_start = in;
                    UInt8 * const out_start = out;
                    const UInt8 * const in_stop = in + std::min<UInt64>(in_end - in, compressed_limit - compressed_size);
                    UInt8 * const out_stop = out + std::min<UInt64>(out_end - out, uncompressed_limit - uncompressed_size);

                    Status status = raw.decode(in, in_stop, out, out_stop);

                    const size_t out_used = static_cast<size_t>(out - out_start);
                    compressed_size += static_cast<size_t>(in - in_start);
                    uncompressed_size += out_used;

                    if (status == Status::Ok)
                    {
                        const bool compressed_done = compressed_size == block.compressed_size;
                        const bool uncompressed_done = uncompressed_size == block.uncompressed_size;

                        /// The sizes from the header are reached, but the data does not end there.
                        if (compressed_done && uncompressed_done)
                            return Status::DataError;
                        if (compressed_done && out != out_end)
                            return Status::DataError;
                        if (uncompressed_done && (in != in_end || raw.hasPendingOutput()))
                            return Status::DataError;
                    }

                    if (!ignore_check && out_used)
                        check.update(out_start, out_used);

                    if (status != Status::StreamEnd)
                        return status;

                    if ((block.compressed_size != UNKNOWN_SIZE && block.compressed_size != compressed_size)
                        || (block.uncompressed_size != UNKNOWN_SIZE && block.uncompressed_size != uncompressed_size))
                        return Status::DataError;

                    block.compressed_size = compressed_size;
                    block.uncompressed_size = uncompressed_size;
                    sequence = Sequence::BlockPadding;
                    [[fallthrough]];
                }

                case Sequence::BlockPadding:
                {
                    /// The compressed data is padded with zeros to a multiple of four bytes.
                    while (compressed_size & 3)
                    {
                        if (in == in_end)
                            return Status::Ok;
                        ++compressed_size;
                        if (*in != 0x00)
                            return Status::DataError;
                        ++in;
                    }

                    if (!ignore_check)
                        check.finish(calculated_check);
                    sequence = Sequence::BlockCheck;
                    [[fallthrough]];
                }

                case Sequence::BlockCheck:
                {
                    const size_t check_size = Check::size(stream_flags.check);
                    accumulate(in, in_end, buffer, pos, check_size);
                    if (pos < check_size)
                        return Status::Ok;
                    pos = 0;

                    /// The values of unknown types of checks are skipped.
                    if (!ignore_check && Check::isSupported(stream_flags.check) && memcmp(buffer, calculated_check, check_size) != 0)
                        return Status::DataError;

                    /// A block with invalid sizes is never accepted by the decoding of its header.
                    Status status = index_hash.append(blockUnpaddedSize(block, stream_flags.check), block.uncompressed_size);
                    if (status != Status::Ok)
                        return status;

                    sequence = Sequence::BlockHeader;
                    break;
                }

                case Sequence::Index:
                {
                    if (in == in_end)
                        return Status::Ok;

                    Status status = index_hash.decode(in, in_end);
                    if (status != Status::StreamEnd)
                        return status;

                    sequence = Sequence::StreamFooter;
                    [[fallthrough]];
                }

                case Sequence::StreamFooter:
                {
                    accumulate(in, in_end, buffer, pos, STREAM_HEADER_SIZE);
                    if (pos < STREAM_HEADER_SIZE)
                        return Status::Ok;
                    pos = 0;

                    StreamFlags footer_flags;
                    Status status = decodeStreamFooter(footer_flags, buffer);
                    if (status != Status::Ok)
                        return status == Status::FormatError ? Status::DataError : status;

                    /// The footer has to agree with the index and with the header.
                    if (index_hash.size() != footer_flags.backward_size)
                        return Status::DataError;
                    if (footer_flags.check != stream_flags.check)
                        return Status::DataError;

                    if (!concatenated)
                        return Status::StreamEnd;

                    sequence = Sequence::StreamPadding;
                    [[fallthrough]];
                }

                case Sequence::StreamPadding:
                {
                    /// Between the streams there can be zero bytes, a multiple of four of them.
                    while (true)
                    {
                        if (in == in_end)
                        {
                            if (action != Action::Finish)
                                return Status::Ok;
                            return pos == 0 ? Status::StreamEnd : Status::DataError;
                        }

                        if (*in != 0x00)
                            break;

                        ++in;
                        pos = (pos + 1) & 3;
                    }

                    if (pos != 0)
                    {
                        ++in;
                        return Status::DataError;
                    }

                    index_hash.reset();
                    sequence = Sequence::StreamHeader;
                    break;
                }
            }
        }
    }

    const UInt64 memory_limit;
    const bool concatenated;
    const bool ignore_check;

    Sequence sequence = Sequence::StreamHeader;
    bool first_stream = true;
    UInt64 memory_usage = 32768;

    StreamFlags stream_flags;
    BlockHeader block;
    RawDecoder raw;
    Check check;
    IndexHash index_hash;

    UInt64 compressed_size = 0;
    UInt64 uncompressed_size = 0;
    UInt64 compressed_limit = 0;
    UInt64 uncompressed_limit = 0;

    size_t pos = 0;
    UInt8 buffer[BLOCK_HEADER_SIZE_MAX]{};
    UInt8 calculated_check[Check::MAX_SIZE]{};
};


/// The `.lzma` format: 13 bytes of the header, then the LZMA1 stream.
class AloneDecoder final : public Coder
{
public:
    AloneDecoder(UInt64 memory_limit_, const CodecMemory & memory_)
        : memory_limit(std::max<UInt64>(memory_limit_, 1))
        , memory(memory_)
    {
    }

    [[nodiscard]] UInt64 memoryUsage() const override { return memory_usage; }

private:
    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action) override
    {
        if (!decoder)
        {
            accumulate(in, in_end, header, pos, sizeof(header));

            /// The first byte is the only one that can tell that this is not the expected format.
            LZMAOptions options;
            if (pos && !decodeLcLpPb(header[0], options.lc, options.lp, options.pb))
                return Status::FormatError;

            if (pos < sizeof(header))
                return Status::Ok;

            options.dict_size = static_cast<UInt32>(header[1]) | (static_cast<UInt32>(header[2]) << 8)
                | (static_cast<UInt32>(header[3]) << 16) | (static_cast<UInt32>(header[4]) << 24);

            /// All ones mean that the size is unknown, and the stream ends with the end marker.
            UInt64 uncompressed_size = 0;
            for (size_t i = 0; i < 8; ++i)
                uncompressed_size |= static_cast<UInt64>(header[5 + i]) << (i * 8);
            options.uncompressed_size = uncompressed_size;
            options.allow_end_marker = true;

            memory_usage = 32768 + DictionaryDecoder::memoryUsage(options.dict_size) + LZMA_DECODER_MEMORY_USAGE;
            if (memory_usage > memory_limit)
            {
                /// The header is kept: the call can be repeated.
                return Status::MemoryLimitError;
            }

            decoder = std::make_unique<LZMA1Decoder>(options, true, memory);
        }

        return decoder->decode(in, in_end, out, out_end);
    }

    const UInt64 memory_limit;
    const CodecMemory memory;
    UInt64 memory_usage = 32768;
    UInt8 header[13]{};
    size_t pos = 0;
    std::unique_ptr<LZMA1Decoder> decoder;
};


class RawDecoderCoder final : public Coder
{
public:
    Status init(const FilterChain & filters)
    {
        memory_usage = RawDecoder::memoryUsage(filters);
        return raw.init(filters);
    }

    [[nodiscard]] UInt64 memoryUsage() const override { return memory_usage; }

private:
    Status codeImpl(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action) override
    {
        return raw.decode(in, in_end, out, out_end);
    }

    RawDecoder raw;
    UInt64 memory_usage = 0;
};

}


CoderPtr createStreamDecoder(UInt64 memory_limit, UInt32 flags, Status & status, const CodecMemory & memory)
{
    if (flags & ~(DECODER_CONCATENATED | DECODER_IGNORE_CHECK))
    {
        status = Status::OptionsError;
        return nullptr;
    }
    status = Status::Ok;
    return std::make_unique<StreamDecoder>(memory_limit, flags, memory);
}

CoderPtr createAloneDecoder(UInt64 memory_limit, Status & status, const CodecMemory & memory)
{
    status = Status::Ok;
    return std::make_unique<AloneDecoder>(memory_limit, memory);
}

CoderPtr createRawDecoder(const FilterChain & filters, Status & status)
{
    auto decoder = std::make_unique<RawDecoderCoder>();
    status = decoder->init(filters);
    if (status != Status::Ok)
        return nullptr;
    return decoder;
}

UInt64 rawDecoderMemoryUsage(const FilterChain & filters)
{
    return RawDecoder::memoryUsage(filters);
}

}
