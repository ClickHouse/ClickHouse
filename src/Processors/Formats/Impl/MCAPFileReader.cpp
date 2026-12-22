#include <Processors/Formats/Impl/MCAPFileReader.h>

#include <IO/Deflate/Checksums.h>
#include <IO/SeekableReadBuffer.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

#include <lz4frame.h>
#include <zstd.h>

#include <limits>
#include <utility>

namespace ProfileEvents
{
    extern const Event MCAPReadChunks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INCORRECT_DATA;
    extern const int LZ4_DECODER_FAILED;
    extern const int UNKNOWN_COMPRESSION_METHOD;
    extern const int ZSTD_DECODER_FAILED;
}

namespace
{

/// A block of zstd gives at most 128 KiB from 4 bytes, a byte of lz4 gives at most 255 bytes.
constexpr UInt64 max_zstd_ratio = 128 * 1024 / 4;
constexpr UInt64 max_lz4_ratio = 255;

constexpr UInt32 unknown_id = std::numeric_limits<UInt32>::max();

UInt32 findIndex(const VectorWithMemoryTracking<UInt32> & index_by_id, UInt16 id)
{
    return id < index_by_id.size() ? index_by_id[id] : unknown_id;
}

void setIndex(VectorWithMemoryTracking<UInt32> & index_by_id, UInt16 id, size_t index)
{
    if (id >= index_by_id.size())
        index_by_id.resize(static_cast<size_t>(id) + 1, unknown_id);
    index_by_id[id] = static_cast<UInt32>(index);
}

}

/// Keeps the decompression contexts between chunks.
class MCAPFileReader::Decompressor
{
public:
    ~Decompressor()
    {
        ZSTD_freeDCtx(zstd_context);
        LZ4F_freeDecompressionContext(lz4_context);
    }

    /// Both return the number of bytes written to `to`.
    size_t decompressZSTD(std::string_view from, PaddedPODArray<char> & to)
    {
        if (!zstd_context)
            zstd_context = ZSTD_createDCtx();
        if (!zstd_context)
            throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "Cannot create a zstd decompression context");

        const size_t res = ZSTD_decompressDCtx(zstd_context, to.data(), to.size(), from.data(), from.size());
        if (ZSTD_isError(res))
            throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "Cannot decompress an MCAP chunk: {}", ZSTD_getErrorName(res));
        return res;
    }

    size_t decompressLZ4(std::string_view from, PaddedPODArray<char> & to)
    {
        if (!lz4_context && LZ4F_isError(LZ4F_createDecompressionContext(&lz4_context, LZ4F_VERSION)))
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Cannot create an lz4 decompression context");
        /// A chunk that failed leaves the context inside its frame.
        LZ4F_resetDecompressionContext(lz4_context);

        /// The output is one buffer, so lz4 can refer to the bytes that it wrote before.
        LZ4F_decompressOptions_t options{};
        options.stableDst = 1;

        size_t written = 0;
        /// Zero at the end of a frame.
        size_t hint = 0;
        while (!from.empty())
        {
            size_t to_size = to.size() - written;
            size_t from_size = from.size();
            hint = LZ4F_decompress(lz4_context, to.data() + written, &to_size, from.data(), &from_size, &options);
            if (LZ4F_isError(hint))
                throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Cannot decompress an MCAP chunk: {}", LZ4F_getErrorName(hint));

            /// The frame has more bytes than `to` can take.
            if (to_size == 0 && from_size == 0)
                break;

            written += to_size;
            from.remove_prefix(from_size);
        }

        if (hint != 0)
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED,
                "Cannot decompress an MCAP chunk: its lz4 frame is not complete or is longer than the chunk declares");
        return written;
    }

private:
    ZSTD_DCtx * zstd_context = nullptr;
    LZ4F_dctx * lz4_context = nullptr;
};

MCAPFileReader::MCAPFileReader(ReadBuffer & in_, bool verify_checksums_)
    : in(in_)
    , verify_checksums(verify_checksums_)
    , decompressor(std::make_unique<Decompressor>())
{
    /// The schema of the channels without a schema.
    schemas.emplace_back();
    setIndex(schema_index_by_id, 0, 0);
}

MCAPFileReader::~MCAPFileReader() = default;

void MCAPFileReader::addSchema(MCAPSchema schema)
{
    /// All records of one id are identical, so the first one is enough.
    if (findIndex(schema_index_by_id, schema.id) != unknown_id)
        return;

    schemas.push_back(std::move(schema));
    setIndex(schema_index_by_id, schemas.back().id, schemas.size() - 1);
}

void MCAPFileReader::addChannel(MCAPChannel channel)
{
    if (findIndex(channel_index_by_id, channel.id) != unknown_id)
        return;

    if (findIndex(schema_index_by_id, channel.schema_id) == unknown_id)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "MCAP channel {} refers to the schema {}, which is not defined before it", channel.id, channel.schema_id);

    channels.push_back(std::move(channel));
    setIndex(channel_index_by_id, channels.back().id, channels.size() - 1);
}

void MCAPFileReader::skipRanges(SeekableReadBuffer & seekable_in_, const MCAPSummary & summary, MCAPRanges ranges)
{
    for (const auto & schema : summary.schemas)
        addSchema(schema);
    for (const auto & channel : summary.channels)
        addChannel(channel);

    seekable_in = &seekable_in_;
    skipped_ranges = std::move(ranges);
    data_end = summary.data_end;
}

void MCAPFileReader::readMessage(std::string_view record, MCAPMessage & message) const
{
    MCAPRecordFields fields(record, "Message");
    const auto channel_id = fields.read<UInt16>();
    message.channel_index = findIndex(channel_index_by_id, channel_id);
    if (message.channel_index == unknown_id)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "MCAP message refers to the channel {}, which is not defined before it", channel_id);

    message.sequence = fields.read<UInt32>();
    message.log_time = fields.read<UInt64>();
    message.publish_time = fields.read<UInt64>();
    message.data = fields.takeRest();
}

void MCAPFileReader::openChunk(std::string_view record)
{
    ProfileEvents::increment(ProfileEvents::MCAPReadChunks);

    MCAPRecordFields fields(record, "Chunk");
    /// The times of the first and of the last message.
    fields.take(2 * sizeof(UInt64));
    const auto uncompressed_size = fields.read<UInt64>();
    const auto uncompressed_crc = fields.read<UInt32>();
    const std::string_view compression = fields.readPrefixed();
    const std::string_view records = fields.take(fields.read<UInt64>());

    if (compression.empty())
    {
        chunk_records = records;
    }
    else
    {
        const bool is_zstd = compression == "zstd";
        if (!is_zstd && compression != "lz4")
            throw Exception(ErrorCodes::UNKNOWN_COMPRESSION_METHOD, "MCAP chunk has the unknown compression '{}'", compression);

        /// A damaged size must not allocate more than the input can fill.
        if (uncompressed_size / (is_zstd ? max_zstd_ratio : max_lz4_ratio) > records.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP chunk: {} compressed bytes cannot give the {} bytes that it declares", records.size(), uncompressed_size);

        chunk_buffer.resize(uncompressed_size);
        const size_t size = is_zstd ? decompressor->decompressZSTD(records, chunk_buffer) : decompressor->decompressLZ4(records, chunk_buffer);
        if (size != uncompressed_size)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP chunk: it has {} bytes after decompression, but declares {}", size, uncompressed_size);

        chunk_records = {chunk_buffer.data(), chunk_buffer.size()};
    }

    /// Zero means that the writer did not calculate the checksum.
    if (verify_checksums && uncompressed_crc != 0)
    {
        const UInt32 crc = Deflate::crc32(0, chunk_records.data(), chunk_records.size());
        if (crc != uncompressed_crc)
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
                "Checksum of an MCAP chunk does not match: the chunk declares {}, the records give {}. "
                "The setting `input_format_mcap_verify_checksums` disables the check", uncompressed_crc, crc);
    }
}

bool MCAPFileReader::next(MCAPMessage & message)
{
    while (true)
    {
        MCAPRecordHeader header;
        std::string_view record;

        if (!chunk_records.empty())
        {
            MCAPRecordFields records(chunk_records, "Chunk");
            header = parseMCAPRecordHeader(records.take(mcap_record_header_size));
            record = records.take(header.size);
            chunk_records = records.takeRest();

            if (header.opcode == MCAPOpcode::Chunk)
                throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP chunk has a Chunk record inside");
        }
        else
        {
            if (section == Section::End)
                return false;

            if (section == Section::Magic)
            {
                readMCAPMagic(in, "start");
                section = Section::Data;
            }

            if (seekable_in)
            {
                const auto position = static_cast<UInt64>(seekable_in->getPosition());
                if (position >= data_end)
                {
                    section = Section::End;
                    return false;
                }

                if (next_skipped_range < skipped_ranges.size() && position >= skipped_ranges[next_skipped_range].first)
                {
                    if (position != skipped_ranges[next_skipped_range].first)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: its index of chunks does not match its records");
                    seekable_in->seek(skipped_ranges[next_skipped_range].second, SEEK_SET);
                    ++next_skipped_range;
                    continue;
                }
            }

            header = readMCAPRecordHeader(in);

            if (header.opcode == MCAPOpcode::Footer)
            {
                skipMCAPRecord(in, header.size);
                readMCAPMagic(in, "end");
                if (!in.eof())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP file has data after its end");
                section = Section::End;
                return false;
            }

            const bool has_messages = header.opcode == MCAPOpcode::Message || header.opcode == MCAPOpcode::Chunk;
            if (section == Section::Summary && has_messages)
                throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP file has messages after the Data End record");

            /// The summary section repeats the schemas and the channels of the data section.
            if (section == Section::Summary
                || !(has_messages || header.opcode == MCAPOpcode::Schema || header.opcode == MCAPOpcode::Channel))
            {
                if (header.opcode == MCAPOpcode::DataEnd)
                    section = Section::Summary;
                skipMCAPRecord(in, header.size);
                continue;
            }

            record = readMCAPRecord(in, header.size, record_buffer);
        }

        switch (header.opcode)
        {
            case MCAPOpcode::Schema:
                if (findIndex(schema_index_by_id, MCAPRecordFields(record, "Schema").read<UInt16>()) == unknown_id)
                    addSchema(readMCAPSchema(record));
                break;
            case MCAPOpcode::Channel:
                if (findIndex(channel_index_by_id, MCAPRecordFields(record, "Channel").read<UInt16>()) == unknown_id)
                    addChannel(readMCAPChannel(record));
                break;
            case MCAPOpcode::Message:
                readMessage(record, message);
                return true;
            case MCAPOpcode::Chunk:
                openChunk(record);
                break;
            default:
                break;
        }
    }
}

}
