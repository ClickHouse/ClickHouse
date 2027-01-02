#include <Server/Kafka/KafkaProtocol.h>
#include <Server/Kafka/KafkaError.h>

#include <IO/CompressionMethod.h>
#include <IO/Deflate/Checksums.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/Exception.h>

#include <snappy.h>

#include <bit>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
    extern const int TIMEOUT_EXCEEDED;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int CANNOT_DECOMPRESS;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int VIOLATED_CONSTRAINT;
    extern const int INCORRECT_DATA;
    extern const int QUERY_WAS_CANCELLED;
}

namespace KafkaBroker
{

namespace
{

template <typename T>
T readBigEndian(Reader & reader)
{
    auto data = reader.raw(sizeof(T));
    T x;
    memcpy(&x, data.data(), sizeof(T));
    if constexpr (std::endian::native == std::endian::little)
        x = std::byteswap(x);
    return x;
}

template <typename T>
void writeBigEndian(String & out, T x)
{
    if constexpr (std::endian::native == std::endian::little)
        x = std::byteswap(x);
    out.append(reinterpret_cast<const char *>(&x), sizeof(T));
}

[[noreturn]] void throwMalformed(const char * what)
{
    throw Error(ErrorCode::CORRUPT_MESSAGE, ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "Malformed Kafka message: {}", what);
}

/// The sum of two values from a client, which wraps around instead of overflowing.
Int64 wrappingAdd(Int64 a, Int64 b)
{
    return static_cast<Int64>(static_cast<UInt64>(a) + static_cast<UInt64>(b));
}

/// The difference of two values, which wraps around instead of overflowing, as `wrappingAdd` on the reading side.
/// A client restores the value as the sum of the base and the delta with the same wrapping arithmetic of `long` in Java.
Int64 wrappingSub(Int64 a, Int64 b)
{
    return static_cast<Int64>(static_cast<UInt64>(a) - static_cast<UInt64>(b));
}

/// The memory taken by the decoded records of one batch: the decompressed data and the parsed records.
/// It is limited, because a small compressed batch can be decoded into a lot of memory.
/// The memory limit of the query is checked as well: the allocations of the standard containers are counted, but not refused.
class DecodedSizeLimit
{
public:
    explicit DecodedSizeLimit(size_t limit_) : limit(limit_) {}

    void consume(size_t bytes)
    {
        if (bytes > limit - consumed)
            throw Error(ErrorCode::MESSAGE_TOO_LARGE, ErrorCodes::TOO_LARGE_STRING_SIZE,
                "The decoded Kafka record batch is larger than the limit of {} bytes", limit);
        consumed += bytes;

        unchecked += bytes;
        if (unchecked >= check_memory_limit_every_bytes)
        {
            unchecked = 0;
            CurrentMemoryTracker::check();
        }
    }

private:
    static constexpr size_t check_memory_limit_every_bytes = 1 << 20;

    const size_t limit;
    size_t consumed = 0;
    size_t unchecked = 0;
};

}

Int8 Reader::int8()
{
    return static_cast<Int8>(raw(1)[0]);
}

Int16 Reader::int16()
{
    return readBigEndian<Int16>(*this);
}

Int32 Reader::int32()
{
    return readBigEndian<Int32>(*this);
}

Int64 Reader::int64()
{
    return readBigEndian<Int64>(*this);
}

UInt32 Reader::uint32()
{
    return readBigEndian<UInt32>(*this);
}

UInt64 Reader::unsignedVarInt()
{
    UInt64 result = 0;
    for (size_t shift = 0; shift < 64; shift += 7)
    {
        UInt8 byte = static_cast<UInt8>(int8());
        result |= static_cast<UInt64>(byte & 0x7F) << shift;
        if (!(byte & 0x80))
            return result;
    }
    throwMalformed("too long varint");
}

Int64 Reader::varLong()
{
    UInt64 zigzag = unsignedVarInt();
    return static_cast<Int64>(zigzag >> 1) ^ -static_cast<Int64>(zigzag & 1);
}

Int64 Reader::compactLength()
{
    /// The compact encoding is the length plus one, and zero for null. The value is validated as unsigned,
    /// before the conversion to a signed type and the subtraction: a client can send any 64-bit value.
    UInt64 size = unsignedVarInt();
    if (size > remaining() + 1)
        throwMalformed("length exceeds the size of the message");
    return static_cast<Int64>(size) - 1;
}

std::optional<String> Reader::nullableString()
{
    Int64 size = flexible ? compactLength() : int16();
    if (size < 0)
        return std::nullopt;
    return String(raw(size));
}

String Reader::string()
{
    auto res = nullableString();
    if (!res)
        throwMalformed("unexpected null string");
    return std::move(*res);
}

std::optional<std::string_view> Reader::nullableBytesView()
{
    Int64 size = flexible ? compactLength() : int32();
    if (size < 0)
        return std::nullopt;
    return raw(size);
}

std::optional<String> Reader::nullableBytes()
{
    if (auto res = nullableBytesView())
        return String(*res);
    return std::nullopt;
}

Int32 Reader::arrayLength()
{
    Int64 size = flexible ? compactLength() : int32();

    /// Every element takes at least one byte, which protects from huge allocations.
    if (size > static_cast<Int64>(remaining()))
        throwMalformed("array length exceeds the size of the message");

    if (size > 0)
    {
        array_elements += size;
        if (array_elements > MAX_ARRAY_ELEMENTS)
            throwMalformed("the total number of array elements exceeds the limit");
    }
    return static_cast<Int32>(size);
}

void Reader::taggedFields()
{
    if (!flexible)
        return;

    UInt64 num_fields = unsignedVarInt();
    for (UInt64 i = 0; i < num_fields; ++i)
    {
        unsignedVarInt(); /// tag
        UInt64 size = unsignedVarInt();
        skip(size);
    }
}

std::string_view Reader::raw(size_t size)
{
    if (size > remaining())
        throwMalformed("unexpected end of message");
    std::string_view res(pos, size);
    pos += size;
    return res;
}


void Writer::int16(Int16 x)
{
    writeBigEndian(out, x);
}

void Writer::int32(Int32 x)
{
    writeBigEndian(out, x);
}

void Writer::int64(Int64 x)
{
    writeBigEndian(out, x);
}

void Writer::uint32(UInt32 x)
{
    writeBigEndian(out, x);
}

void Writer::unsignedVarInt(UInt64 x)
{
    while (x >= 0x80)
    {
        out.push_back(static_cast<char>((x & 0x7F) | 0x80));
        x >>= 7;
    }
    out.push_back(static_cast<char>(x));
}

void Writer::varLong(Int64 x)
{
    unsignedVarInt((static_cast<UInt64>(x) << 1) ^ static_cast<UInt64>(x >> 63));
}

void Writer::string(std::string_view s)
{
    if (flexible)
        unsignedVarInt(s.size() + 1);
    else if (s.size() > static_cast<size_t>(std::numeric_limits<Int16>::max()))
        /// A wrapped length would make the response unreadable for the client.
        throw Error(ErrorCode::UNKNOWN_SERVER_ERROR, ErrorCodes::TOO_LARGE_STRING_SIZE,
            "A string of {} bytes does not fit into a Kafka response of this version", s.size());
    else
        int16(static_cast<Int16>(s.size()));
    out.append(s);
}

void Writer::nullString()
{
    if (flexible)
        unsignedVarInt(0);
    else
        int16(-1);
}

void Writer::nullableString(const std::optional<String> & s)
{
    if (s)
        string(*s);
    else
        nullString();
}

void Writer::bytes(std::string_view s)
{
    if (flexible)
        unsignedVarInt(s.size() + 1);
    else if (s.size() > static_cast<size_t>(std::numeric_limits<Int32>::max()))
        throw Error(ErrorCode::UNKNOWN_SERVER_ERROR, ErrorCodes::TOO_LARGE_STRING_SIZE,
            "A byte array of {} bytes does not fit into a Kafka response", s.size());
    else
        int32(static_cast<Int32>(s.size()));
    out.append(s);
}

void Writer::nullableBytes(const std::optional<String> & s)
{
    if (s)
        bytes(*s);
    else if (flexible)
        unsignedVarInt(0);
    else
        int32(-1);
}

void Writer::arrayLength(size_t size)
{
    if (flexible)
        unsignedVarInt(size + 1);
    else
        int32(static_cast<Int32>(size));
}

void Writer::nullArray()
{
    if (flexible)
        unsignedVarInt(0);
    else
        int32(-1);
}

void Writer::taggedFields()
{
    if (flexible)
        unsignedVarInt(0);
}


namespace
{

String decompressStream(std::string_view data, CompressionMethod method, DecodedSizeLimit & limit)
{
    auto in = wrapReadBufferWithCompressionMethod(
        std::make_unique<ReadBufferFromMemory>(data.data(), data.size()), method);

    String res;
    while (!in->eof())
    {
        limit.consume(in->available());
        res.append(in->position(), in->buffer().end());
        in->position() = in->buffer().end();
    }
    return res;
}

void snappyUncompressBlock(std::string_view data, String & res, DecodedSizeLimit & limit)
{
    size_t size = 0;
    if (!snappy::GetUncompressedLength(data.data(), data.size(), &size))
        throw Error(ErrorCode::CORRUPT_MESSAGE, ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Snappy block of a Kafka record batch");

    /// The size is checked before the allocation.
    limit.consume(size);
    const size_t old_size = res.size();
    res.resize(old_size + size);
    if (!snappy::RawUncompress(data.data(), data.size(), res.data() + old_size))
        throw Error(ErrorCode::CORRUPT_MESSAGE, ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Snappy block of a Kafka record batch");
}

/// The Java client writes Snappy in the framing of `snappy-java` (xerial): a magic header,
/// then blocks, each prefixed by its big-endian 32-bit size. Other clients write a raw Snappy block.
String snappyUncompress(std::string_view data, DecodedSizeLimit & limit)
{
    String res;
    static constexpr std::string_view xerial_magic("\x82SNAPPY\0", 8);
    if (!data.starts_with(xerial_magic))
    {
        snappyUncompressBlock(data, res, limit);
        return res;
    }

    Reader reader(data.data(), data.data() + data.size());
    reader.skip(xerial_magic.size());
    reader.int32(); /// version
    reader.int32(); /// compatible version

    while (!reader.eof())
    {
        Int32 block_size = reader.int32();
        if (block_size < 0)
            throwMalformed("negative size of Snappy block");
        snappyUncompressBlock(reader.raw(block_size), res, limit);
    }
    return res;
}

void patchBigEndian(String & out, size_t pos, UInt32 value)
{
    if constexpr (std::endian::native == std::endian::little)
        value = std::byteswap(value);
    memcpy(out.data() + pos, &value, sizeof(value));
}

std::optional<String> readVarBytes(Reader & reader, DecodedSizeLimit & limit)
{
    Int32 size = reader.varInt();
    if (size < 0)
        return std::nullopt;
    auto data = reader.raw(size);
    limit.consume(data.size());
    return String(data);
}

void writeVarBytes(String & out, const std::optional<String> & s)
{
    Writer writer(out);
    if (!s)
    {
        writer.varInt(-1);
        return;
    }
    writer.varInt(static_cast<Int32>(s->size()));
    out.append(*s);
}

}

namespace
{

/// Reads the header of a record batch and verifies its checksum. Returns the records, which may be compressed.
std::string_view readRecordBatchHeader(Reader & reader, RecordBatch & batch, Int32 & num_records)
{
    batch.base_offset = reader.int64();
    Int32 batch_length = reader.int32();
    /// The fixed part of a record batch after `batch_length`: partition leader epoch (4), magic (1), CRC (4), attributes (2),
    /// last offset delta (4), base timestamp (8), max timestamp (8), producer id (8), producer epoch (2), base sequence (4)
    /// and the number of records (4). Check it before computing the CRC of the bytes after the first 9.
    constexpr Int32 record_batch_fixed_size = 49;
    if (batch_length < record_batch_fixed_size)
        throwMalformed("record batch is too short");

    std::string_view batch_data = reader.raw(batch_length);
    Reader batch_reader(batch_data.data(), batch_data.data() + batch_data.size());

    batch_reader.int32(); /// partition leader epoch
    Int8 magic = batch_reader.int8();
    if (magic != 2)
        throw Error(ErrorCode::UNSUPPORTED_FOR_MESSAGE_FORMAT, ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED,
            "Unsupported Kafka message format version {}, only version 2 is supported", static_cast<int>(magic));

    UInt32 crc = batch_reader.uint32();
    UInt32 computed_crc = Deflate::crc32c(0, batch_data.data() + 9, batch_data.size() - 9);
    if (crc != computed_crc)
        throw Error(ErrorCode::CORRUPT_MESSAGE, ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED,
            "Checksum mismatch in a Kafka record batch: expected {}, computed {}", crc, computed_crc);

    batch.attributes = batch_reader.int16();
    batch_reader.int32(); /// last offset delta
    batch.base_timestamp = batch_reader.int64();
    batch_reader.int64(); /// max timestamp
    batch.producer_id = batch_reader.int64();
    batch.producer_epoch = batch_reader.int16();
    batch.base_sequence = batch_reader.int32();
    num_records = batch_reader.int32();
    if (num_records < 0)
        throwMalformed("negative number of records");

    if ((batch.attributes & 0x07) > 4)
        throw Error(ErrorCode::UNSUPPORTED_COMPRESSION_TYPE, ErrorCodes::CANNOT_DECOMPRESS,
            "Unsupported compression type {} of a Kafka record batch", batch.attributes & 0x07);

    return batch_reader.raw(batch_reader.remaining());
}

}

void validateRecordBatches(std::string_view data)
{
    /// As in Kafka, a partition of a Produce request since version 3 has exactly one record batch.
    /// Otherwise a later batch could fail to decode after an earlier one is inserted, and a retry would duplicate it.
    Reader reader(data.data(), data.data() + data.size());
    RecordBatch batch;
    Int32 num_records = 0;
    readRecordBatchHeader(reader, batch, num_records);
    if (!reader.eof())
        throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::INCORRECT_DATA,
            "A partition of a Kafka Produce request must contain exactly one record batch");
}

RecordBatch readRecordBatch(Reader & reader, size_t max_decoded_size)
{
    RecordBatch batch;
    Int32 num_records = 0;
    std::string_view records_data = readRecordBatchHeader(reader, batch, num_records);

    DecodedSizeLimit limit(max_decoded_size);
    String decompressed;
    switch (batch.attributes & 0x07)
    {
        case 0:
            break;
        case 1:
            decompressed = decompressStream(records_data, CompressionMethod::Gzip, limit);
            break;
        case 2:
            decompressed = snappyUncompress(records_data, limit);
            break;
        case 3:
            decompressed = decompressStream(records_data, CompressionMethod::Lz4, limit);
            break;
        case 4:
            decompressed = decompressStream(records_data, CompressionMethod::Zstd, limit);
            break;
        default:
            UNREACHABLE();
    }
    if (batch.attributes & 0x07)
        records_data = decompressed;

    Reader records_reader(records_data.data(), records_data.data() + records_data.size());
    if (static_cast<size_t>(num_records) > records_data.size())
        throwMalformed("number of records exceeds the size of the batch");

    /// A record of one byte is parsed into a much larger object, so the objects are counted before they are allocated.
    limit.consume(static_cast<size_t>(num_records) * sizeof(Record));
    batch.records.reserve(num_records);

    for (Int32 i = 0; i < num_records; ++i)
    {
        Int32 record_length = records_reader.varInt();
        if (record_length < 0)
            throwMalformed("negative record length");

        std::string_view record_data = records_reader.raw(record_length);
        Reader record_reader(record_data.data(), record_data.data() + record_data.size());

        Record & record = batch.records.emplace_back();
        record_reader.int8(); /// attributes
        record.timestamp = wrappingAdd(batch.base_timestamp, record_reader.varLong());
        record.offset = wrappingAdd(batch.base_offset, record_reader.varInt());
        record.key = readVarBytes(record_reader, limit);
        record.value = readVarBytes(record_reader, limit);

        Int32 num_headers = record_reader.varInt();
        if (num_headers < 0 || static_cast<size_t>(num_headers) > record_reader.remaining())
            throwMalformed("wrong number of record headers");
        limit.consume(static_cast<size_t>(num_headers) * sizeof(record.headers[0]));
        record.headers.reserve(num_headers);
        for (Int32 j = 0; j < num_headers; ++j)
        {
            auto header_key = readVarBytes(record_reader, limit);
            if (!header_key)
                throwMalformed("null header key");
            auto header_value = readVarBytes(record_reader, limit);
            record.headers.emplace_back(std::move(*header_key), std::move(header_value));
        }

        /// As in Kafka, the declared length of a record must match its content.
        if (!record_reader.eof())
            throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::INCORRECT_DATA,
                "A Kafka record has {} bytes after its last header", record_reader.remaining());
    }

    /// As in Kafka, the declared number of records must match the content of the batch.
    /// Otherwise the records after the declared count would be acknowledged without being inserted.
    if (!records_reader.eof())
        throw Error(ErrorCode::INVALID_RECORD, ErrorCodes::INCORRECT_DATA,
            "A Kafka record batch has {} bytes after its {} declared records", records_reader.remaining(), num_records);

    return batch;
}

void writeRecordBatch(String & out, const std::vector<Record> & records)
{
    chassert(!records.empty());
    Writer writer(out);

    const Int64 base_offset = records.front().offset;
    const Int64 base_timestamp = records.front().timestamp;
    Int64 max_timestamp = base_timestamp;
    for (const auto & record : records)
        max_timestamp = std::max(max_timestamp, record.timestamp);

    const size_t batch_start = out.size();
    writer.int64(base_offset);
    writer.int32(0); /// batch length, filled below
    writer.int32(0); /// partition leader epoch
    writer.int8(2); /// magic
    const size_t crc_pos = out.size();
    writer.uint32(0); /// crc, filled below
    const size_t crc_start = out.size();

    writer.int16(0); /// attributes: no compression, CreateTime, not transactional
    writer.int32(static_cast<Int32>(records.back().offset - base_offset));
    writer.int64(base_timestamp);
    writer.int64(max_timestamp);
    writer.int64(-1); /// producer id
    writer.int16(-1); /// producer epoch
    writer.int32(-1); /// base sequence
    writer.int32(static_cast<Int32>(records.size()));

    String body;
    for (const auto & record : records)
    {
        body.clear();
        Writer body_writer(body);
        body_writer.int8(0); /// attributes
        body_writer.varLong(wrappingSub(record.timestamp, base_timestamp));
        body_writer.varInt(static_cast<Int32>(record.offset - base_offset));
        writeVarBytes(body, record.key);
        writeVarBytes(body, record.value);
        body_writer.varInt(static_cast<Int32>(record.headers.size()));
        for (const auto & [header_key, header_value] : record.headers)
        {
            writeVarBytes(body, header_key);
            writeVarBytes(body, header_value);
        }

        writer.varInt(static_cast<Int32>(body.size()));
        out.append(body);
    }

    patchBigEndian(out, batch_start + 8, static_cast<UInt32>(out.size() - batch_start - 12));
    patchBigEndian(out, crc_pos, Deflate::crc32c(0, out.data() + crc_start, out.size() - crc_start));
}

void writeEmptyRecordBatch(String & out, Int64 last_offset)
{
    Writer writer(out);
    const size_t batch_start = out.size();
    writer.int64(last_offset);
    writer.int32(0); /// batch length, filled below
    writer.int32(0); /// partition leader epoch
    writer.int8(2); /// magic
    const size_t crc_pos = out.size();
    writer.uint32(0); /// crc, filled below
    const size_t crc_start = out.size();

    writer.int16(0); /// attributes
    writer.int32(0); /// last offset delta
    writer.int64(-1); /// base timestamp
    writer.int64(-1); /// max timestamp
    writer.int64(-1); /// producer id
    writer.int16(-1); /// producer epoch
    writer.int32(-1); /// base sequence
    writer.int32(0); /// number of records

    patchBigEndian(out, batch_start + 8, static_cast<UInt32>(out.size() - batch_start - 12));
    patchBigEndian(out, crc_pos, Deflate::crc32c(0, out.data() + crc_start, out.size() - crc_start));
}

ErrorCode getCurrentExceptionKafkaErrorCode()
{
    try
    {
        throw;
    }
    catch (const Error & e)
    {
        return e.kafkaCode();
    }
    catch (const Exception & e)
    {
        const int code = e.code();
        if (code == ErrorCodes::UNKNOWN_TABLE || code == ErrorCodes::UNKNOWN_DATABASE)
            return ErrorCode::UNKNOWN_TOPIC_OR_PARTITION;
        if (code == ErrorCodes::ACCESS_DENIED)
            return ErrorCode::TOPIC_AUTHORIZATION_FAILED;
        if (code == ErrorCodes::TIMEOUT_EXCEEDED || code == ErrorCodes::QUERY_WAS_CANCELLED)
            return ErrorCode::REQUEST_TIMED_OUT;
        if (code == ErrorCodes::VIOLATED_CONSTRAINT)
            return ErrorCode::INVALID_RECORD;
        if (code == ErrorCodes::TOO_LARGE_STRING_SIZE || code == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            return ErrorCode::MESSAGE_TOO_LARGE;
        if (code == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF || code == ErrorCodes::CANNOT_DECOMPRESS)
            return ErrorCode::CORRUPT_MESSAGE;
        return ErrorCode::UNKNOWN_SERVER_ERROR;
    }
    catch (...)
    {
        /// Ok: any other exception is reported to the client as an unknown server error.
        return ErrorCode::UNKNOWN_SERVER_ERROR;
    }
}

}

}
