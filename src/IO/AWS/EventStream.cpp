#include <IO/AWS/EventStream.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/Deflate/Checksums.h>
#include <IO/ReadBuffer.h>
#include <base/unaligned.h>


namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INCORRECT_DATA;
}

namespace DB::AWS
{

namespace
{

const String empty_string;

/// The lengths of the message and of its headers, and the checksum of the two.
constexpr size_t PRELUDE_SIZE = 12;
constexpr size_t CHECKSUM_SIZE = 4;

/// The limit of the reference implementation, `aws-c-event-stream`. A length above it is taken for garbage
/// instead of being allocated.
constexpr size_t MAX_MESSAGE_SIZE = 24 * 1024 * 1024;

/// The types of the value of a header. A byte of the stream can be any other number too.
enum HeaderValueType : uint8_t
{
    HEADER_TRUE = 0,
    HEADER_FALSE = 1,
    HEADER_INT8 = 2,
    HEADER_INT16 = 3,
    HEADER_INT32 = 4,
    HEADER_INT64 = 5,
    HEADER_BYTES = 6,
    HEADER_STRING = 7,
    HEADER_TIMESTAMP = 8,
    HEADER_UUID = 9,
};

/// `readBig` gives what the buffer already has and reads the rest from its source, as many bytes as it is asked for:
/// it does not wait until the buffer is full, as `next` of a buffer that reads from a connection does.
void readExact(ReadBuffer & in, char * to, size_t size)
{
    size_t bytes_read = in.readBig(to, size);
    if (bytes_read != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "The stream of events ends inside a message: {} bytes are read instead of {}", bytes_read, size);
}

String formatUUID(std::string_view bytes)
{
    String hex = hexString(bytes.data(), bytes.size());
    String res;
    res.reserve(36);
    for (size_t i = 0; i < hex.size(); ++i)
    {
        if (i == 8 || i == 12 || i == 16 || i == 20)
            res += '-';
        res += hex[i];
    }
    return res;
}

void parseHeaders(std::string_view data, MapWithMemoryTracking<String, String, std::less<>> & headers)
{
    size_t pos = 0;

    auto take = [&](size_t size)
    {
        if (size > data.size() - pos)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A header of a message of the stream of events does not fit into the headers of the message");
        std::string_view res = data.substr(pos, size);
        pos += size;
        return res;
    };

    while (pos < data.size())
    {
        size_t name_size = static_cast<uint8_t>(take(1)[0]);
        String name(take(name_size));
        const UInt32 type = static_cast<uint8_t>(take(1)[0]);

        String value;
        switch (type)
        {
            case HEADER_TRUE:
                value = "true";
                break;
            case HEADER_FALSE:
                value = "false";
                break;
            case HEADER_INT8:
                value = std::to_string(static_cast<int8_t>(take(1)[0]));
                break;
            case HEADER_INT16:
                value = std::to_string(unalignedLoadBigEndian<Int16>(take(2).data()));
                break;
            case HEADER_INT32:
                value = std::to_string(unalignedLoadBigEndian<Int32>(take(4).data()));
                break;
            case HEADER_INT64:
            case HEADER_TIMESTAMP:
                value = std::to_string(unalignedLoadBigEndian<Int64>(take(8).data()));
                break;
            case HEADER_BYTES:
            case HEADER_STRING:
            {
                size_t value_size = unalignedLoadBigEndian<UInt16>(take(2).data());
                value = String(take(value_size));
                break;
            }
            case HEADER_UUID:
                value = formatUUID(take(16));
                break;
            default:
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The header `{}` of a message of the stream of events has a value of an unknown type {}", name, type);
        }

        headers[std::move(name)] = std::move(value);
    }
}

}

const String & EventStreamMessage::getHeader(std::string_view name) const
{
    auto it = headers.find(name);
    return it == headers.end() ? empty_string : it->second;
}

bool readEventStreamMessage(ReadBuffer & in, EventStreamMessage & message)
{
    message.headers.clear();
    message.payload.clear();

    char prelude[PRELUDE_SIZE];
    size_t prelude_bytes = in.readBig(prelude, PRELUDE_SIZE);
    if (prelude_bytes == 0)
        return false;
    if (prelude_bytes != PRELUDE_SIZE)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "The stream of events ends inside the prelude of a message: {} bytes are read instead of {}", prelude_bytes, PRELUDE_SIZE);

    const size_t total_size = unalignedLoadBigEndian<UInt32>(prelude);
    const size_t headers_size = unalignedLoadBigEndian<UInt32>(prelude + 4);
    const UInt32 prelude_checksum = unalignedLoadBigEndian<UInt32>(prelude + 8);

    /// The checksum of the prelude is what tells a message from something else, such as the text of an error
    /// of a proxy: it is checked before the lengths are believed.
    UInt32 checksum = Deflate::crc32(0, prelude, 8);
    if (checksum != prelude_checksum)
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
            "The checksum of the prelude of a message of the stream of events does not match: what is read is not a stream of events");

    if (total_size < PRELUDE_SIZE + CHECKSUM_SIZE || total_size > MAX_MESSAGE_SIZE || headers_size > total_size - PRELUDE_SIZE - CHECKSUM_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A message of the stream of events has impossible lengths: {} bytes of the message, {} bytes of its headers",
            total_size, headers_size);

    const size_t payload_size = total_size - PRELUDE_SIZE - CHECKSUM_SIZE - headers_size;

    /// The checksum of the message covers the prelude with its own checksum.
    checksum = Deflate::crc32(checksum, prelude + 8, 4);

    VectorWithMemoryTracking<char> headers_data(headers_size);
    readExact(in, headers_data.data(), headers_size);
    checksum = Deflate::crc32(checksum, headers_data.data(), headers_size);

    message.payload.resize(payload_size);
    readExact(in, message.payload.data(), payload_size);
    checksum = Deflate::crc32(checksum, message.payload.data(), payload_size);

    char message_checksum[CHECKSUM_SIZE];
    readExact(in, message_checksum, CHECKSUM_SIZE);
    if (checksum != unalignedLoadBigEndian<UInt32>(message_checksum))
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "The checksum of a message of the stream of events does not match");

    parseHeaders(std::string_view(headers_data.data(), headers_size), message.headers);
    return true;
}

}

#endif
