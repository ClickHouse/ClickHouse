#include <Storages/RedisClient.h>

#include <Common/Exception.h>
#include <Common/NetException.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/SocketPeerClosed.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <base/find_symbols.h>

#include <Poco/Exception.h>

#include <algorithm>
#include <charconv>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int INTERNAL_REDIS_ERROR;
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace RedisClient
{

namespace
{

/// Simple strings, errors, integers, and the sizes of bulk strings and arrays are lines. A server sends short ones.
constexpr size_t MAX_LINE_SIZE = 64 * 1024;

/// Redis limits a string to 512 MB by default (`proto-max-bulk-len`), but the limit can be raised in its configuration.
/// The memory for a string is allocated only as its bytes arrive.
constexpr Int64 MAX_BULK_STRING_SIZE = std::numeric_limits<Int32>::max();

/// The number of elements of one array. The memory for them is allocated only as they arrive.
constexpr Int64 MAX_ARRAY_SIZE = (1LL << 32) - 1;

/// The replies to the commands that are used are nested two levels deep (`SCAN`),
/// while unbounded nesting would lead to stack overflow in the recursive parser.
constexpr size_t MAX_NESTING_DEPTH = 128;

/// A pool keeps many connections, so the buffers are smaller than the default.
constexpr size_t SOCKET_BUFFER_SIZE = 64 * 1024;

/// How much of an invalid line is shown in an error message.
constexpr size_t MAX_LINE_SIZE_IN_MESSAGE = 64;

std::string_view replyTypeToString(ReplyType type)
{
    switch (type)
    {
        case ReplyType::SimpleString: return "simple string";
        case ReplyType::Error: return "error";
        case ReplyType::Integer: return "integer";
        case ReplyType::BulkString: return "bulk string";
        case ReplyType::Array: return "array";
    }
    return "unknown";
}

void appendNumber(StringWithMemoryTracking & to, size_t value)
{
    /// The longest `UInt64` has 20 digits.
    char digits[20];
    const auto result = std::to_chars(digits, digits + sizeof(digits), value);
    to.append(digits, result.ptr - digits);
}

}


Command::Command(std::string_view name_)
    : name(name_)
{
    add(name_);
}

Command & Command::add(std::string_view argument)
{
    serialized.push_back('$');
    appendNumber(serialized, argument.size());
    serialized.append("\r\n", 2);
    serialized.append(argument.data(), argument.size());
    serialized.append("\r\n", 2);
    ++size;
    return *this;
}


void Reply::checkType(ReplyType expected) const
{
    if (type != expected)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected type of a reply from Redis: {}, expected: {}", replyTypeToString(type), replyTypeToString(expected));
}

const String & Reply::getSimpleString() const
{
    checkType(ReplyType::SimpleString);
    return string;
}

Int64 Reply::getInteger() const
{
    checkType(ReplyType::Integer);
    return integer;
}

bool Reply::isNilBulkString() const
{
    checkType(ReplyType::BulkString);
    return is_nil;
}

const String & Reply::getBulkString() const
{
    checkType(ReplyType::BulkString);
    if (is_nil)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Unexpected nil bulk string in a reply from Redis");
    return string;
}

String & Reply::getBulkString()
{
    checkType(ReplyType::BulkString);
    if (is_nil)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Unexpected nil bulk string in a reply from Redis");
    return string;
}

const VectorWithMemoryTracking<Reply> & Reply::getArray() const
{
    checkType(ReplyType::Array);
    return elements;
}

VectorWithMemoryTracking<Reply> & Reply::getArray()
{
    checkType(ReplyType::Array);
    return elements;
}


Connection::Connection(const Poco::Net::SocketAddress & address_, const ConnectionSettings & settings)
    : address(address_)
{
    try
    {
        socket.connect(address, settings.connect_timeout);
        socket.setReceiveTimeout(settings.receive_timeout);
        socket.setSendTimeout(settings.send_timeout);
        socket.setNoDelay(true);
    }
    catch (const Poco::TimeoutException & e)
    {
        throw NetException(ErrorCodes::SOCKET_TIMEOUT, "Cannot connect to Redis server {}: {} (connection timeout {} ms)",
            address.toString(), e.displayText(), settings.connect_timeout.totalMilliseconds());
    }
    catch (const Poco::IOException & e)
    {
        throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot connect to Redis server {}: {}", address.toString(), e.displayText());
    }

    in = std::make_unique<ReadBufferFromPocoSocket>(socket, SOCKET_BUFFER_SIZE);
    out = std::make_unique<WriteBufferFromPocoSocket>(socket, SOCKET_BUFFER_SIZE);
}

Connection::~Connection()
{
    /// Nothing is buffered between commands, so there is nothing to flush.
    out->cancel();
}

bool Connection::isReusable() const
{
    /// Unread data would be read as the reply to the next command.
    return !broken && !in->hasPendingData() && getSocketState(socket) == SocketState::Idle;
}

Reply Connection::execute(const Command & command)
{
    if (broken)
        throw Exception(ErrorCodes::NETWORK_ERROR,
            "The connection to Redis server {} cannot be used after an error", address.toString());

    /// Until the whole reply is read, the stream is not at the boundary of a reply.
    /// If anything throws in between, the connection cannot be used for another command.
    broken = true;

    if (in->hasPendingData())
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Redis server {} sent data that is not a reply to a command", address.toString());

    StringWithMemoryTracking header;
    header.push_back('*');
    appendNumber(header, command.size);
    header.append("\r\n", 2);

    out->write(header.data(), header.size());
    out->write(command.serialized.data(), command.serialized.size());
    out->next();

    Reply reply = readReply(0);
    broken = false;

    if (reply.type == ReplyType::Error)
        throw Exception(ErrorCodes::INTERNAL_REDIS_ERROR, "Redis server {} replied to the command {} with an error: {}",
            address.toString(), command.name, reply.string);

    return reply;
}

Reply Connection::readReply(size_t depth)
{
    Reply reply;

    const char marker = readByte();
    switch (marker)
    {
        case '+':
        {
            reply.type = ReplyType::SimpleString;
            readLine(reply.string);
            break;
        }
        case '-':
        {
            reply.type = ReplyType::Error;
            readLine(reply.string);
            break;
        }
        case ':':
        {
            reply.type = ReplyType::Integer;
            reply.integer = readInteger();
            break;
        }
        case '$':
        {
            reply.type = ReplyType::BulkString;

            const Int64 size = readInteger();
            if (size == -1)
            {
                reply.is_nil = true;
                break;
            }
            if (size < 0 || size > MAX_BULK_STRING_SIZE)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Invalid size {} of a bulk string in a reply from Redis server {}, the maximum is {}",
                    size, address.toString(), MAX_BULK_STRING_SIZE);

            readBytes(reply.string, static_cast<size_t>(size));
            readLineEnd();
            break;
        }
        case '*':
        {
            reply.type = ReplyType::Array;

            if (depth >= MAX_NESTING_DEPTH)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Too deep nesting of arrays in a reply from Redis server {}, the maximum is {}",
                    address.toString(), MAX_NESTING_DEPTH);

            const Int64 size = readInteger();
            if (size == -1)
            {
                reply.is_nil = true;
                break;
            }
            if (size < 0 || size > MAX_ARRAY_SIZE)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Invalid size {} of an array in a reply from Redis server {}, the maximum is {}",
                    size, address.toString(), MAX_ARRAY_SIZE);

            /// Nothing is reserved: the size is only what the server declares, and the elements are added as they arrive.
            for (Int64 i = 0; i < size; ++i)
                reply.elements.push_back(readReply(depth + 1));
            break;
        }
        default:
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Unexpected type 0x{:02x} of a reply from Redis server {}",
                static_cast<UInt32>(static_cast<UInt8>(marker)), address.toString());
    }

    return reply;
}

char Connection::readByte()
{
    char c = 0;
    if (!in->read(c))
        throwLostConnection();
    return c;
}

void Connection::readLine(String & line)
{
    while (true)
    {
        if (in->eof())
            throwLostConnection();

        /// A line contains neither `\r` nor `\n`. If it does not end with `\r\n`, it is found by `readLineEnd`.
        const char * begin = in->position();
        const char * end = in->buffer().end();
        const char * line_end = find_first_symbols<'\r', '\n'>(begin, end);

        if (line.size() + (line_end - begin) > MAX_LINE_SIZE)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Too long line in a reply from Redis server {}, the maximum is {}", address.toString(), MAX_LINE_SIZE);

        line.append(begin, line_end);
        in->position() += line_end - begin;

        if (line_end != end)
            break;
    }

    readLineEnd();
}

void Connection::readLineEnd()
{
    if (readByte() != '\r' || readByte() != '\n')
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Expected a line end in a reply from Redis server {}", address.toString());
}

Int64 Connection::readInteger()
{
    String line;
    readLine(line);

    /// Only an optional minus and digits: no plus, no whitespace. An overflow is an error.
    Int64 value = 0;
    const char * end = line.data() + line.size();
    const auto result = std::from_chars(line.data(), end, value);
    if (result.ec != std::errc() || result.ptr != end)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Invalid integer '{}' in a reply from Redis server {}",
            std::string_view(line).substr(0, MAX_LINE_SIZE_IN_MESSAGE), address.toString());

    return value;
}

void Connection::readBytes(String & to, size_t size)
{
    /// The bytes are appended as they arrive, so that the memory is not allocated by the size that the server only declares.
    while (to.size() < size)
    {
        if (in->eof())
            throwLostConnection();

        const size_t bytes = std::min(size - to.size(), in->available());
        to.append(in->position(), bytes);
        in->position() += bytes;
    }
}

void Connection::throwLostConnection() const
{
    throw NetException(ErrorCodes::NETWORK_ERROR, "Lost connection to Redis server {}", address.toString());
}

}

}
