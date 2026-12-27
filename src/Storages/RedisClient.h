#pragma once

#include <base/types.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Timespan.h>

#include <memory>
#include <string_view>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// A minimal synchronous client of the Redis serialization protocol, version 2 (RESP2):
/// https://redis.io/docs/latest/develop/reference/protocol-spec/
///
/// It implements only what the `Redis` table engine, the `redis` table function, and the `redis` dictionary source need:
/// sending a command as an array of bulk strings and reading its reply.
/// There is no pipelining, no publish/subscribe, no cluster or sentinel support, and no TLS.
/// The connection is synchronous: one command at a time.
namespace RedisClient
{

/// A command is its name and its arguments, which are sent as an array of bulk strings. The arguments are binary-safe.
class Command
{
public:
    explicit Command(std::string_view name_);

    Command & add(std::string_view argument);

private:
    friend class Connection;

    /// For error messages.
    String name;
    /// The number of the bulk strings, the name of the command included.
    size_t size = 0;
    /// The bulk strings as they are sent: `$<size>\r\n<bytes>\r\n` for every one.
    StringWithMemoryTracking serialized;
};

enum class ReplyType : uint8_t
{
    /// `+OK\r\n`
    SimpleString,
    /// `-ERR unknown command\r\n`
    Error,
    /// `:1\r\n`
    Integer,
    /// `$5\r\nvalue\r\n`, or the nil `$-1\r\n`
    BulkString,
    /// `*2\r\n` and two replies of any type, or the nil `*-1\r\n`
    Array,
};

struct Reply
{
    ReplyType type = ReplyType::BulkString;
    /// A nil bulk string (e.g. there is no value for a key) or a nil array.
    bool is_nil = false;
    Int64 integer = 0;
    /// The value of a simple string or of a bulk string, or the message of an error.
    String string;
    VectorWithMemoryTracking<Reply> elements;

    /// These throw `UNEXPECTED_PACKET_FROM_SERVER` if the reply is of another type.

    [[nodiscard]] const String & getSimpleString() const;
    [[nodiscard]] Int64 getInteger() const;

    [[nodiscard]] bool isNilBulkString() const;
    /// The value of a bulk string. Throws if it is nil.
    [[nodiscard]] const String & getBulkString() const;
    [[nodiscard]] String & getBulkString();

    /// The elements of an array. A nil array has no elements, like an empty one.
    [[nodiscard]] const VectorWithMemoryTracking<Reply> & getArray() const;
    [[nodiscard]] VectorWithMemoryTracking<Reply> & getArray();

private:
    void checkType(ReplyType expected) const;
};

struct ConnectionSettings
{
    Poco::Timespan connect_timeout{DBMS_DEFAULT_CONNECT_TIMEOUT_SEC, 0};
    /// The timeouts for a single read or write on the socket.
    Poco::Timespan send_timeout{DBMS_DEFAULT_SEND_TIMEOUT_SEC, 0};
    Poco::Timespan receive_timeout{DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC, 0};
};

/// One connection to a Redis server. Not thread-safe.
class Connection
{
public:
    /// Connects. Throws `NETWORK_ERROR` or `SOCKET_TIMEOUT`.
    Connection(const Poco::Net::SocketAddress & address_, const ConnectionSettings & settings);
    ~Connection();

    /// Sends the command and reads its reply. Throws `INTERNAL_REDIS_ERROR` if the reply is an error.
    /// If it throws anything else (the connection is lost, a timeout, a malformed reply), the connection
    /// cannot be used anymore.
    Reply execute(const Command & command);

    /// Whether no command has failed in the middle of its reply, so the connection can be used for another command.
    [[nodiscard]] bool isUsable() const { return !broken; }

    /// Whether the connection is usable, alive, and has no unread data, so it can be taken from a pool.
    [[nodiscard]] bool isReusable() const;

private:
    Reply readReply(size_t depth);
    char readByte();
    /// Reads a line up to `\r\n`, which is not included.
    void readLine(String & line);
    void readLineEnd();
    Int64 readInteger();
    void readBytes(String & to, size_t size);
    [[noreturn]] void throwLostConnection() const;

    Poco::Net::SocketAddress address;
    Poco::Net::StreamSocket socket;
    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<WriteBuffer> out;
    /// Whether the stream is not at the boundary of a reply: a command was not sent completely, or its reply was not read
    /// completely. The next reply would be read from the middle of the previous one.
    bool broken = false;
};

}

}
