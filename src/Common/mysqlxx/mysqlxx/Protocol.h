#pragma once

#include <cstddef>
#include <cstdint>


/** Constants of the MySQL client/server protocol.
  * See https://dev.mysql.com/doc/dev/mysql-server/latest/PAGE_PROTOCOL.html
  * and https://mariadb.com/kb/en/clientserver-protocol/
  */
namespace mysqlxx
{

namespace Capability
{
    inline constexpr uint32_t LONG_PASSWORD = 1U << 0; /// Named `CLIENT_MYSQL` by MariaDB: it is unset by MariaDB servers.
    inline constexpr uint32_t LONG_FLAG = 1U << 2;
    inline constexpr uint32_t CONNECT_WITH_DB = 1U << 3;
    inline constexpr uint32_t COMPRESS = 1U << 5;
    inline constexpr uint32_t LOCAL_FILES = 1U << 7;
    inline constexpr uint32_t PROTOCOL_41 = 1U << 9;
    inline constexpr uint32_t SSL = 1U << 11;
    inline constexpr uint32_t TRANSACTIONS = 1U << 13;
    inline constexpr uint32_t SECURE_CONNECTION = 1U << 15;
    inline constexpr uint32_t MULTI_STATEMENTS = 1U << 16;
    inline constexpr uint32_t MULTI_RESULTS = 1U << 17;
    inline constexpr uint32_t PS_MULTI_RESULTS = 1U << 18;
    inline constexpr uint32_t PLUGIN_AUTH = 1U << 19;
    inline constexpr uint32_t CONNECT_ATTRS = 1U << 20;
    inline constexpr uint32_t PLUGIN_AUTH_LENENC_CLIENT_DATA = 1U << 21;
    inline constexpr uint32_t SESSION_TRACK = 1U << 23;
    inline constexpr uint32_t DEPRECATE_EOF = 1U << 24;
}

namespace ServerStatus
{
    inline constexpr uint16_t IN_TRANS = 1U << 0;
    inline constexpr uint16_t AUTOCOMMIT = 1U << 1;
    inline constexpr uint16_t MORE_RESULTS_EXISTS = 1U << 3;
    inline constexpr uint16_t NO_BACKSLASH_ESCAPES = 1U << 9;
}

enum class Command : uint8_t
{
    Quit = 0x01,
    InitDB = 0x02,
    Query = 0x03,
    Ping = 0x0e,
};

/// The type of a column of a result set (`enum_field_types` in the C API).
enum class FieldType : uint8_t
{
    Decimal = 0,
    Tiny = 1,
    Short = 2,
    Long = 3,
    Float = 4,
    Double = 5,
    Null = 6,
    Timestamp = 7,
    LongLong = 8,
    Int24 = 9,
    Date = 10,
    Time = 11,
    DateTime = 12,
    Year = 13,
    NewDate = 14,
    VarChar = 15,
    Bit = 16,
    Timestamp2 = 17,
    DateTime2 = 18,
    Time2 = 19,
    JSON = 245,
    NewDecimal = 246,
    Enum = 247,
    Set = 248,
    TinyBlob = 249,
    MediumBlob = 250,
    LongBlob = 251,
    Blob = 252,
    VarString = 253,
    String = 254,
    Geometry = 255,
};

/// Flags of a column of a result set.
namespace FieldFlag
{
    inline constexpr uint16_t NOT_NULL = 1U << 0;
    inline constexpr uint16_t PRIMARY_KEY = 1U << 1;
    inline constexpr uint16_t UNSIGNED = 1U << 5;
    inline constexpr uint16_t BINARY = 1U << 7;
}

/// The size of a packet header: three bytes of the payload length and the sequence number.
inline constexpr size_t PACKET_HEADER_SIZE = 4;

/// A payload of this size is continued in the next packet.
inline constexpr size_t MAX_PACKET_PAYLOAD_SIZE = 0xFFFFFF;

/// The additional header of the compressed protocol: three bytes of the compressed length, the sequence number
/// and three bytes of the uncompressed length (zero if the payload is not compressed).
inline constexpr size_t COMPRESSED_PACKET_HEADER_SIZE = 7;

/// Payloads shorter than this are sent uncompressed even when the compressed protocol is on.
inline constexpr size_t MIN_COMPRESS_LENGTH = 50;

/// `utf8mb4_general_ci`: the identifier of the collation sent in the handshake.
inline constexpr uint8_t HANDSHAKE_COLLATION_UTF8MB4 = 45;

/// The first byte of a response packet.
namespace PacketMarker
{
    inline constexpr uint8_t OK = 0x00;
    inline constexpr uint8_t AUTH_MORE_DATA = 0x01;
    inline constexpr uint8_t LOCAL_INFILE = 0xFB;
    inline constexpr uint8_t END_OF_DATA = 0xFE; /// EOF, or OK when `DEPRECATE_EOF` is on, or an authentication switch request.
    inline constexpr uint8_t ERROR = 0xFF;
}

/// Error numbers which the client generates itself (`errmsg.h` in the C API).
/// The names and the values are the ones users know from MySQL and MariaDB clients.
enum ClientError : int /// NOLINT(readability-enum-initial-value)
{
    CR_UNKNOWN_ERROR = 2000,
    CR_SOCKET_CREATE_ERROR = 2001,
    CR_CONNECTION_ERROR = 2002,
    CR_CONN_HOST_ERROR = 2003,
    CR_IPSOCK_ERROR = 2004,
    CR_UNKNOWN_HOST = 2005,
    CR_SERVER_GONE_ERROR = 2006,
    CR_VERSION_ERROR = 2007,
    CR_SERVER_HANDSHAKE_ERR = 2012,
    CR_SERVER_LOST = 2013,
    CR_COMMANDS_OUT_OF_SYNC = 2014,
    CR_NET_PACKET_TOO_LARGE = 2020,
    CR_SSL_CONNECTION_ERROR = 2026,
    CR_MALFORMED_PACKET = 2027,
    CR_NOT_IMPLEMENTED = 2054,
    CR_AUTH_PLUGIN_CANNOT_LOAD = 2059,
    CR_AUTH_PLUGIN_ERR = 2061,
    CR_ERR_NET_UNCOMPRESS = 5015,
};

/// Error numbers which the server sends (`mysqld_error.h` in the C API): only the ones the code refers to.
enum ServerError : int /// NOLINT(readability-enum-initial-value)
{
    ER_DBACCESS_DENIED_ERROR = 1044,
    ER_ACCESS_DENIED_ERROR = 1045,
    ER_BAD_DB_ERROR = 1049,
    ER_TABLEACCESS_DENIED_ERROR = 1142,
};

}
