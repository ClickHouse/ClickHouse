#pragma once

#include <base/types.h>

/// Constants of the Tabular Data Stream protocol (TDS), version 7.4, as published by Microsoft in [MS-TDS].
/// Only what the client in this directory uses is listed.

namespace DB::MSSQL
{

/// The version requested in `LOGIN7`: TDS 7.4 (SQL Server 2012 and newer, Azure SQL).
constexpr UInt32 TDS_VERSION_7_4 = 0x74000004;

/// The size of packets before the negotiated size comes into effect.
constexpr size_t INITIAL_PACKET_SIZE = 4096;
constexpr size_t MIN_PACKET_SIZE = 512;
constexpr size_t MAX_PACKET_SIZE = 32767;
constexpr size_t PACKET_HEADER_SIZE = 8;

enum class PacketType : UInt8
{
    SQLBatch = 0x01,
    RPC = 0x03,
    TabularResult = 0x04,
    Attention = 0x06,
    BulkLoad = 0x07,
    Login7 = 0x10,
    PreLogin = 0x12,
};

namespace PacketStatus
{
    constexpr UInt8 NORMAL = 0x00;
    constexpr UInt8 END_OF_MESSAGE = 0x01;
}

namespace PreLoginOption
{
    constexpr UInt8 VERSION = 0x00;
    constexpr UInt8 ENCRYPTION = 0x01;
    constexpr UInt8 INSTANCE = 0x02;
    constexpr UInt8 THREAD_ID = 0x03;
    constexpr UInt8 MARS = 0x04;
    constexpr UInt8 TERMINATOR = 0xFF;
}

namespace PreLoginEncryption
{
    constexpr UInt8 OFF = 0x00;         /// Encryption is available but off: only the login packet is encrypted.
    constexpr UInt8 ON = 0x01;          /// The whole session is encrypted.
    constexpr UInt8 NOT_SUPPORTED = 0x02;
    constexpr UInt8 REQUIRED = 0x03;    /// The whole session is encrypted, the peer insists on it.
}

namespace Token
{
    constexpr UInt8 RETURN_STATUS = 0x79;
    constexpr UInt8 COLMETADATA = 0x81;
    constexpr UInt8 ALTMETADATA = 0x88;
    constexpr UInt8 TABNAME = 0xA4;
    constexpr UInt8 COLINFO = 0xA5;
    constexpr UInt8 ORDER = 0xA9;
    constexpr UInt8 ERROR = 0xAA;
    constexpr UInt8 INFO = 0xAB;
    constexpr UInt8 RETURN_VALUE = 0xAC;
    constexpr UInt8 LOGIN_ACK = 0xAD;
    constexpr UInt8 FEATURE_EXT_ACK = 0xAE;
    constexpr UInt8 ROW = 0xD1;
    constexpr UInt8 NBC_ROW = 0xD2;
    constexpr UInt8 ALT_ROW = 0xD3;
    constexpr UInt8 ENV_CHANGE = 0xE3;
    constexpr UInt8 SESSION_STATE = 0xE4;
    constexpr UInt8 SSPI = 0xED;
    constexpr UInt8 FED_AUTH_INFO = 0xEE;
    constexpr UInt8 DONE = 0xFD;
    constexpr UInt8 DONE_PROC = 0xFE;
    constexpr UInt8 DONE_IN_PROC = 0xFF;
}

namespace DoneStatus
{
    constexpr UInt16 MORE = 0x0001;
    constexpr UInt16 ERROR = 0x0002;
    constexpr UInt16 COUNT = 0x0010;
    constexpr UInt16 ATTENTION = 0x0020;
    constexpr UInt16 SERVER_ERROR = 0x0100;
}

namespace EnvChange
{
    constexpr UInt8 DATABASE = 1;
    constexpr UInt8 PACKET_SIZE = 4;
    constexpr UInt8 COLLATION = 7;
    constexpr UInt8 BEGIN_TRANSACTION = 8;
    constexpr UInt8 COMMIT_TRANSACTION = 9;
    constexpr UInt8 ROLLBACK_TRANSACTION = 10;
    constexpr UInt8 TRANSACTION_ENDED = 17;
    constexpr UInt8 ROUTING = 20;
}

/// Identifiers of data types on the wire.
namespace TypeId
{
    /// Fixed-length types: the value has no length prefix.
    constexpr UInt8 NULL_TYPE = 0x1F;
    constexpr UInt8 INT1 = 0x30;
    constexpr UInt8 BIT = 0x32;
    constexpr UInt8 INT2 = 0x34;
    constexpr UInt8 INT4 = 0x38;
    constexpr UInt8 DATETIME4 = 0x3A;
    constexpr UInt8 FLOAT4 = 0x3B;
    constexpr UInt8 MONEY = 0x3C;
    constexpr UInt8 DATETIME = 0x3D;
    constexpr UInt8 FLOAT8 = 0x3E;
    constexpr UInt8 MONEY4 = 0x7A;
    constexpr UInt8 INT8 = 0x7F;

    /// Types with a one-byte length prefix.
    constexpr UInt8 GUID = 0x24;
    constexpr UInt8 INT_N = 0x26;
    constexpr UInt8 DATE_N = 0x28;
    constexpr UInt8 TIME_N = 0x29;
    constexpr UInt8 DATETIME2_N = 0x2A;
    constexpr UInt8 DATETIMEOFFSET_N = 0x2B;
    constexpr UInt8 BIT_N = 0x68;
    constexpr UInt8 DECIMAL_N = 0x6A;
    constexpr UInt8 NUMERIC_N = 0x6C;
    constexpr UInt8 FLOAT_N = 0x6D;
    constexpr UInt8 MONEY_N = 0x6E;
    constexpr UInt8 DATETIME_N = 0x6F;

    /// Types with a two-byte length prefix, or partially length-prefixed (PLP) if the declared length is 0xFFFF.
    constexpr UInt8 BIG_VARBINARY = 0xA5;
    constexpr UInt8 BIG_VARCHAR = 0xA7;
    constexpr UInt8 BIG_BINARY = 0xAD;
    constexpr UInt8 BIG_CHAR = 0xAF;
    constexpr UInt8 NVARCHAR = 0xE7;
    constexpr UInt8 NCHAR = 0xEF;

    /// Types with a four-byte length prefix.
    constexpr UInt8 IMAGE = 0x22;
    constexpr UInt8 TEXT = 0x23;
    constexpr UInt8 VARIANT = 0x62;
    constexpr UInt8 NTEXT = 0x63;

    /// Always partially length-prefixed.
    constexpr UInt8 UDT = 0xF0;
    constexpr UInt8 XML = 0xF1;
}

namespace ColumnFlags
{
    constexpr UInt16 NULLABLE = 0x0001;
    constexpr UInt16 UPDATEABLE = 0x0008;
    constexpr UInt16 IDENTITY = 0x0010;
    constexpr UInt16 COMPUTED = 0x0020;
}

/// The user type of the columns of the type `rowversion` (`timestamp`).
constexpr UInt32 USER_TYPE_ROWVERSION = 80;

constexpr UInt16 PLP_MARKER = 0xFFFF;
constexpr UInt64 PLP_NULL = 0xFFFFFFFFFFFFFFFFULL;
constexpr UInt64 PLP_UNKNOWN_LENGTH = 0xFFFFFFFFFFFFFFFEULL;

/// The limit of the size of a value of a large object type in SQL Server.
constexpr UInt64 MAX_VALUE_SIZE = 0x7FFFFFFF;

/// The number of columns in a result set is limited to 4096 in SQL Server.
constexpr size_t MAX_COLUMNS = 4096;

}
