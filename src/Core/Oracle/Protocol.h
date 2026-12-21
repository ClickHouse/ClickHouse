#pragma once

#include <base/types.h>

/** Constants of the Oracle Net protocol.
  *
  * The protocol has two layers:
  *  - TNS (Transparent Network Substrate), the transport: a stream of packets with an 8-byte header
  *    (`CONNECT`, `ACCEPT`, `REFUSE`, `REDIRECT`, `RESEND`, `DATA`, `MARKER`, `CONTROL`);
  *  - TTC (Two-Task Common), the presentation layer inside `DATA` packets: a sequence of messages, each
  *    starting with a one-byte message type (protocol negotiation, data type negotiation, function calls
  *    and their results).
  *
  * Oracle does not publish a specification of the protocol. The layout implemented here follows the
  * behaviour of the open-source thin drivers published by Oracle (python-oracledb, node-oracledb).
  */
namespace DB::Oracle
{

constexpr UInt16 DEFAULT_PORT = 1521;

/// TNS packet types.
namespace PacketType
{
    constexpr UInt8 CONNECT = 1;
    constexpr UInt8 ACCEPT = 2;
    constexpr UInt8 REFUSE = 4;
    constexpr UInt8 REDIRECT = 5;
    constexpr UInt8 DATA = 6;
    constexpr UInt8 RESEND = 11;
    constexpr UInt8 MARKER = 12;
    constexpr UInt8 CONTROL = 14;
}

/// Flags in the header of a packet.
namespace PacketFlags
{
    constexpr UInt8 REDIRECT = 0x04;
    constexpr UInt8 TLS_RENEGOTIATE = 0x08;
}

/// Flags at the start of the payload of a `DATA` packet.
namespace DataFlags
{
    constexpr UInt16 END_OF_FILE = 0x0040;
}

namespace MarkerType
{
    constexpr UInt8 BREAK = 1;
    constexpr UInt8 RESET = 2;
    constexpr UInt8 INTERRUPT = 3;
}

namespace ControlType
{
    constexpr UInt16 INBAND_NOTIFICATION = 8;
    constexpr UInt16 RESET_OOB = 9;
}

constexpr size_t PACKET_HEADER_SIZE = 8;

/// The versions of the transport protocol. Version 315 corresponds to Oracle Database 12.1 and introduced
/// the 4-byte packet length; older servers are not supported.
constexpr UInt16 TNS_VERSION_DESIRED = 319;
constexpr UInt16 TNS_VERSION_MINIMUM = 300;
constexpr UInt16 TNS_VERSION_MIN_ACCEPTED = 315;
constexpr UInt16 TNS_VERSION_MIN_OOB_CHECK = 318;

/// The session data unit: the maximum size of a packet. The initial value is used until the server accepts
/// the connection and tells the size it has chosen.
constexpr UInt32 SDU_INITIAL = 8192;
constexpr UInt32 SDU_REQUESTED = 65535;
constexpr UInt32 SDU_MIN = 512;
constexpr UInt32 SDU_MAX = 2 * 1024 * 1024;

/// Fields of the `CONNECT` packet.
constexpr UInt16 SERVICE_OPTIONS_DONT_CARE = 0x0001;
constexpr UInt16 PROTOCOL_CHARACTERISTICS = 0x4f98;
constexpr UInt8 NSI_DISABLE_NA = 0x04;
constexpr UInt8 NSI_NA_REQUIRED = 0x10;
constexpr UInt8 NSI_SUPPORT_SECURITY_RENEGOTIATION = 0x80;
constexpr size_t MAX_CONNECT_DATA_IN_CONNECT_PACKET = 230;

/// TTC message types.
namespace MessageType
{
    constexpr UInt8 PROTOCOL = 1;
    constexpr UInt8 DATA_TYPES = 2;
    constexpr UInt8 FUNCTION = 3;
    /// The result of a call: the number of the error (zero if there is none), the number of rows and so on.
    /// It is not named `ERROR`, which is a macro of the headers of Windows.
    constexpr UInt8 SERVER_ERROR = 4;
    constexpr UInt8 ROW_HEADER = 6;
    constexpr UInt8 ROW_DATA = 7;
    constexpr UInt8 PARAMETER = 8;
    constexpr UInt8 STATUS = 9;
    constexpr UInt8 IO_VECTOR = 11;
    constexpr UInt8 WARNING = 15;
    constexpr UInt8 DESCRIBE_INFO = 16;
    constexpr UInt8 PIGGYBACK = 17;
    constexpr UInt8 FLUSH_OUT_BINDS = 19;
    constexpr UInt8 BIT_VECTOR = 21;
    constexpr UInt8 SERVER_SIDE_PIGGYBACK = 23;
    constexpr UInt8 IMPLICIT_RESULTSET = 27;
    constexpr UInt8 RENEGOTIATE = 28;
    constexpr UInt8 END_OF_RESPONSE = 29;
    constexpr UInt8 TOKEN = 33;
}

/// TTC function codes.
namespace FunctionCode
{
    constexpr UInt8 FETCH = 5;
    constexpr UInt8 LOGOFF = 9;
    constexpr UInt8 COMMIT = 14;
    constexpr UInt8 ROLLBACK = 15;
    constexpr UInt8 EXECUTE = 94;
    constexpr UInt8 CLOSE_CURSORS = 105;
    constexpr UInt8 AUTH_PHASE_TWO = 115;
    constexpr UInt8 AUTH_PHASE_ONE = 118;
    constexpr UInt8 PING = 147;
}

/// Opcodes of the `SERVER_SIDE_PIGGYBACK` message.
namespace ServerPiggyback
{
    constexpr UInt8 QUERY_CACHE_INVALIDATION = 1;
    constexpr UInt8 OS_PID_MTS = 2;
    constexpr UInt8 TRACE_EVENT = 3;
    constexpr UInt8 SESS_RET = 4;
    constexpr UInt8 SYNC = 5;
    constexpr UInt8 LTXID = 7;
    constexpr UInt8 AC_REPLAY_CONTEXT = 8;
    constexpr UInt8 EXT_SYNC = 9;
    constexpr UInt8 SESS_SIGNATURE = 10;
}

/// Options of the `EXECUTE` function.
namespace ExecuteOption
{
    constexpr UInt32 PARSE = 0x01;
    constexpr UInt32 BIND = 0x08;
    constexpr UInt32 DEFINE = 0x10;
    constexpr UInt32 EXECUTE = 0x20;
    constexpr UInt32 FETCH = 0x40;
    constexpr UInt32 COMMIT = 0x100;
    constexpr UInt32 NOT_PLSQL = 0x8000;
    constexpr UInt32 DESCRIBE = 0x20000;
}

constexpr UInt32 EXECUTE_FLAG_IMPLICIT_RESULTSET = 0x8000;

/// The flags of the status of a call, which the server sends at its end.
constexpr UInt32 CALL_STATUS_TRANSACTION_IN_PROGRESS = 0x00000002;

/// Flags of a bind or define variable.
constexpr UInt8 BIND_USE_INDICATORS = 0x01;

/// Authentication.
constexpr UInt32 AUTH_MODE_LOGON = 0x00000001;
constexpr UInt32 AUTH_MODE_WITH_PASSWORD = 0x00000100;
constexpr UInt32 VERIFIER_TYPE_11G_1 = 0xb152;
constexpr UInt32 VERIFIER_TYPE_11G_2 = 0x1b25;
constexpr UInt32 VERIFIER_TYPE_12C = 0x4815;

/// Character sets. The client always asks for AL32UTF8, and the server converts the data.
constexpr UInt16 CHARSET_AL32UTF8 = 873;
constexpr UInt16 CHARSET_AL16UTF16 = 2000;

/// The character set `UTF8` of Oracle, which is CESU-8: a character outside of the basic plane
/// is a pair of surrogates, each of them encoded as three bytes.
constexpr UInt16 CHARSET_UTF8 = 871;
constexpr UInt8 ENCODING_MULTI_BYTE = 0x01;
constexpr UInt8 ENCODING_CONV_LENGTH = 0x02;

/// Character set forms.
constexpr UInt8 CHARSET_FORM_IMPLICIT = 1;
constexpr UInt8 CHARSET_FORM_NCHAR = 2;

/// Lengths.
constexpr UInt8 LENGTH_MAX_SHORT = 252;
constexpr UInt8 LENGTH_LONG_INDICATOR = 254;
constexpr UInt8 LENGTH_NULL_INDICATOR = 255;
constexpr UInt32 CHUNK_SIZE = 32767;
constexpr UInt32 MAX_LONG_LENGTH = 0x7fffffff;
constexpr UInt32 MAX_UROWID_LENGTH = 5267;

/// Server error numbers that the client interprets: `ORA_NO_DATA_FOUND` is the error `ORA-01403`.
/// The names do not start with `ERROR_`: the headers of Windows define macros with such names
/// (`ERROR_INVALID_SID`, `ERROR_PASSWORD_EXPIRED`), and a macro would replace the number here by another one.
constexpr UInt32 ORA_NO_DATA_FOUND = 1403;
constexpr UInt32 ORA_USER_REQUESTED_CANCEL = 1013;
constexpr UInt32 ORA_INVALID_SERVICE_NAME = 12514;
constexpr UInt32 ORA_INVALID_SID = 12505;
constexpr UInt32 ORA_INVALID_CREDENTIALS = 1017;
constexpr UInt32 ORA_ACCOUNT_LOCKED = 28000;
constexpr UInt32 ORA_PASSWORD_EXPIRED = 28001;
constexpr UInt32 ORA_SESSION_SHUTDOWN = 12572;
constexpr UInt32 ORA_INBAND_MESSAGE = 12573;

/// Compile-time capabilities: indexes into the capability vector and the values the client sets.
namespace CompileCap
{
    constexpr size_t SQL_VERSION = 0;
    constexpr size_t LOGON_TYPES = 4;
    constexpr size_t FEATURE_BACKPORT = 5;
    constexpr size_t FIELD_VERSION = 7;
    constexpr size_t SERVER_DEFINE_CONV = 8;
    constexpr size_t DEQUEUE_WITH_SELECTOR = 9;
    constexpr size_t TTC1 = 15;
    constexpr size_t OCI1 = 16;
    constexpr size_t TDS_VERSION = 17;
    constexpr size_t RPC_VERSION = 18;
    constexpr size_t RPC_SIG = 19;
    constexpr size_t DBF_VERSION = 21;
    constexpr size_t LOB = 23;
    constexpr size_t TTC2 = 26;
    constexpr size_t UB2_DTY = 27;
    constexpr size_t OCI2 = 31;
    constexpr size_t CLIENT_FN = 34;
    constexpr size_t TTC3 = 37;
    constexpr size_t SESS_SIGNATURE_VERSION = 39;
    constexpr size_t TTC4 = 40;
    constexpr size_t LOB2 = 42;
    constexpr size_t TTC5 = 44;
    constexpr size_t VECTOR_FEATURES = 52;
    constexpr size_t SIZE = 55;
}

/// Versions of the layout of TTC messages ("field versions").
namespace FieldVersion
{
    constexpr UInt8 V12_2 = 8;
    constexpr UInt8 V12_2_EXT1 = 9;
    constexpr UInt8 V18_1_EXT_1 = 11;
    constexpr UInt8 V20_1 = 14;
    constexpr UInt8 V23_1 = 17;
    constexpr UInt8 V23_1_EXT_1 = 18;
    constexpr UInt8 V23_1_EXT_3 = 20;
    constexpr UInt8 V23_4 = 24;
    constexpr UInt8 MAX = 24;
}

namespace RuntimeCap
{
    constexpr size_t COMPAT = 0;
    constexpr size_t TTC = 6;
    constexpr size_t SIZE = 13;

    constexpr UInt8 COMPAT_81 = 2;
    constexpr UInt8 TTC_ZERO_COPY = 0x01;
    constexpr UInt8 TTC_32K = 0x04;
}

/// Types of the values on the wire.
namespace TypeNum
{
    constexpr UInt8 VARCHAR = 1;
    constexpr UInt8 NUMBER = 2;
    constexpr UInt8 BINARY_INTEGER = 3;
    constexpr UInt8 LONG = 8;
    constexpr UInt8 ROWID = 11;
    constexpr UInt8 DATE = 12;
    constexpr UInt8 RAW = 23;
    constexpr UInt8 LONG_RAW = 24;
    constexpr UInt8 CHAR = 96;
    constexpr UInt8 BINARY_FLOAT = 100;
    constexpr UInt8 BINARY_DOUBLE = 101;
    constexpr UInt8 CURSOR = 102;
    constexpr UInt8 OBJECT = 109;
    constexpr UInt8 CLOB = 112;
    constexpr UInt8 BLOB = 113;
    constexpr UInt8 BFILE = 114;
    constexpr UInt8 JSON = 119;
    constexpr UInt8 VECTOR = 127;
    constexpr UInt8 TIMESTAMP = 180;
    constexpr UInt8 TIMESTAMP_TZ = 181;
    constexpr UInt8 INTERVAL_YM = 182;
    constexpr UInt8 INTERVAL_DS = 183;
    constexpr UInt8 UROWID = 208;
    constexpr UInt8 TIMESTAMP_LTZ = 231;
    constexpr UInt8 BOOLEAN = 252;
}

/// The scale that the server reports for a `NUMBER` without a declared scale.
constexpr Int8 NUMBER_SCALE_UNSPECIFIED = -127;

}
