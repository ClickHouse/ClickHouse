#include <Core/MySQL/MySQLBinlogEvents.h>

#include <Core/MySQL/MySQLReplicationReader.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <base/scope_guard.h>
#include <Common/StringUtils.h>
#include <Poco/String.h>

#include <zlib.h>
#include <zstd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

namespace
{

constexpr size_t checksum_size = 4;

/// A sanity limit for the things whose number is read from the stream before they are allocated.
constexpr UInt64 max_columns = 4096;

UInt32 calculateChecksum(std::string_view data)
{
    return static_cast<UInt32>(crc32_z(0, reinterpret_cast<const Bytef *>(data.data()), data.size()));
}

VectorWithMemoryTracking<bool> readBitmap(PayloadReader & in, size_t bits)
{
    std::string_view bytes = in.readBytes((bits + 7) / 8);
    VectorWithMemoryTracking<bool> res(bits);
    for (size_t i = 0; i < bits; ++i)
        res[i] = (static_cast<UInt8>(bytes[i / 8]) >> (i % 8)) & 1;
    return res;
}

/// The bitmaps of the optional metadata of the table map have the most significant bit first.
VectorWithMemoryTracking<bool> readBitmapMostSignificantFirst(std::string_view bytes, size_t bits)
{
    if (bytes.size() < (bits + 7) / 8)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A bitmap of {} bits in the table map event is too short: {} bytes", bits, bytes.size());

    VectorWithMemoryTracking<bool> res(bits);
    for (size_t i = 0; i < bits; ++i)
        res[i] = (static_cast<UInt8>(bytes[i / 8]) >> (7 - i % 8)) & 1;
    return res;
}

/// Decompresses a buffer which was compressed by MariaDB (`log_bin_compress`): a byte with the size of the length,
/// the length of the data in big endian, the data compressed by zlib.
///
/// The length is what the event tells about itself, and it can be anything up to 4 GiB in an event of a few bytes,
/// so the memory is not allocated by it: the buffer grows as the data is decompressed.
std::shared_ptr<const StringWithMemoryTracking> decompressMariaDB(std::string_view data)
{
    PayloadReader in(data);
    const UInt8 header = in.readUInt8();
    if ((header & 0xE0) != 0x80)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Unknown format of a compressed event of MariaDB: header byte {}", static_cast<UInt32>(header));

    const size_t length_size = header & 0x07;
    if (length_size == 0 || length_size > 4)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid header of a compressed event of MariaDB");

    const UInt64 uncompressed_size = in.readUIntBigEndian(length_size);
    std::string_view compressed = in.readRest();

    z_stream stream{};
    if (inflateInit(&stream) != Z_OK)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Cannot create a decompressor for an event of MariaDB");
    /// The call is in a lambda because `inflateEnd` is a macro which expands to its own name,
    /// which `-Wdisabled-macro-expansion` refuses inside of the `SCOPE_EXIT` macro.
    auto end_stream = [&stream] { inflateEnd(&stream); };
    SCOPE_EXIT({ end_stream(); });

    stream.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(compressed.data()));
    stream.avail_in = static_cast<uInt>(compressed.size());

    auto res = std::make_shared<StringWithMemoryTracking>();
    static constexpr size_t min_chunk_size = 65536;

    while (true)
    {
        /// A byte more than the length, to see if the data is longer than the event tells.
        const size_t old_size = res->size();
        const size_t chunk = std::min<UInt64>(uncompressed_size + 1 - old_size, std::max(old_size, min_chunk_size));
        res->resize(old_size + chunk);

        stream.next_out = reinterpret_cast<Bytef *>(res->data() + old_size);
        stream.avail_out = static_cast<uInt>(chunk);
        const int code = inflate(&stream, Z_NO_FLUSH);
        const size_t produced = chunk - stream.avail_out;
        res->resize(old_size + produced);

        if (code == Z_STREAM_END)
            break;
        if (code != Z_OK || produced == 0 || res->size() > uncompressed_size)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Cannot decompress an event of MariaDB: zlib error {} after {} bytes of {}", code, res->size(), uncompressed_size);
    }

    if (res->size() != uncompressed_size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A compressed event of MariaDB has {} bytes of data instead of {}", res->size(), uncompressed_size);

    /// The compressed data is all the rest of the event: the bytes after its end are not of an event of a server.
    if (stream.avail_in != 0)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A compressed event of MariaDB has {} bytes after the end of the compressed data", static_cast<UInt64>(stream.avail_in));
    return res;
}

/// Whether the type is counted in the list of the numeric columns of the optional metadata of the table map.
/// `YEAR` is in the list, with the flag of an unsigned column: both MySQL (8.0, 8.4, 9) and MariaDB write it so,
/// although the function of their sources which reads the field does not count it.
bool isNumericType(ColumnType type)
{
    switch (type)
    {
        case ColumnType::Tiny:
        case ColumnType::Short:
        case ColumnType::Int24:
        case ColumnType::Long:
        case ColumnType::LongLong:
        case ColumnType::NewDecimal:
        case ColumnType::Float:
        case ColumnType::Double:
        case ColumnType::Year:
            return true;
        default:
            return false;
    }
}

/// `ENUM` and `SET` are written as `String` with the real type in the metadata.
ColumnType getRealType(ColumnType type, UInt16 metadata)
{
    if (type == ColumnType::String)
    {
        const ColumnType real_type = static_cast<ColumnType>(metadata >> 8);
        if (real_type == ColumnType::Enum || real_type == ColumnType::Set)
            return real_type;
    }
    return type;
}

/// Whether the type is counted in the list of the columns with collations of the optional metadata of the table map.
bool isCharacterType(ColumnType real_type, bool geometry_has_collation)
{
    switch (real_type)
    {
        case ColumnType::String:
        case ColumnType::VarString:
        case ColumnType::VarChar:
        case ColumnType::Blob:
            return true;
        case ColumnType::Geometry:
            return geometry_has_collation;
        default:
            return false;
    }
}

/// The size of the metadata of a column in the table map event.
size_t getMetadataSize(ColumnType type)
{
    switch (type)
    {
        case ColumnType::Float:
        case ColumnType::Double:
        case ColumnType::Blob:
        case ColumnType::TinyBlob:
        case ColumnType::MediumBlob:
        case ColumnType::LongBlob:
        case ColumnType::Geometry:
        case ColumnType::JSON:
        case ColumnType::Vector:
        case ColumnType::Time2:
        case ColumnType::DateTime2:
        case ColumnType::Timestamp2:
            return 1;

        case ColumnType::VarChar:
        case ColumnType::VarString:
        case ColumnType::Bit:
        case ColumnType::NewDecimal:
        case ColumnType::String:
        case ColumnType::Enum:
        case ColumnType::Set:
            return 2;

        case ColumnType::Decimal:
        case ColumnType::Tiny:
        case ColumnType::Short:
        case ColumnType::Long:
        case ColumnType::Null:
        case ColumnType::Timestamp:
        case ColumnType::LongLong:
        case ColumnType::Int24:
        case ColumnType::Date:
        case ColumnType::Time:
        case ColumnType::DateTime:
        case ColumnType::Year:
        case ColumnType::NewDate:
            return 0;

        case ColumnType::TypedArray:
            break;
    }

    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
        "Unknown type {} of a column in the table map event", static_cast<UInt32>(type));
}

/// The versions of the servers which write the checksum algorithm into the format description event.
bool isChecksumAware(const String & server_version)
{
    UInt32 parts[3] = {0, 0, 0};
    size_t part = 0;
    for (char c : server_version)
    {
        if (isNumericASCII(c))
            parts[part] = parts[part] * 10 + (c - '0');
        else if (c == '.' && part < 2)
            ++part;
        else
            break;
    }

    const UInt32 version = parts[0] * 10000 + parts[1] * 100 + parts[2];
    const bool is_mariadb = server_version.contains("MariaDB");
    return version >= (is_mariadb ? 50300U : 50601U);
}

}

String formatXID(std::string_view gtrid, std::string_view bqual, UInt32 format_id)
{
    auto to_hex = [](std::string_view bytes)
    {
        String res;
        res.reserve(bytes.size() * 2);
        for (char c : bytes)
        {
            res += hexDigitLowercase(static_cast<UInt8>(c) >> 4);
            res += hexDigitLowercase(static_cast<UInt8>(c) & 0xF);
        }
        return res;
    };

    return fmt::format("X'{}',X'{}',{}", to_hex(gtrid), to_hex(bqual), format_id);
}

const char * EventParser::getEventTypeName(UInt8 type)
{
    switch (type)
    {
        case 0: return "UNKNOWN_EVENT";
        case 1: return "START_EVENT_V3";
        case 2: return "QUERY_EVENT";
        case 3: return "STOP_EVENT";
        case 4: return "ROTATE_EVENT";
        case 5: return "INTVAR_EVENT";
        case 13: return "RAND_EVENT";
        case 14: return "USER_VAR_EVENT";
        case 15: return "FORMAT_DESCRIPTION_EVENT";
        case 16: return "XID_EVENT";
        case 17: return "BEGIN_LOAD_QUERY_EVENT";
        case 18: return "EXECUTE_LOAD_QUERY_EVENT";
        case 19: return "TABLE_MAP_EVENT";
        case 23: return "WRITE_ROWS_EVENT_V1";
        case 24: return "UPDATE_ROWS_EVENT_V1";
        case 25: return "DELETE_ROWS_EVENT_V1";
        case 26: return "INCIDENT_EVENT";
        case 27: return "HEARTBEAT_LOG_EVENT";
        case 28: return "IGNORABLE_LOG_EVENT";
        case 29: return "ROWS_QUERY_LOG_EVENT";
        case 30: return "WRITE_ROWS_EVENT";
        case 31: return "UPDATE_ROWS_EVENT";
        case 32: return "DELETE_ROWS_EVENT";
        case 33: return "GTID_LOG_EVENT";
        case 34: return "ANONYMOUS_GTID_LOG_EVENT";
        case 35: return "PREVIOUS_GTIDS_LOG_EVENT";
        case 36: return "TRANSACTION_CONTEXT_EVENT";
        case 37: return "VIEW_CHANGE_EVENT";
        case 38: return "XA_PREPARE_LOG_EVENT";
        case 39: return "PARTIAL_UPDATE_ROWS_EVENT";
        case 40: return "TRANSACTION_PAYLOAD_EVENT";
        case 41: return "HEARTBEAT_LOG_EVENT_V2";
        case 42: return "GTID_TAGGED_LOG_EVENT";
        case 160: return "ANNOTATE_ROWS_EVENT";
        case 161: return "BINLOG_CHECKPOINT_EVENT";
        case 162: return "MARIADB_GTID_EVENT";
        case 163: return "MARIADB_GTID_LIST_EVENT";
        case 164: return "START_ENCRYPTION_EVENT";
        case 165: return "QUERY_COMPRESSED_EVENT";
        case 166: return "WRITE_ROWS_COMPRESSED_EVENT_V1";
        case 167: return "UPDATE_ROWS_COMPRESSED_EVENT_V1";
        case 168: return "DELETE_ROWS_COMPRESSED_EVENT_V1";
        case 169: return "WRITE_ROWS_COMPRESSED_EVENT";
        case 170: return "UPDATE_ROWS_COMPRESSED_EVENT";
        case 171: return "DELETE_ROWS_COMPRESSED_EVENT";
        case 172: return "PARTIAL_ROW_DATA_EVENT";
        default: return "event of an unknown type";
    }
}

EventHeader EventParser::parseHeader(std::string_view data)
{
    PayloadReader in(data);
    EventHeader header;
    header.timestamp = in.readUInt32();
    header.type = in.readUInt8();
    header.server_id = in.readUInt32();
    header.event_size = in.readUInt32();
    header.next_position = in.readUInt32();
    header.flags = in.readUInt16();
    return header;
}

Event EventParser::parse(std::string_view data)
{
    return parseImpl(data, checksum_algorithm == ChecksumAlgorithm::CRC32);
}

Event EventParser::parseEmbedded(std::string_view data)
{
    return parseImpl(data, false);
}

size_t EventParser::getPostHeaderLength(UInt8 type) const
{
    if (type == 0 || type > post_header_lengths.size())
        return 0;
    return post_header_lengths[type - 1];
}

Event EventParser::parseImpl(std::string_view data, bool has_checksum)
{
    Event event;
    event.header = parseHeader(data);

    if (event.header.event_size != data.size())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The size of a {} in its header ({}) differs from the size of the data received ({})",
            getEventTypeName(event.header.type), event.header.event_size, data.size());

    const auto type = static_cast<EventType>(event.header.type);

    /// The format description event tells about the checksums itself, and it always has one.
    if (type == EventType::FormatDescription)
    {
        event.body = parseFormatDescription(data);
        return event;
    }

    if (has_checksum)
    {
        if (data.size() < EventHeader::size + checksum_size)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "A {} of {} bytes is too short to have a checksum", getEventTypeName(event.header.type), data.size());

        PayloadReader checksum_reader(data.substr(data.size() - checksum_size));
        const UInt32 expected = checksum_reader.readUInt32();
        data.remove_suffix(checksum_size);
        const UInt32 calculated = calculateChecksum(data);
        if (expected != calculated)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Checksum mismatch in a {}: the event has {}, calculated {}", getEventTypeName(event.header.type), expected, calculated);
    }

    std::string_view body = data.substr(EventHeader::size);

    /// The layout of most events depends on the format description event, which a server sends first.
    if (post_header_lengths.empty() && type != EventType::Rotate && type != EventType::Heartbeat && type != EventType::HeartbeatV2)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Received a {} before the format description event", getEventTypeName(event.header.type));

    /// An event of a type which is not interpreted here.
    if (!isInterpretedType(type))
    {
        checkEventCanBeIgnored(event.header);
        return event;
    }

    switch (type)
    {
        case EventType::Rotate:
            event.body = parseRotate(body);
            break;
        case EventType::Query:
            event.body = parseQuery(body, false);
            break;
        case EventType::ExecuteLoadQuery:
            /// The rows of the file are in the events before it, which are not needed: the statement is not executed,
            /// it only tells which table is changed.
            event.body = parseQuery(body, false, EventType::ExecuteLoadQuery);
            break;
        case EventType::MariaDBQueryCompressed:
            event.body = parseQuery(body, true);
            break;
        case EventType::Xid:
        {
            PayloadReader in(body);
            event.body = XidEvent{.xid = in.readUInt64()};
            break;
        }
        case EventType::GTID:
            event.body = parseGTID(body, false);
            break;
        case EventType::AnonymousGTID:
            event.body = parseGTID(body, true);
            break;
        case EventType::GTIDTagged:
            event.body = parseGTIDTagged(body);
            break;
        case EventType::MariaDBGTID:
            event.body = parseMariaDBGTID(body);
            break;
        case EventType::PreviousGTIDs:
            event.body = PreviousGTIDsEvent{.gtid_set = GTIDSet::decode(body)};
            break;
        case EventType::TableMap:
            event.body = parseTableMap(body);
            break;
        case EventType::WriteRowsV1:
        case EventType::UpdateRowsV1:
        case EventType::DeleteRowsV1:
        case EventType::WriteRows:
        case EventType::UpdateRows:
        case EventType::DeleteRows:
        case EventType::PartialUpdateRows:
        case EventType::MariaDBWriteRowsCompressedV1:
        case EventType::MariaDBUpdateRowsCompressedV1:
        case EventType::MariaDBDeleteRowsCompressedV1:
            event.body = parseRows(body, event.header.type);
            break;
        case EventType::XAPrepare:
            event.body = parseXAPrepare(body);
            break;
        case EventType::TransactionPayload:
            event.body = parseTransactionPayload(body);
            break;
        case EventType::Heartbeat:
        case EventType::HeartbeatV2:
            event.body = HeartbeatEvent{};
            break;
        case EventType::Incident:
        {
            PayloadReader in(body);
            in.skip(2);
            IncidentEvent incident;
            if (!in.eof())
                incident.message = String(in.readBytes(std::min<size_t>(in.readUInt8(), in.available())));
            event.body = std::move(incident);
            break;
        }
        case EventType::Stop:
            event.body = StopEvent{};
            break;
        case EventType::MariaDBPartialRowData:
        {
            /// The number of the parts, the number of this one, the flags; the first part has the size of the whole event.
            PayloadReader in(body);
            PartialRowsEvent partial;
            partial.total_fragments = in.readUInt32();
            partial.sequence_number = in.readUInt32();
            const UInt8 flags = in.readUInt8();
            constexpr UInt8 flag_original_event_size = 1;
            if (flags & flag_original_event_size)
                partial.original_event_size = in.readUInt64();
            partial.data = in.readRest();
            event.body = partial;
            break;
        }
        case EventType::Unknown:
        case EventType::FormatDescription:
            break;
    }

    return event;
}

bool EventParser::isInterpretedType(EventType type)
{
    switch (type)
    {
        case EventType::Query:
        case EventType::Stop:
        case EventType::Rotate:
        case EventType::FormatDescription:
        case EventType::Xid:
        case EventType::ExecuteLoadQuery:
        case EventType::TableMap:
        case EventType::WriteRowsV1:
        case EventType::UpdateRowsV1:
        case EventType::DeleteRowsV1:
        case EventType::Incident:
        case EventType::Heartbeat:
        case EventType::WriteRows:
        case EventType::UpdateRows:
        case EventType::DeleteRows:
        case EventType::GTID:
        case EventType::AnonymousGTID:
        case EventType::PreviousGTIDs:
        case EventType::XAPrepare:
        case EventType::PartialUpdateRows:
        case EventType::TransactionPayload:
        case EventType::HeartbeatV2:
        case EventType::GTIDTagged:
        case EventType::MariaDBGTID:
        case EventType::MariaDBQueryCompressed:
        case EventType::MariaDBWriteRowsCompressedV1:
        case EventType::MariaDBUpdateRowsCompressedV1:
        case EventType::MariaDBDeleteRowsCompressedV1:
        case EventType::MariaDBPartialRowData:
            return true;
        case EventType::Unknown:
            return false;
    }
    /// The number of the type is not one of the above.
    return false;
}

void EventParser::checkEventCanBeIgnored(const EventHeader & header)
{
    /// The events which have nothing about the rows and the structure of the tables: the values for the statements which
    /// are written as statements and the content of the files of `LOAD DATA` (such statements are not executed here),
    /// the text of the statements of the rows events, the events of the group replication, the lists of the positions
    /// of MariaDB. The types between them were used by the versions which are not supported.
    static constexpr UInt8 ignored_types[] =
    {
        1, /// START_EVENT_V3
        5, /// INTVAR_EVENT
        6, 7, 8, 9, 10, 11, 12, /// The events of `LOAD DATA` of the old versions; APPEND_BLOCK_EVENT is still used.
        13, /// RAND_EVENT
        14, /// USER_VAR_EVENT
        17, /// BEGIN_LOAD_QUERY_EVENT
        28, /// IGNORABLE_LOG_EVENT
        29, /// ROWS_QUERY_LOG_EVENT
        36, /// TRANSACTION_CONTEXT_EVENT
        37, /// VIEW_CHANGE_EVENT
        160, /// ANNOTATE_ROWS_EVENT
        161, /// BINLOG_CHECKPOINT_EVENT
        163, /// GTID_LIST_EVENT
    };

    if (std::ranges::find(ignored_types, header.type) != std::end(ignored_types))
        return;

    /// A server marks the events which a reader may skip when it does not know them.
    constexpr UInt16 flag_ignorable = 0x80;
    if (header.flags & flag_ignorable)
        return;

    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
        "The binary log has an event of the type {} ({}), which is not known and which the server does not mark as one "
        "that can be skipped: what it changes is not known, so the replication cannot go on",
        static_cast<UInt32>(header.type), getEventTypeName(header.type));
}

Event EventParser::parseReassembledRows(std::string_view data)
{
    Event event;
    event.header = parseHeader(data);

    const auto type = static_cast<EventType>(event.header.type);
    if (type != EventType::WriteRowsV1 && type != EventType::UpdateRowsV1 && type != EventType::DeleteRowsV1
        && type != EventType::WriteRows && type != EventType::UpdateRows && type != EventType::DeleteRows)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The parts of a rows event make an event of the type {} ({}), which is not a rows event",
            static_cast<UInt32>(event.header.type), getEventTypeName(event.header.type));

    /// The header has the size of the event as it was before it was divided: with a checksum, if the server writes them.
    if (event.header.event_size != data.size() && event.header.event_size != data.size() + checksum_size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The size of a rows event which is put together from its parts ({}) differs from the size in its header ({})",
            data.size(), event.header.event_size);

    event.body = parseRows(data.substr(EventHeader::size), event.header.type);
    return event;
}

FormatDescriptionEvent EventParser::parseFormatDescription(std::string_view event_data)
{
    PayloadReader in(event_data.substr(EventHeader::size));

    FormatDescriptionEvent res;
    res.binlog_version = in.readUInt16();
    if (res.binlog_version != 4)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Unsupported version {} of the format of the binary log: only version 4 (MySQL 5.0 and newer) is supported", res.binlog_version);

    std::string_view server_version = in.readBytes(50);
    res.server_version = String(server_version.substr(0, server_version.find('\0')));
    in.skip(4); /// The time of the creation of the file.

    const UInt8 header_length = in.readUInt8();
    if (header_length != EventHeader::size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Unsupported length {} of the header of the events of the binary log", static_cast<UInt32>(header_length));

    std::string_view rest = in.readRest();
    if (isChecksumAware(res.server_version))
    {
        /// The lengths are followed by the algorithm and by the checksum of this event, which is present with any algorithm.
        if (rest.size() < 1 + checksum_size)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "The format description event is too short");

        const UInt8 algorithm = static_cast<UInt8>(rest[rest.size() - checksum_size - 1]);
        if (algorithm == static_cast<UInt8>(ChecksumAlgorithm::CRC32))
        {
            PayloadReader checksum_reader(event_data.substr(event_data.size() - checksum_size));
            const UInt32 expected = checksum_reader.readUInt32();
            const UInt32 calculated = calculateChecksum(event_data.substr(0, event_data.size() - checksum_size));
            if (expected != calculated)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "Checksum mismatch in the format description event: the event has {}, calculated {}", expected, calculated);
            res.checksum_algorithm = ChecksumAlgorithm::CRC32;
        }
        else if (algorithm == static_cast<UInt8>(ChecksumAlgorithm::None))
        {
            res.checksum_algorithm = ChecksumAlgorithm::None;
        }
        else
        {
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Unknown algorithm {} of the checksums of the binary log", static_cast<UInt32>(algorithm));
        }

        rest.remove_suffix(1 + checksum_size);
    }

    res.post_header_lengths.assign(rest.begin(), rest.end());

    checksum_algorithm = res.checksum_algorithm;
    post_header_lengths = res.post_header_lengths;
    return res;
}

RotateEvent EventParser::parseRotate(std::string_view body) const
{
    PayloadReader in(body);
    RotateEvent res;
    res.position = in.readUInt64();
    res.next_file = String(in.readRest());
    return res;
}

QueryEvent EventParser::parseQuery(std::string_view body, bool compressed, EventType type) const
{
    PayloadReader in(body);
    QueryEvent res;

    in.skip(4); /// The identifier of the session.
    in.skip(4); /// The duration of the statement.
    const size_t schema_length = in.readUInt8();
    res.error_code = in.readUInt16();
    const size_t status_variables_length = in.readUInt16();

    /// The fixed part can be longer in a newer version, and it is longer in the event of `LOAD DATA`.
    const size_t post_header_length = getPostHeaderLength(static_cast<UInt8>(type));
    if (post_header_length > 13)
        in.skip(post_header_length - 13);

    /// The status variables have no lengths, so that an unknown one cannot be passed over, and the ones after it
    /// (which can change how a statement is applied, such as the time zone) cannot be read: such an event is refused.
    PayloadReader variables(in.readBytes(status_variables_length));
    while (!variables.eof())
    {
        const UInt8 code = variables.readUInt8();
        switch (code)
        {
            case 0: /// Q_FLAGS2_CODE
                variables.skip(4);
                break;
            case 1: /// Q_SQL_MODE_CODE
                res.sql_mode = variables.readUInt64();
                break;
            case 2: /// Q_CATALOG_CODE: a length, a string and a zero byte.
                variables.skip(static_cast<size_t>(variables.readUInt8()) + 1);
                break;
            case 3: /// Q_AUTO_INCREMENT
                variables.skip(4);
                break;
            case 4: /// Q_CHARSET_CODE: the collations of the client, of the connection and of the server.
                res.client_charset = variables.readUInt16();
                variables.skip(2);
                res.server_collation = variables.readUInt16();
                break;
            case 5: /// Q_TIME_ZONE_CODE
                res.time_zone = String(variables.readBytes(variables.readUInt8()));
                break;
            case 6: /// Q_CATALOG_NZ_CODE
                variables.skip(variables.readUInt8());
                break;
            case 7: /// Q_LC_TIME_NAMES_CODE
            case 8: /// Q_CHARSET_DATABASE_CODE
                variables.skip(2);
                break;
            case 9: /// Q_TABLE_MAP_FOR_UPDATE_CODE
                variables.skip(8);
                break;
            case 10: /// Q_MASTER_DATA_WRITTEN_CODE
                variables.skip(4);
                break;
            case 11: /// Q_INVOKER: the user and the host, each with its length.
                variables.skip(variables.readUInt8());
                variables.skip(variables.readUInt8());
                break;
            case 12: /// Q_UPDATED_DB_NAMES: the number of the names (254 if there are too many: then no names) and the names.
            {
                const size_t names = variables.readUInt8();
                if (names != 254)
                {
                    res.accessed_databases.emplace();
                    for (size_t i = 0; i < names; ++i)
                        res.accessed_databases->emplace_back(variables.readNullTerminated());
                }
                break;
            }
            case 13: /// Q_MICROSECONDS
            case 128: /// Q_HRNOW of MariaDB: the same.
                res.microseconds = static_cast<UInt32>(variables.readUInt(3));
                break;
            case 16: /// Q_EXPLICIT_DEFAULTS_FOR_TIMESTAMP
                res.explicit_defaults_for_timestamp = variables.readUInt8() != 0;
                break;
            case 17: /// Q_DDL_LOGGED_WITH_XID
                variables.skip(8);
                break;
            case 18: /// Q_DEFAULT_COLLATION_FOR_UTF8MB4
                variables.skip(2);
                break;
            case 19: /// Q_SQL_REQUIRE_PRIMARY_KEY
            case 20: /// Q_DEFAULT_TABLE_ENCRYPTION
                variables.skip(1);
                break;
            case 129: /// Q_XID of MariaDB
                variables.skip(8);
                break;
            case 130: /// Q_GTID_FLAGS3 of MariaDB: the flags, and the number of the `ALTER` statement for the flags
                      /// `FL_COMMIT_ALTER_E1` (4) and `FL_ROLLBACK_ALTER_E1` (8).
            {
                const UInt8 flags = variables.readUInt8();
                if (flags & (4 | 8))
                    variables.skip(8);
                break;
            }
            case 131: /// Q_CHARACTER_SET_COLLATIONS of MariaDB: the number of the pairs and the pairs of two collations.
                variables.skip(static_cast<size_t>(variables.readUInt8()) * 4);
                break;
            default:
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "A QUERY_EVENT has the status variable {}, which is not known: the event is of a newer format, "
                    "or it is damaged", static_cast<unsigned>(code));
        }
    }

    res.schema = String(in.readBytes(schema_length));
    in.skip(1);

    if (compressed)
    {
        res.query_holder = decompressMariaDB(in.readRest());
        res.query = *res.query_holder;
    }
    else
    {
        res.query = in.readRest();
    }

    return res;
}

GTIDEvent EventParser::parseGTID(std::string_view body, bool anonymous) const
{
    GTIDEvent res;
    if (anonymous)
        return res;

    PayloadReader in(body);
    in.skip(1); /// Flags.

    GTID gtid;
    std::string_view uuid = in.readBytes(gtid.source.uuid.size());
    memcpy(gtid.source.uuid.data(), uuid.data(), uuid.size());
    gtid.number = in.readUInt64();
    res.gtid = std::move(gtid);
    return res;
}

GTIDEvent EventParser::parseGTIDTagged(std::string_view body) const
{
    /// The event is written with the serialization library of MySQL: the version of the format, the size of the message,
    /// the last field which a reader must know, and the fields, each one preceded by its number.
    /// The fields are in the order of their numbers, the ones which are needed here are the first four:
    /// the flags, the UUID, the number of the transaction and the tag.
    PayloadReader in(body);

    /// The only version of the format of the serialization which exists (MySQL 8.4 and 9.7 write it).
    const UInt64 format_version = in.readSerializedUInt();
    if (format_version != 1)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Unknown version {} of the format of a GTID_TAGGED_LOG_EVENT", format_version);

    /// The message is the whole body of the event (MySQL 8.4 and 9.7): the fields are read up to the end of it,
    /// and a message which tells another size is not the one which is read.
    const UInt64 message_size = in.readSerializedUInt();
    if (message_size != body.size())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The size of the message of a GTID_TAGGED_LOG_EVENT ({}) is not the size of the body of the event ({})",
            message_size, body.size());

    /// The number of the last field which a reader must know, plus one; zero if there is no such field.
    /// MySQL 8.4 and 9.7 write zero: a reader may skip every field of theirs.
    /// The fields which are known here are the twelve ones of these versions. The first four tell which transaction
    /// it is; the other ones (the logical timestamps, the times of the commit, the length of the transaction,
    /// the versions of the servers, the ticket of the group commit) do not, and they are read only to check them.
    /// An event which requires a field after them is of a format which is not known: what it means is not known.
    constexpr UInt64 known_fields = 12;
    const UInt64 required_fields = in.readSerializedUInt();
    if (required_fields > known_fields)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A GTID_TAGGED_LOG_EVENT requires its reader to know the field {}, and the fields up to {} are known: "
            "the event is of a newer format",
            required_fields - 1, known_fields - 1);

    GTID gtid;
    bool has_uuid = false;
    bool has_number = false;
    std::optional<UInt64> previous_field;

    /// The message is read up to its end, with every field of it: bytes which are damaged before the end
    /// (a length of the tag, for one) leave something else than the fields in the rest of it, and an event
    /// which is read only up to the tag would give another transaction without a sign.
    while (!in.eof())
    {
        const UInt64 field = in.readSerializedUInt();

        /// The fields are written in the order of their numbers, each one once (the ones which have
        /// the default values are not written).
        if (previous_field && field <= *previous_field)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "The fields of a GTID_TAGGED_LOG_EVENT are not in the order of their numbers: the field {} is after the field {}",
                field, *previous_field);
        previous_field = field;

        if (field == 0)
        {
            in.readSerializedUInt();
        }
        else if (field == 1)
        {
            /// An array of bytes is written as an array of integers.
            for (auto & byte : gtid.source.uuid)
            {
                const UInt64 value = in.readSerializedUInt();
                if (value > 0xFF)
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid UUID in a GTID_TAGGED_LOG_EVENT");
                byte = static_cast<UInt8>(value);
            }
            has_uuid = true;
        }
        else if (field == 2)
        {
            const Int64 number = in.readSerializedInt();
            if (number <= 0)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid transaction number {} in a GTID_TAGGED_LOG_EVENT", number);
            gtid.number = static_cast<UInt64>(number);
            has_number = true;
        }
        else if (field == 3)
        {
            const UInt64 length = in.readSerializedUInt();
            /// An empty tag is not written: a GTID without a tag is the default value of the field.
            if (length == 0)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Empty tag in a GTID_TAGGED_LOG_EVENT");
            if (length > 32)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Too long tag ({} bytes) in a GTID_TAGGED_LOG_EVENT", length);
            /// A tag is in lower case everywhere here, as the server keeps it.
            gtid.source.tag = Poco::toLower(String(in.readBytes(length)));

            /// A tag is letters, digits and underscores, and it does not begin with a digit.
            for (size_t i = 0; i < gtid.source.tag.size(); ++i)
            {
                const char c = gtid.source.tag[i];
                if (c != '_' && !isAlphaASCII(c) && !(i > 0 && isNumericASCII(c)))
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid tag in a GTID_TAGGED_LOG_EVENT");
            }
        }
        else if (field < known_fields)
        {
            /// An integer.
            in.readSerializedUInt();
        }
        else
        {
            /// The format does not tell the sizes of the fields: a field which is not known cannot be passed over,
            /// and what is after it cannot be checked.
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "A GTID_TAGGED_LOG_EVENT has the field {}, and the fields up to {} are known: the event is of a newer format, "
                "or it is damaged", field, known_fields - 1);
        }
    }

    if (!has_uuid || !has_number)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "A GTID_TAGGED_LOG_EVENT has no identifier of the transaction");

    GTIDEvent res;
    res.gtid = std::move(gtid);
    return res;
}

GTIDEvent EventParser::parseMariaDBGTID(std::string_view body) const
{
    PayloadReader in(body);
    GTIDEvent res;
    res.is_mariadb = true;
    res.mariadb_sequence_number = in.readUInt64();
    res.mariadb_domain_id = in.readUInt32();
    const UInt8 flags = in.readUInt8();
    res.mariadb_standalone = flags & 1;

    /// The identifier of the group commit, then the identifier of the XA transaction which is prepared or completed
    /// by the group (MariaDB 10.5 and newer): the format, the lengths of the two parts and the parts.
    constexpr UInt8 flag_group_commit_id = 2;
    constexpr UInt8 flag_prepared_xa = 64;
    constexpr UInt8 flag_completed_xa = 128;

    /// What the flags tell is there: an event which ends before it is a damaged one (the reader throws),
    /// not an event without an XA transaction.
    if (flags & flag_group_commit_id)
        in.skip(8);

    if (flags & (flag_prepared_xa | flag_completed_xa))
    {
        const UInt32 format_id = in.readUInt32();
        const size_t gtrid_length = in.readUInt8();
        const size_t bqual_length = in.readUInt8();
        const std::string_view gtrid = in.readBytes(gtrid_length);
        const std::string_view bqual = in.readBytes(bqual_length);
        if (flags & flag_prepared_xa)
            res.mariadb_prepared_xid = formatXID(gtrid, bqual, format_id);
    }

    return res;
}

TableMapEvent EventParser::parseTableMap(std::string_view body) const
{
    PayloadReader in(body);
    TableMapEvent res;

    const size_t post_header_length = getPostHeaderLength(static_cast<UInt8>(EventType::TableMap));
    res.table_id = in.readUInt(post_header_length == 6 ? 4 : 6);
    in.skip(2); /// Flags.

    res.schema = String(in.readBytes(in.readUInt8()));
    in.skip(1);
    res.table = String(in.readBytes(in.readUInt8()));
    in.skip(1);

    res.columns_data = in.readRest();
    return res;
}

void EventParser::parseTableMapColumns(TableMapEvent & res, bool is_mariadb)
{
    PayloadReader in(res.columns_data);

    const UInt64 columns = in.readLengthEncodedInt();
    if (columns > max_columns)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Too many columns ({}) in the table map event of the table {}.{}", columns, res.schema, res.table);

    std::string_view types = in.readBytes(columns);
    res.column_types.resize(columns);
    for (size_t i = 0; i < columns; ++i)
        res.column_types[i] = static_cast<ColumnType>(types[i]);

    PayloadReader metadata(in.readBytes(in.readLengthEncodedInt()));
    res.column_metadata.resize(columns);
    for (size_t i = 0; i < columns; ++i)
    {
        const ColumnType type = res.column_types[i];
        const size_t size = getMetadataSize(type);
        if (size == 0)
            continue;

        /// The two bytes of these types are a pair of values, the first one is kept in the high byte.
        if (type == ColumnType::String || type == ColumnType::Enum || type == ColumnType::Set || type == ColumnType::NewDecimal)
            res.column_metadata[i] = static_cast<UInt16>(metadata.readUIntBigEndian(2));
        else
            res.column_metadata[i] = static_cast<UInt16>(metadata.readUInt(size));
    }

    res.column_nullable = readBitmap(in, columns);

    /// The optional metadata: a sequence of fields with a type and a length.
    res.geometry_has_collation = is_mariadb;
    size_t numeric_columns = 0;
    size_t character_columns = 0;
    size_t enum_and_set_columns = 0;
    size_t enum_columns = 0;
    size_t set_columns = 0;
    for (size_t i = 0; i < columns; ++i)
    {
        const ColumnType real_type = getRealType(res.column_types[i], res.column_metadata[i]);
        if (isNumericType(real_type))
            ++numeric_columns;
        else if (real_type == ColumnType::Enum)
            ++enum_columns;
        else if (real_type == ColumnType::Set)
            ++set_columns;
        else if (isCharacterType(real_type, res.geometry_has_collation))
            ++character_columns;
    }
    enum_and_set_columns = enum_columns + set_columns;

    auto read_collations = [&](PayloadReader & field, bool with_default, size_t count)
    {
        VectorWithMemoryTracking<UInt32> collations;
        if (with_default)
        {
            /// The collation of the most columns, then the pairs of the index of a column and of its collation for the rest.
            const UInt64 default_collation = field.readLengthEncodedInt();
            collations.assign(count, static_cast<UInt32>(default_collation));
            while (!field.eof())
            {
                const UInt64 index = field.readLengthEncodedInt();
                const UInt64 collation = field.readLengthEncodedInt();
                if (index >= count)
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid index of a column in the collations of the table map event");
                collations[index] = static_cast<UInt32>(collation);
            }
        }
        else
        {
            collations.reserve(count);
            while (!field.eof())
                collations.push_back(static_cast<UInt32>(field.readLengthEncodedInt()));
            if (collations.size() != count)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "The table map event has the collations of {} columns, while the table has {} such columns", collations.size(), count);
        }
        return collations;
    };

    auto read_value_lists = [](PayloadReader & field, size_t count)
    {
        VectorWithMemoryTracking<Strings> lists;
        lists.reserve(count);
        while (!field.eof())
        {
            const UInt64 values = field.readLengthEncodedInt();
            Strings list;
            for (UInt64 i = 0; i < values; ++i)
                list.emplace_back(field.readBytes(field.readLengthEncodedInt()));
            lists.push_back(std::move(list));
        }
        if (lists.size() != count)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "The table map event has the values of {} columns, while the table has {} such columns", lists.size(), count);
        return lists;
    };

    while (!in.eof())
    {
        const UInt8 field_type = in.readUInt8();
        PayloadReader field(in.readBytes(in.readLengthEncodedInt()));

        switch (field_type)
        {
            case 1: /// SIGNEDNESS
            {
                /// The flags are used only to check the structure of the table: if a server writes fewer of them
                /// than it is expected, the flags which are there are taken.
                const std::string_view flags = field.readRest();
                res.signedness = readBitmapMostSignificantFirst(flags, std::min(numeric_columns, flags.size() * 8));
                break;
            }
            case 2: /// DEFAULT_CHARSET
                res.column_collations = read_collations(field, true, character_columns);
                break;
            case 3: /// COLUMN_CHARSET
                res.column_collations = read_collations(field, false, character_columns);
                break;
            case 4: /// COLUMN_NAME
            {
                Strings names;
                while (!field.eof())
                    names.emplace_back(field.readBytes(field.readLengthEncodedInt()));
                if (names.size() != columns)
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                        "The table map event has the names of {} columns, while the table has {} columns", names.size(), columns);
                res.column_names = std::move(names);
                break;
            }
            case 5: /// SET_STR_VALUE
                res.set_values = read_value_lists(field, set_columns);
                break;
            case 6: /// ENUM_STR_VALUE
                res.enum_values = read_value_lists(field, enum_columns);
                break;
            case 8: /// SIMPLE_PRIMARY_KEY
            case 9: /// PRIMARY_KEY_WITH_PREFIX
            {
                VectorWithMemoryTracking<UInt32> key;
                while (!field.eof())
                {
                    const UInt64 index = field.readLengthEncodedInt();
                    if (index >= columns)
                        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid index of a column in the primary key of the table map event");
                    key.push_back(static_cast<UInt32>(index));
                    if (field_type == 9)
                        field.readLengthEncodedInt();
                }
                res.primary_key = std::move(key);
                break;
            }
            case 10: /// ENUM_AND_SET_DEFAULT_CHARSET
                res.enum_and_set_collations = read_collations(field, true, enum_and_set_columns);
                break;
            case 11: /// ENUM_AND_SET_COLUMN_CHARSET
                res.enum_and_set_collations = read_collations(field, false, enum_and_set_columns);
                break;
            default:
                /// The type of the geometry, the visibility of the columns and whatever a newer version adds.
                break;
        }
    }
}

RowsEvent EventParser::parseRows(std::string_view body, UInt8 type) const
{
    PayloadReader in(body);
    RowsEvent res;

    bool compressed = false;
    switch (static_cast<EventType>(type))
    {
        case EventType::WriteRowsV1:
        case EventType::WriteRows:
            res.kind = RowsEvent::Kind::Write;
            break;
        case EventType::UpdateRowsV1:
        case EventType::UpdateRows:
            res.kind = RowsEvent::Kind::Update;
            break;
        case EventType::PartialUpdateRows:
            res.kind = RowsEvent::Kind::Update;
            res.partial_json = true;
            break;
        case EventType::DeleteRowsV1:
        case EventType::DeleteRows:
            res.kind = RowsEvent::Kind::Delete;
            break;
        case EventType::MariaDBWriteRowsCompressedV1:
            res.kind = RowsEvent::Kind::Write;
            compressed = true;
            break;
        case EventType::MariaDBUpdateRowsCompressedV1:
            res.kind = RowsEvent::Kind::Update;
            compressed = true;
            break;
        case EventType::MariaDBDeleteRowsCompressedV1:
            res.kind = RowsEvent::Kind::Delete;
            compressed = true;
            break;
        default:
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "{} is not an event with rows", getEventTypeName(type));
    }

    /// The fixed part is the identifier of the table (6 bytes, 4 in ancient versions), the flags,
    /// and in the second version of the events the length of the variable part of the header.
    const size_t post_header_length = getPostHeaderLength(type);
    res.table_id = in.readUInt(post_header_length == 6 ? 4 : 6);
    const UInt16 flags = in.readUInt16();
    res.end_of_statement = flags & 1;

    if (post_header_length == 10)
    {
        const size_t variable_header_length = in.readUInt16();
        if (variable_header_length < 2)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid length of the header of a {}", getEventTypeName(type));
        in.skip(variable_header_length - 2);
    }

    res.column_count = in.readLengthEncodedInt();
    if (res.column_count > max_columns)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Too many columns ({}) in a {}", res.column_count, getEventTypeName(type));

    res.columns_present = readBitmap(in, res.column_count);
    if (res.kind == RowsEvent::Kind::Update)
        res.columns_present_after = readBitmap(in, res.column_count);

    if (compressed)
    {
        res.rows_holder = decompressMariaDB(in.readRest());
        res.rows = *res.rows_holder;
    }
    else
    {
        res.rows = in.readRest();
    }

    return res;
}

XAPrepareEvent EventParser::parseXAPrepare(std::string_view body) const
{
    PayloadReader in(body);
    XAPrepareEvent res;
    res.one_phase = in.readUInt8() != 0;
    const UInt32 format_id = in.readUInt32();
    const UInt32 gtrid_length = in.readUInt32();
    const UInt32 bqual_length = in.readUInt32();
    std::string_view gtrid = in.readBytes(gtrid_length);
    std::string_view bqual = in.readBytes(bqual_length);

    res.xid = formatXID(gtrid, bqual, format_id);
    return res;
}

TransactionPayloadEvent EventParser::parseTransactionPayload(std::string_view body) const
{
    PayloadReader in(body);
    TransactionPayloadEvent res;

    std::optional<UInt64> payload_size;
    while (true)
    {
        const UInt64 field_type = in.readLengthEncodedInt();
        if (field_type == 0) /// The end of the header.
            break;

        PayloadReader field(in.readBytes(in.readLengthEncodedInt()));
        switch (field_type)
        {
            case 1:
                payload_size = field.readLengthEncodedInt();
                break;
            case 2:
            {
                const UInt64 compression = field.readLengthEncodedInt();
                if (compression != static_cast<UInt64>(TransactionPayloadEvent::Compression::ZSTD)
                    && compression != static_cast<UInt64>(TransactionPayloadEvent::Compression::None))
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                        "Unknown compression {} of a TRANSACTION_PAYLOAD_EVENT", compression);
                res.compression = static_cast<TransactionPayloadEvent::Compression>(compression);
                break;
            }
            case 3:
                res.uncompressed_size = field.readLengthEncodedInt();
                break;
            default:
                break;
        }
    }

    if (!payload_size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "A TRANSACTION_PAYLOAD_EVENT has no size of the payload");

    /// The payload is the rest of the event (MySQL 8.0, 8.4, 9.7): what has another size is not what its header tells about.
    if (*payload_size != in.available())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The size of the payload of a TRANSACTION_PAYLOAD_EVENT ({}) is not the size of the rest of the event ({})",
            *payload_size, in.available());

    res.payload = in.readBytes(*payload_size);
    return res;
}


struct TransactionPayloadReader::Decompressor
{
    ZSTD_DStream * stream = nullptr;
    ZSTD_inBuffer input{};
    bool finished = false;

    Decompressor()
        : stream(ZSTD_createDStream())
    {
        if (!stream)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Cannot create a decompressor for a TRANSACTION_PAYLOAD_EVENT");
    }

    ~Decompressor() { ZSTD_freeDStream(stream); }
};

TransactionPayloadReader::TransactionPayloadReader(const TransactionPayloadEvent & event)
    : input(event.payload)
    , declared_size(event.uncompressed_size)
{
    if (event.compression == TransactionPayloadEvent::Compression::ZSTD)
    {
        decompressor = std::make_unique<Decompressor>();
        decompressor->input = ZSTD_inBuffer{.src = input.data(), .size = input.size(), .pos = 0};
    }
}

TransactionPayloadReader::~TransactionPayloadReader() = default;

size_t TransactionPayloadReader::makeAvailable(size_t size)
{
    /// The payload is not compressed: `buffer` is not used, the events are returned from `input`.
    if (!decompressor)
        return std::min(size, input.size() - buffer_pos);

    if (buffer.size() - buffer_pos >= size)
        return size;

    /// Drop what was returned already.
    buffer.erase(0, buffer_pos);
    buffer_pos = 0;

    /// `size` is what an event of the payload tells about itself, and it can be anything up to 4 GiB,
    /// so the memory is not allocated by it: the buffer grows as the data is decompressed.
    const size_t chunk = ZSTD_DStreamOutSize();
    while (buffer.size() < size && !decompressor->finished)
    {
        const size_t old_size = buffer.size();
        buffer.resize(old_size + chunk);

        ZSTD_outBuffer output{.dst = buffer.data() + old_size, .size = chunk, .pos = 0};
        const size_t code = ZSTD_decompressStream(decompressor->stream, &output, &decompressor->input);
        if (ZSTD_isError(code))
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Cannot decompress a TRANSACTION_PAYLOAD_EVENT: {}", ZSTD_getErrorName(code));

        buffer.resize(old_size + output.pos);

        /// Nothing more can be produced: the input is consumed and the decoder has flushed everything.
        /// The decoder tells whether it is at the end of a frame: if it is not, a part of the data is missing.
        if (decompressor->input.pos == decompressor->input.size && output.pos < chunk)
        {
            if (code != 0)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "The compressed data of a TRANSACTION_PAYLOAD_EVENT is truncated");
            decompressor->finished = true;
        }
    }

    return std::min(size, buffer.size());
}

std::string_view TransactionPayloadReader::next()
{
    auto throw_wrong_size = [&](UInt64 actual_size)
    {
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A TRANSACTION_PAYLOAD_EVENT has {}{} bytes of events instead of {}",
            actual_size > *declared_size ? "more than " : "", std::min(actual_size, *declared_size), *declared_size);
    };

    const size_t header_size = makeAvailable(EventHeader::size);
    if (header_size == 0)
    {
        /// The end. If there were events, the size was checked before the last one of them was returned.
        if (declared_size && returned_size != *declared_size)
            throw_wrong_size(returned_size);
        return {};
    }
    if (header_size < EventHeader::size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "An event in a TRANSACTION_PAYLOAD_EVENT is truncated");

    const EventHeader header = EventParser::parseHeader(decompressor ? std::string_view(buffer).substr(buffer_pos) : input.substr(buffer_pos));
    if (header.event_size < EventHeader::size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid size {} of an event in a TRANSACTION_PAYLOAD_EVENT", header.event_size);

    const UInt64 size_with_event = returned_size + header.event_size;
    if (declared_size && size_with_event > *declared_size)
        throw_wrong_size(size_with_event);

    /// One byte more than the event, to know if it is the last one.
    const size_t available = makeAvailable(static_cast<size_t>(header.event_size) + 1);
    if (available < header.event_size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "An event in a TRANSACTION_PAYLOAD_EVENT is truncated");
    if (available == header.event_size && declared_size && size_with_event != *declared_size)
        throw_wrong_size(size_with_event);
    /// More data follows the event which reaches the declared size: it is not returned (it is usually the commit).
    if (available > header.event_size && declared_size && size_with_event == *declared_size)
        throw_wrong_size(size_with_event + 1);

    std::string_view res = (decompressor ? std::string_view(buffer).substr(buffer_pos) : input.substr(buffer_pos)).substr(0, header.event_size);
    buffer_pos += header.event_size;
    returned_size = size_with_event;
    return res;
}

}

}
