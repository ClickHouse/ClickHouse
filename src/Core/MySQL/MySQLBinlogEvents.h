#pragma once

#include <memory>
#include <optional>
#include <string_view>
#include <variant>

#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/MySQL/MySQLGTIDSet.h>
#include <Core/Types.h>

namespace DB::MySQLReplication
{

/// The types of the events of the binary log which are produced by the supported versions of MySQL and MariaDB.
/// The events which are not listed carry no information for a replica which reads the changes of the rows.
enum class EventType : UInt8
{
    Unknown = 0,
    Query = 2,
    Stop = 3,
    Rotate = 4,
    FormatDescription = 15,
    Xid = 16,
    /// `LOAD DATA` which is written as a statement: a query event with the place of the name of the file in it.
    ExecuteLoadQuery = 18,
    TableMap = 19,
    WriteRowsV1 = 23,
    UpdateRowsV1 = 24,
    DeleteRowsV1 = 25,
    Incident = 26,
    Heartbeat = 27,
    WriteRows = 30,
    UpdateRows = 31,
    DeleteRows = 32,
    GTID = 33,
    AnonymousGTID = 34,
    PreviousGTIDs = 35,
    XAPrepare = 38,
    PartialUpdateRows = 39,
    TransactionPayload = 40,
    HeartbeatV2 = 41,
    GTIDTagged = 42,

    MariaDBGTID = 162,
    MariaDBQueryCompressed = 165,
    MariaDBWriteRowsCompressedV1 = 166,
    MariaDBUpdateRowsCompressedV1 = 167,
    MariaDBDeleteRowsCompressedV1 = 168,
    /// A part of a rows event which is larger than `binlog_row_event_fragment_threshold` (MariaDB 12.3 and newer).
    MariaDBPartialRowData = 172,
};

/// The types of the columns as they are written in the table map event (`enum_field_types` of MySQL).
enum class ColumnType : UInt8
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
    TypedArray = 20,
    Vector = 242,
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

enum class ChecksumAlgorithm : UInt8
{
    None = 0,
    CRC32 = 1,
};

struct EventHeader
{
    static constexpr size_t size = 19;

    /// Seconds since the epoch, when the statement began on the server where it was executed first.
    UInt32 timestamp = 0;
    UInt8 type = 0;
    UInt32 server_id = 0;
    UInt32 event_size = 0;
    /// The position of the next event in the binary log file, modulo 2^32. Zero in the events which are not in the file.
    UInt32 next_position = 0;
    UInt16 flags = 0;

    /// The event was generated for this connection and is not in the binary log file (`LOG_EVENT_ARTIFICIAL_F`).
    [[nodiscard]] bool isArtificial() const { return flags & 0x20; }
};

struct FormatDescriptionEvent
{
    UInt16 binlog_version = 0;
    String server_version;
    /// The lengths of the fixed parts of the events, by the type of the event minus one.
    VectorWithMemoryTracking<UInt8> post_header_lengths;
    ChecksumAlgorithm checksum_algorithm = ChecksumAlgorithm::None;
};

struct RotateEvent
{
    String next_file;
    UInt64 position = 0;
};

struct QueryEvent
{
    String schema;
    /// As it was sent by the client, in the character set `client_charset`.
    std::string_view query;
    UInt16 error_code = 0;
    /// The identifier of the collation of `character_set_client` of the session, 0 if it is not in the event.
    UInt16 client_charset = 0;
    /// The identifier of `collation_server` of the session, 0 if it is not in the event:
    /// a database which is created without a character set gets the one of this collation.
    UInt16 server_collation = 0;
    UInt64 sql_mode = 0;
    /// The time zone of the session as MySQL names it (`SYSTEM`, `+03:00`, `Europe/Berlin`): it is in the event
    /// if the statement depends on it. Empty otherwise.
    String time_zone;
    /// The fraction of the second of the time of the statement, in microseconds: it is in the event
    /// if the statement uses the time with a fraction (`CURRENT_TIMESTAMP(6)`).
    std::optional<UInt32> microseconds;
    /// `explicit_defaults_for_timestamp` of the session: MySQL 8.0 writes it for the statements which define
    /// `TIMESTAMP` columns. Without it (`OFF`) such a column is not nullable and has the time of the statement
    /// or a zero time as its default value, although the statement does not say so.
    std::optional<bool> explicit_defaults_for_timestamp;
    /// The databases whose tables the statement has used: read or changed, also by the triggers of the tables
    /// and by the stored functions which it has called. MySQL tells it; MariaDB does not, and MySQL does not
    /// if there are too many of them.
    std::optional<Strings> accessed_databases;

    /// Set if `query` does not refer to the buffer of the event (the compressed events of MariaDB).
    std::shared_ptr<const StringWithMemoryTracking> query_holder;
};

/// A part of a rows event of MariaDB: the parts follow each other, and together they are the rows event
/// with its header and without a checksum.
struct PartialRowsEvent
{
    UInt32 total_fragments = 0;
    /// From one.
    UInt32 sequence_number = 0;
    /// The size of the whole rows event: the first part has it.
    std::optional<UInt64> original_event_size;
    std::string_view data;
};

struct XidEvent
{
    UInt64 xid = 0;
};

/// The beginning of a transaction, or of a statement outside of a transaction.
struct GTIDEvent
{
    /// Not set for the anonymous transactions of a server without GTIDs and for the events of MariaDB.
    std::optional<GTID> gtid;

    /// MariaDB: the identifier of the transaction in its own format.
    bool is_mariadb = false;
    UInt32 mariadb_domain_id = 0;
    UInt64 mariadb_sequence_number = 0;
    /// MariaDB: the group is a single statement without `BEGIN` and `COMMIT`.
    bool mariadb_standalone = false;
    /// MariaDB: the group is an XA transaction which ends with `XA PREPARE`, not with a commit: its identifier
    /// in the same form as in `XAPrepareEvent::xid`. MySQL begins such a group with an `XA START` statement instead.
    String mariadb_prepared_xid;
};

struct PreviousGTIDsEvent
{
    GTIDSet gtid_set;
};

struct TableMapEvent
{
    UInt64 table_id = 0;
    String schema;
    String table;

    /// The description of the columns as it is in the event. It is parsed by `EventParser::parseTableMapColumns`,
    /// which fills what follows: only for the tables which are of interest, so that a table which is not replicated
    /// cannot stop the replication with something in its columns which is not supported.
    std::string_view columns_data;

    VectorWithMemoryTracking<ColumnType> column_types;
    /// The parameters of the type, their meaning depends on the type: see `MySQLRowDecoder`.
    VectorWithMemoryTracking<UInt16> column_metadata;
    VectorWithMemoryTracking<bool> column_nullable;

    /// The optional metadata, which MySQL writes since 8.0.1 and MariaDB since 10.5.
    /// For each column of a numeric type, whether it is unsigned.
    std::optional<VectorWithMemoryTracking<bool>> signedness;
    /// For each column of a character type (not `ENUM` and `SET`), the identifier of its collation.
    std::optional<VectorWithMemoryTracking<UInt32>> column_collations;
    /// MariaDB writes a collation for the columns of the spatial types too, MySQL does not.
    bool geometry_has_collation = false;
    /// The same for the columns of the `ENUM` and `SET` types.
    std::optional<VectorWithMemoryTracking<UInt32>> enum_and_set_collations;
    /// The following are written only with `binlog_row_metadata = FULL`.
    std::optional<Strings> column_names;
    std::optional<VectorWithMemoryTracking<Strings>> enum_values;
    std::optional<VectorWithMemoryTracking<Strings>> set_values;
    /// The indexes of the columns of the primary key.
    std::optional<VectorWithMemoryTracking<UInt32>> primary_key;
};

struct RowsEvent
{
    enum class Kind : UInt8
    {
        Write,
        Update,
        Delete,
    };

    Kind kind = Kind::Write;
    UInt64 table_id = 0;
    /// The last event of a statement: the table maps are not valid after it.
    bool end_of_statement = false;
    /// The after image has only the changed parts of the `JSON` values (`binlog_row_value_options = PARTIAL_JSON`).
    bool partial_json = false;

    UInt64 column_count = 0;
    /// Which columns of the table are in the images of the rows: for `Write` and `Delete` only the first one is used;
    /// for `Update` the first is for the before image and the second is for the after image.
    VectorWithMemoryTracking<bool> columns_present;
    VectorWithMemoryTracking<bool> columns_present_after;

    /// The images of the rows, to be decoded with the table map.
    std::string_view rows;
    std::shared_ptr<const StringWithMemoryTracking> rows_holder;
};

/// The first phase of the commit of an XA transaction (or the whole commit, if it was done in one phase).
struct XAPrepareEvent
{
    bool one_phase = false;
    /// The identifier of the transaction in the form which is used in the `XA COMMIT` statement in the binary log,
    /// so that the two can be compared: X'gtrid',X'bqual',formatID.
    String xid;
};

/// A transaction which is written as one compressed event (`binlog_transaction_compression`).
struct TransactionPayloadEvent
{
    enum class Compression : UInt8
    {
        ZSTD = 0,
        None = 255,
    };

    Compression compression = Compression::None;
    /// The size of the events of the transaction, if the event tells it (MySQL always does).
    std::optional<UInt64> uncompressed_size;
    /// The events of the transaction, possibly compressed. See `TransactionPayloadReader`.
    std::string_view payload;
};

struct HeartbeatEvent
{
};

/// The server tells that some events were lost and the replica is not consistent anymore.
struct IncidentEvent
{
    String message;
};

struct StopEvent
{
};

/// An event which is of no interest.
struct IgnoredEvent
{
};

struct Event
{
    EventHeader header;

    std::variant<
        IgnoredEvent,
        PartialRowsEvent,
        FormatDescriptionEvent,
        RotateEvent,
        QueryEvent,
        XidEvent,
        GTIDEvent,
        PreviousGTIDsEvent,
        TableMapEvent,
        RowsEvent,
        XAPrepareEvent,
        TransactionPayloadEvent,
        HeartbeatEvent,
        IncidentEvent,
        StopEvent> body;
};

/// The identifier of an XA transaction in the form in which MySQL writes it to the binary log: X'gtrid',X'bqual',formatID.
String formatXID(std::string_view gtrid, std::string_view bqual, UInt32 format_id);

/** Parses the events of the binary log of MySQL and MariaDB.
  *
  * The parser has a state: the format description event, which precedes the other events of every binary log file,
  * tells the lengths of the fixed parts of the events and whether the events have checksums.
  */
class EventParser
{
public:
    /// The algorithm which is in effect until the first format description event is received:
    /// the value of `@@global.binlog_checksum` of the server.
    void setChecksumAlgorithm(ChecksumAlgorithm algorithm) { checksum_algorithm = algorithm; }

    /// Parses an event which was received from the server: `data` is the whole event with its header.
    /// The string views in the result refer to `data`.
    Event parse(std::string_view data);

    /// Parses an event from the payload of a transaction payload event: such events have no checksums.
    Event parseEmbedded(std::string_view data);

    /// Parses a rows event which is put together from its parts (`PartialRowsEvent`). It has no checksum,
    /// while the size in its header is the one which it had with a checksum.
    Event parseReassembledRows(std::string_view data);

    static EventHeader parseHeader(std::string_view data);

    /// Parses the description of the columns of a table map event.
    /// The optional metadata of MariaDB differs from the one of MySQL in what it has for which columns.
    static void parseTableMapColumns(TableMapEvent & event, bool is_mariadb);

    static const char * getEventTypeName(UInt8 type);

private:
    Event parseImpl(std::string_view data, bool has_checksum);

    /// Whether the events of the type are interpreted by `parseImpl`.
    static bool isInterpretedType(EventType type);
    /// Throws if an event of a type which is not interpreted here can change the tables.
    static void checkEventCanBeIgnored(const EventHeader & header);

    [[nodiscard]] size_t getPostHeaderLength(UInt8 type) const;

    FormatDescriptionEvent parseFormatDescription(std::string_view event_data);
    [[nodiscard]] RotateEvent parseRotate(std::string_view body) const;
    [[nodiscard]] QueryEvent parseQuery(std::string_view body, bool compressed, EventType type = EventType::Query) const;
    [[nodiscard]] GTIDEvent parseGTID(std::string_view body, bool anonymous) const;
    [[nodiscard]] GTIDEvent parseGTIDTagged(std::string_view body) const;
    [[nodiscard]] GTIDEvent parseMariaDBGTID(std::string_view body) const;
    [[nodiscard]] TableMapEvent parseTableMap(std::string_view body) const;
    [[nodiscard]] RowsEvent parseRows(std::string_view body, UInt8 type) const;
    [[nodiscard]] XAPrepareEvent parseXAPrepare(std::string_view body) const;
    [[nodiscard]] TransactionPayloadEvent parseTransactionPayload(std::string_view body) const;

    ChecksumAlgorithm checksum_algorithm = ChecksumAlgorithm::None;
    VectorWithMemoryTracking<UInt8> post_header_lengths;
};

/** Reads the events from the payload of a transaction payload event one by one,
  * so that a compressed transaction of any size does not have to be held in memory as a whole.
  */
class TransactionPayloadReader
{
public:
    explicit TransactionPayloadReader(const TransactionPayloadEvent & event);
    ~TransactionPayloadReader();

    /// Returns the next event with its header, or an empty string at the end.
    /// The result is valid until the next call.
    ///
    /// The events must have the size which the transaction payload event tells, not more and not less. It is checked
    /// before the last event is returned: the last event is the one which commits the transaction.
    std::string_view next();

private:
    /// Makes up to `size` bytes available starting from `buffer_pos` (of `buffer`, or of `input` if the payload
    /// is not compressed). Returns how many bytes are available: less than `size` at the end of the payload.
    size_t makeAvailable(size_t size);

    struct Decompressor;
    std::unique_ptr<Decompressor> decompressor;

    std::string_view input;
    StringWithMemoryTracking buffer;
    size_t buffer_pos = 0;

    std::optional<UInt64> declared_size;
    UInt64 returned_size = 0;
};

}
