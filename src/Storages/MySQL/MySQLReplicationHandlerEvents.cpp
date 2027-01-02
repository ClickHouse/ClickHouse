#include <Storages/MySQL/MySQLReplicationHandler.h>

#if USE_MYSQL

#include <Columns/ColumnsNumber.h>
#include <Common/SipHash.h>
#include <Core/ServerUUID.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/MySQL/MySQLCharset.h>
#include <Core/MySQL/MySQLReplicationReader.h>
#include <Core/UUID.h>
#include <Databases/IDatabase.h>
#include <IO/WriteHelpers.h>
#include <Storages/MySQL/MaterializedMySQLSettings.h>

#include <Poco/String.h>

#include <base/scope_guard.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MaterializedMySQLSetting
{
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_server_id;
}

using namespace MySQLReplication;

namespace
{

/// The server ends a connection which reads the binary log if it is silent for longer than this.
constexpr UInt64 binlog_read_timeout_seconds = 60;

/// The bits of `sql_mode` which make MySQL refuse a statement instead of changing the values to fit.

/// The identifier of a table in an event with rows which means that there is no table: the event only ends a statement.
constexpr UInt64 dummy_table_id = 0xFFFFFF;

using Kind = ColumnDataType::Kind;

bool isInteger(Kind kind)
{
    return kind == Kind::TinyInt || kind == Kind::SmallInt || kind == Kind::MediumInt || kind == Kind::Int || kind == Kind::BigInt;
}

/// The number of bits of the type of ClickHouse which holds the integers of the type of MySQL.
size_t getIntegerWidth(Kind kind)
{
    switch (kind)
    {
        case Kind::TinyInt: return 8;
        case Kind::SmallInt: return 16;
        case Kind::MediumInt: return 24;
        case Kind::Int: return 32;
        case Kind::BigInt: return 64;
        default: return 0;
    }
}

bool isCharacterKind(Kind kind)
{
    return kind == Kind::Char || kind == Kind::VarChar || kind == Kind::Text || kind == Kind::Enum || kind == Kind::Set;
}

bool isBinaryStringKind(Kind kind)
{
    return kind == Kind::VarBinary || kind == Kind::Blob;
}

/// Whether the text of the values stays when the character set of a column is changed:
/// every character of any character set is in `utf8mb4`.
bool isSafeCharsetChange(const String & from, const String & to)
{
    return from == to || to == "utf8mb4";
}

/// Whether a collation could take two values of an `ENUM` or a `SET` for the same one. When the list is changed, MySQL
/// finds the text of every row in the new list by the collation of the column, which is not known here, and takes
/// the first value which is equal to it: `a` becomes `A` in `ENUM('A', 'a') COLLATE utf8mb4_general_ci`. Many
/// collations ignore the case of the letters and the spaces at the end; some ignore the accents and take other
/// letters for equal, so the values which are not ASCII are not compared and are taken as possibly equal. The collations
/// of the older versions of the Unicode collation algorithm (`utf8mb4_unicode_ci`) ignore the control characters:
/// `a` and `a\0` are equal there, so the values with them are taken as possibly equal too.
bool valuesCanBeEqualInCollation(const ColumnDefinition & column)
{
    if (column.charset == "binary" || column.type.values.size() < 2)
        return false;

    UnorderedSetWithMemoryTracking<String> folded_values;
    for (const auto & value : column.type.values)
    {
        String folded;
        for (const char c : value)
        {
            if (!isASCII(c) || isControlOrDeleteASCII(c))
                return true;
            folded += toLowerIfAlphaASCII(c);
        }
        while (!folded.empty() && folded.back() == ' ')
            folded.pop_back();
        if (!folded_values.insert(std::move(folded)).second)
            return true;
    }
    return false;
}

/// A change among `CHAR`, `VARCHAR`, `TEXT`, `ENUM` and `SET`. MySQL cuts the values which do not fit into the new type
/// and replaces the values which are not in a new list, when its mode is not strict, without events in the binary log.
bool isSafeCharacterChange(const ColumnDefinition & from, const ColumnDefinition & to)
{
    const auto & old_type = from.type;
    const auto & new_type = to.type;

    if (!isSafeCharsetChange(from.charset, to.charset))
        return false;

    if (old_type.kind == Kind::Enum || old_type.kind == Kind::Set)
    {
        /// Every value which the rows can have stays in the list. The values of a `SET` are also shown in the order
        /// of the list, so they must stay in their order.
        if (new_type.kind == old_type.kind)
        {
            if (new_type == old_type && from.charset == to.charset)
                return true;

            /// The text of a row is found in the new list by the collation of the column, which can give another value.
            if (valuesCanBeEqualInCollation(to))
                return false;

            auto position = new_type.values.begin();
            for (const auto & value : old_type.values)
            {
                auto found = std::find(old_type.kind == Kind::Set ? position : new_type.values.begin(), new_type.values.end(), value);
                if (found == new_type.values.end())
                    return false;
                position = found + 1;
            }
            return true;
        }

        /// Or the string is long enough for the longest value (for all the values of a set at once).
        /// The lengths of the values are in bytes here, which are not fewer than the characters.
        UInt64 longest = 0;
        for (const auto & value : old_type.values)
            longest = old_type.kind == Kind::Set ? longest + value.size() + 1 : std::max<UInt64>(longest, value.size());

        /// `CHAR` removes the spaces at the end of the values, which the values of a binary `ENUM` or `SET` can have.
        if (new_type.kind == Kind::Char)
        {
            for (const auto & value : old_type.values)
                if (value.ends_with(' '))
                    return false;
        }

        if (new_type.kind == Kind::Char || new_type.kind == Kind::VarChar)
            return new_type.length >= longest;
        if (new_type.kind == Kind::Text)
            return new_type.length >= longest * 4;
        return false;
    }

    /// A string which is not in the list of an `ENUM` becomes an empty one.
    if (new_type.kind == Kind::Enum || new_type.kind == Kind::Set)
        return false;

    /// The lengths of `CHAR` and `VARCHAR` are in characters, of 4 bytes at most; the sizes of `TEXT` are in bytes.
    switch (old_type.kind)
    {
        case Kind::Char:
            if (new_type.kind == Kind::Char || new_type.kind == Kind::VarChar)
                return new_type.length >= old_type.length;
            return new_type.length >= static_cast<UInt64>(old_type.length) * 4;
        case Kind::VarChar:
            /// `CHAR` removes the spaces at the end of the values.
            if (new_type.kind == Kind::VarChar)
                return new_type.length >= old_type.length;
            return new_type.kind == Kind::Text && new_type.length >= static_cast<UInt64>(old_type.length) * 4;
        case Kind::Text:
            return new_type.kind == Kind::Text && new_type.length >= old_type.length;
        default:
            return false;
    }
}

/// A change among `VARBINARY` and `BLOB`: the new type must not be shorter.
bool isSafeBinaryStringChange(const ColumnDataType & old_type, const ColumnDataType & new_type)
{
    if (old_type.kind == Kind::Blob && new_type.kind == Kind::VarBinary)
        return false;
    return new_type.length >= old_type.length;
}

/** Whether a column which is redefined in MySQL keeps the values which it has in ClickHouse.
  *
  * MySQL converts the values of a column when its type is changed, by its own rules, and there are no events
  * about that in the binary log. The values in ClickHouse stay correct only if the conversion does not change them:
  * a wider type of the same kind. In the other cases the table has to be read from MySQL again.
  */
bool isSafeColumnChange(const ColumnDefinition & from, const ColumnDefinition & to, bool strict_mode)
{
    /// The nulls of a column which becomes not nullable are turned into something by MySQL, unless it works
    /// in the strict mode: then the statement fails if there are nulls.
    if (from.nullable && !to.nullable && !strict_mode)
        return false;

    const auto & old_type = from.type;
    const auto & new_type = to.type;

    if (isInteger(old_type.kind) && isInteger(new_type.kind))
    {
        const size_t old_width = getIntegerWidth(old_type.kind);
        const size_t new_width = getIntegerWidth(new_type.kind);
        if (old_type.is_unsigned == new_type.is_unsigned)
            return new_width >= old_width;
        /// Every unsigned number fits into a wider signed type.
        return old_type.is_unsigned && new_width > old_width;
    }

    /// A number which can be negative becomes zero in a column which is unsigned.
    const bool sign_is_kept = old_type.is_unsigned || !new_type.is_unsigned;

    /// With `(M, D)` the values of `FLOAT` and `DOUBLE` are rounded.
    if ((old_type.kind == Kind::Float && (new_type.kind == Kind::Float || new_type.kind == Kind::Double))
        || (old_type.kind == Kind::Double && new_type.kind == Kind::Double))
        return sign_is_kept && old_type.precision == new_type.precision && old_type.scale == new_type.scale;

    if (isCharacterKind(old_type.kind) && isCharacterKind(new_type.kind))
        return isSafeCharacterChange(from, to);

    if (isBinaryStringKind(old_type.kind) && isBinaryStringKind(new_type.kind))
        return isSafeBinaryStringChange(old_type, new_type);

    if (old_type.kind != new_type.kind)
        return false;

    switch (old_type.kind)
    {
        case Kind::Date:
        case Kind::Year:
        case Kind::JSON:
        case Kind::Geometry:
            return true;
        case Kind::Vector:
            /// The dimension is not a part of the type in ClickHouse, and MySQL and MariaDB convert or reject
            /// the stored vectors differently when it is changed, so the table is read again on any change.
            return new_type.length == old_type.length;
        case Kind::Bit:
            return new_type.length >= old_type.length;
        case Kind::Decimal:
            return sign_is_kept && new_type.scale == old_type.scale && new_type.precision >= old_type.precision;
        case Kind::DateTime:
        case Kind::Timestamp:
            return new_type.scale >= old_type.scale;
        case Kind::Time:
            return new_type.scale == old_type.scale;
        case Kind::Binary:
            return new_type.length == old_type.length;
        default:
            return false;
    }
}

}

void MySQLReplicationHandler::streamEvents()
{
    setStatus("Replicating");

    /// The identity under which the binary log is read: a UUID of a replica and an identifier of a server.
    /// A server lets one replica with an identity read its binary log, and closes the connection of the one which was
    /// reading under it before (MySQL looks at the UUID, MariaDB at the identifier). So the identity is stable
    /// and different for every database of every ClickHouse server: the UUID of a database alone is the same
    /// on all the servers of a cluster when the database is created `ON CLUSTER`, and they would close
    /// the connections of each other.
    SipHash identity_hash;
    identity_hash.update(database.getUUID());
    identity_hash.update(ServerUUID::get());
    const UInt128 identity = identity_hash.get128();
    const String replica_uuid = toString(UUID(identity));

    UInt32 server_id = static_cast<UInt32>((*settings)[MaterializedMySQLSetting::materialized_mysql_server_id]);
    if (!server_id)
    {
        /// The highest bit is set not to coincide with the identifiers which people give to their servers.
        server_id = static_cast<UInt32>(static_cast<UInt64>(identity) & 0x7FFFFFFF) | 0x80000000;
    }

    /// When there are no events, the server sends an event about that: for the connection to be known as alive
    /// and for the collected rows to be written in time.
    const UInt64 heartbeat_interval_ms = std::clamp<UInt64>(flush_interval_ms.load(), 100, 1000);

    Connection connection(connection_parameters, binlog_read_timeout_seconds);

    parser = EventParser();
    parser.setChecksumAlgorithm(server_info.binlog_checksum);

    stream_file = state.position.file;
    stream_offset = state.position.offset;
    event_begin_offset = stream_offset;
    group_is_started = false;
    restart_stream = false;

    LOG_INFO(log, "Reading the binary log of MySQL from the position {}", state.position.toString(state.use_gtid));

    connection.startBinlogDump(server_info, state.position, state.use_gtid, server_id, replica_uuid, heartbeat_interval_ms);

    while (!stop_requested && !restart_stream)
    {
        std::string_view data = connection.readBinlogEvent();
        if (data.empty())
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "The MySQL server has ended the stream of the binary log");

        ++events_read;
        bytes_read += data.size();

        const Event event = parser.parse(data);

        /// Where the event is in the binary log. The events which are made for this connection are not in it;
        /// the position in the header has 32 bits.
        event_begin_offset = stream_offset;
        const auto type = static_cast<EventType>(event.header.type);
        if (!event.header.isArtificial() && event.header.next_position != 0 && type != EventType::Heartbeat
            && type != EventType::HeartbeatV2 && type != EventType::Rotate)
        {
            UInt64 offset = (stream_offset & ~0xFFFFFFFFULL) | event.header.next_position;
            if (offset < stream_offset)
                offset += 1ULL << 32;
            stream_offset = offset;
        }

        processEvent(event);

        if (!in_transaction && !group_is_started)
        {
            /// The tables which have to be read again because of what a transaction has turned out to be.
            if (hasPendingSnapshots())
            {
                flush();
                snapshotPendingTables();
            }

            /// The events between the transactions (the rotation of the files and so on) move the position too.
            finished_position.file = stream_file;
            finished_position.offset = stream_offset;

            processCommands();
        }

        flushIfNeeded();
    }
}

void MySQLReplicationHandler::processEvent(const Event & event)
{
    if (event.header.timestamp)
        last_event_time = event.header.timestamp;

    if (const auto * partial = std::get_if<PartialRowsEvent>(&event.body))
    {
        processPartialRows(*partial);
        return;
    }

    /// The parts of a rows event follow each other.
    if (partial_rows_received && !std::holds_alternative<HeartbeatEvent>(event.body))
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The binary log has an event of the type {} after the part {} of {} of a rows event: the parts must follow each other",
            static_cast<UInt32>(event.header.type), partial_rows_received, partial_rows_total);

    if (const auto * rotate = std::get_if<RotateEvent>(&event.body))
    {
        processRotate(*rotate);
    }
    else if (std::holds_alternative<FormatDescriptionEvent>(event.body))
    {
        /// The beginning of a file of the binary log: a transaction does not go on from the previous one.
        table_maps.clear();
        if (in_transaction)
            rollbackTransaction();
    }
    else if (const auto * gtid = std::get_if<GTIDEvent>(&event.body))
    {
        processGTID(*gtid);
    }
    else if (const auto * query = std::get_if<QueryEvent>(&event.body))
    {
        processQuery(*query, event.header);
    }
    else if (std::holds_alternative<XidEvent>(event.body))
    {
        commitTransaction();
    }
    else if (const auto * table_map = std::get_if<TableMapEvent>(&event.body))
    {
        processTableMap(*table_map);
    }
    else if (const auto * rows = std::get_if<RowsEvent>(&event.body))
    {
        processRows(*rows);
    }
    else if (const auto * xa_prepare = std::get_if<XAPrepareEvent>(&event.body))
    {
        processXAPrepare(*xa_prepare);
    }
    else if (const auto * payload = std::get_if<TransactionPayloadEvent>(&event.body))
    {
        processTransactionPayload(*payload);
    }
    else if (const auto * incident = std::get_if<IncidentEvent>(&event.body))
    {
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The MySQL server tells that some events are lost from its binary log ({}). The data in ClickHouse cannot be trusted "
            "to correspond to the data in MySQL anymore: the database has to be created again", incident->message);
    }
}

void MySQLReplicationHandler::processPartialRows(const PartialRowsEvent & event)
{
    auto throw_bad_parts = [&](const char * what)
    {
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The binary log has a part of a rows event which does not follow the previous ones ({}): the part {} of {}, "
            "after the part {} of {}",
            what, event.sequence_number, event.total_fragments, partial_rows_received, partial_rows_total);
    };

    if (event.sequence_number == 1)
    {
        if (partial_rows_received)
            throw_bad_parts("the previous event is not finished");
        if (!event.original_event_size || event.total_fragments == 0)
            throw_bad_parts("the first part does not have the size of the event");

        partial_rows_data.clear();
        partial_rows_total = event.total_fragments;
        partial_rows_size = *event.original_event_size;
    }
    else if (event.sequence_number != partial_rows_received + 1 || event.total_fragments != partial_rows_total)
    {
        throw_bad_parts("the numbers of the parts");
    }

    if (event.data.size() > partial_rows_size - partial_rows_data.size())
        throw_bad_parts("the parts are larger than the event");

    partial_rows_data.append(event.data);
    partial_rows_received = event.sequence_number;

    if (partial_rows_received < partial_rows_total)
        return;

    partial_rows_received = 0;
    if (partial_rows_data.size() != partial_rows_size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The parts of a rows event have {} bytes together, and the event has {} bytes", partial_rows_data.size(), partial_rows_size);

    const Event rows_event = parser.parseReassembledRows(partial_rows_data);
    processRows(std::get<RowsEvent>(rows_event.body));
    partial_rows_data.clear();
}

void MySQLReplicationHandler::processRotate(const RotateEvent & event)
{
    stream_file = event.next_file;
    stream_offset = event.position;
    event_begin_offset = stream_offset;
    table_maps.clear();

    if (!in_transaction && !group_is_started)
    {
        finished_position.file = stream_file;
        finished_position.offset = stream_offset;
    }
}

void MySQLReplicationHandler::beginGroup()
{
    if (group_is_started)
        return;
    group_is_started = true;
    group_begin_file = stream_file;
    group_begin_offset = event_begin_offset;
}

void MySQLReplicationHandler::processGTID(const GTIDEvent & event)
{
    /// The previous group was not finished properly: nothing of it is kept.
    if (in_transaction)
        rollbackTransaction();

    group_is_started = false;
    beginGroup();
    current_gtid = event.gtid;
    current_xid.clear();

    /// In MariaDB this event is the beginning of a transaction, unless the group is a single statement.
    if (event.is_mariadb && !event.mariadb_standalone)
    {
        beginTransaction();
        /// An XA transaction: it is known from its beginning, as with the `XA START` statement of MySQL.
        current_xid = event.mariadb_prepared_xid;
    }
}

void MySQLReplicationHandler::beginTransaction()
{
    beginGroup();
    in_transaction = true;
    savepoints.clear();
    for (auto & [table, buffer] : buffers)
    {
        buffer.transaction_rows = 0;
        buffer.transaction_is_partially_written = false;
    }
}

void MySQLReplicationHandler::finishGroup(bool keep_gtid_pending)
{
    if (current_gtid && !keep_gtid_pending)
        finished_position.gtid_set.add(*current_gtid);

    finished_position.file = stream_file;
    finished_position.offset = stream_offset;

    current_gtid.reset();
    current_xid.clear();
    group_is_started = false;
    in_transaction = false;
    savepoints.clear();
}

void MySQLReplicationHandler::commitTransaction()
{
    for (auto & [table, buffer] : buffers)
    {
        buffer.transaction_rows = 0;
        buffer.transaction_is_partially_written = false;
    }

    ++transactions;
    finishGroup();
}

void MySQLReplicationHandler::rollbackTransaction()
{
    Names written;
    for (auto & [table, buffer] : buffers)
    {
        if (buffer.transaction_is_partially_written)
        {
            written.push_back(table);
            continue;
        }

        if (const size_t rows = buffer.transaction_rows)
        {
            for (auto & column : buffer.columns)
                column->popBack(rows);
            buffer.transaction_rows = 0;
        }
    }
    updateBufferedSizes();

    /// What is written cannot be taken back row by row: the table is read from MySQL again after the transaction.
    for (const auto & table : written)
        scheduleSnapshot(table,
            "a transaction was rolled back after a part of it had been written to the table, "
            "because the transaction was larger than the buffer of the replication");

    finishGroup();
}

void MySQLReplicationHandler::rollbackToSavepoint(const String & savepoint)
{
    auto it = savepoints.find(savepoint);
    if (it == savepoints.end())
    {
        /// The savepoint was set before a part of the transaction was written to the tables: it is not known
        /// which of the rows which are written are rolled back. The tables are read from MySQL again after the transaction;
        /// the rest of the transaction is not needed for them.
        Names written;
        for (auto & [table, buffer] : buffers)
            if (buffer.transaction_is_partially_written)
                written.push_back(table);
        for (const auto & table : written)
            scheduleSnapshot(table,
                "a part of a transaction was rolled back after it had been written to the table, "
                "because the transaction was larger than the buffer of the replication");

        /// The rows of the transaction which are in the buffers were added after that part was written, so after
        /// the savepoint as well (a savepoint which is set later is known): they are rolled back, in every table.
        for (auto & [table, buffer] : buffers)
        {
            if (!buffer.transaction_rows)
                continue;
            for (auto & column : buffer.columns)
                column->popBack(buffer.transaction_rows);
            buffer.transaction_rows = 0;
        }
        updateBufferedSizes();
        return;
    }

    /// The savepoint is known, so nothing was written to the tables since it was set: every time a part
    /// of a transaction is written, all the savepoints are forgotten (see `flush`). What was written of the transaction
    /// before that is before the savepoint as well, and it stays. Only the rows which are in the buffers
    /// and were added after the savepoint are rolled back.
    for (auto & [table, buffer] : buffers)
    {
        auto saved = it->second.find(table);
        const size_t rows_at_savepoint = saved == it->second.end() ? 0 : saved->second;
        if (buffer.transaction_rows > rows_at_savepoint)
        {
            const size_t rows = buffer.transaction_rows - rows_at_savepoint;
            for (auto & column : buffer.columns)
                column->popBack(rows);
            buffer.transaction_rows = rows_at_savepoint;
        }
    }
    updateBufferedSizes();
}

namespace
{

/// Whether the constant of a `DEFAULT` clause is, as it is written, the value which the rows of a table get in
/// a new column. MySQL converts the constant to the type of the column: it removes the spaces at the end of a `CHAR`,
/// pads a `BINARY`, puts the values of a `SET` in the order of the type, takes the value of an `ENUM` whose letters
/// differ in the case, rounds the numbers, completes the dates. Only the forms which it leaves as they are written
/// are told apart here: for anything else the table is read again.
bool isExactDefaultLiteral(const ColumnDefinition & column, const ColumnDefaultValue & column_default)
{
    const auto & type = column.type;
    std::string_view value = column_default.value;

    auto is_digits = [](std::string_view text) { return !text.empty() && std::ranges::all_of(text, isNumericASCII); };

    /// `[-]digits[.digits]`.
    auto is_decimal = [&](std::string_view text, size_t & integer_digits, size_t & fraction_digits)
    {
        if (text.starts_with('-'))
            text.remove_prefix(1);
        const size_t point = text.find('.');
        const std::string_view integer = text.substr(0, point);
        const std::string_view fraction = point == std::string_view::npos ? std::string_view() : text.substr(point + 1);
        if (!is_digits(integer) || (point != std::string_view::npos && !is_digits(fraction)))
            return false;
        integer_digits = integer.size();
        fraction_digits = fraction.size();
        return true;
    };

    /// `d` of the pattern is a digit, the other characters are themselves.
    auto matches = [](std::string_view text, std::string_view pattern)
    {
        if (text.size() != pattern.size())
            return false;
        for (size_t i = 0; i < text.size(); ++i)
            if (pattern[i] == 'd' ? !isNumericASCII(text[i]) : text[i] != pattern[i])
                return false;
        return true;
    };

    /// Removes the fraction of a second: it must not have more digits than the column has.
    auto remove_fraction = [&](std::string_view & text)
    {
        const size_t point = text.find('.');
        if (point == std::string_view::npos)
            return true;
        const std::string_view fraction = text.substr(point + 1);
        text = text.substr(0, point);
        return is_digits(fraction) && fraction.size() <= type.scale;
    };

    const bool is_ascii = std::ranges::all_of(value, [](char c) { return static_cast<unsigned char>(c) < 0x80; });

    /// The text is in UTF-8 here. A character which the character set of the column does not have is replaced
    /// by MySQL, and so is what does not fit into the column.
    auto is_text_of_column = [&]
    {
        if (!is_ascii && !column.charset.starts_with("utf8"))
            return false;
        return type.kind == Kind::Text ? value.size() <= type.length : UTF8::countCodePoints(reinterpret_cast<const UInt8 *>(value.data()), value.size()) <= type.length;
    };

    size_t integer_digits = 0;
    size_t fraction_digits = 0;

    switch (type.kind)
    {
        case Kind::TinyInt:
        case Kind::SmallInt:
        case Kind::MediumInt:
        case Kind::Int:
        case Kind::BigInt:
            /// A string is converted to a number, but a hexadecimal literal (`X'31'`), which is a string too, is
            /// the number of its bytes here: 49, not 1. The numbers are taken as they are written only without quotes.
            if (column_default.is_string)
                return false;
            return is_decimal(value, integer_digits, fraction_digits) && !value.contains('.')
                && !(type.is_unsigned && value.starts_with('-'));
        case Kind::Bit:
            /// A string is the bytes of the value, not its number.
            return !column_default.is_string && is_digits(value);
        case Kind::Year:
            return !column_default.is_string && value.size() == 4 && is_digits(value);
        case Kind::Decimal:
            return !column_default.is_string && is_decimal(value, integer_digits, fraction_digits) && fraction_digits <= type.scale
                && integer_digits <= type.precision - type.scale;
        case Kind::Float:
        case Kind::Double:
            /// With `(M, D)` the value is rounded to `D` digits after the point and is limited as a `DECIMAL(M, D)` is.
            return !column_default.is_string && is_decimal(value, integer_digits, fraction_digits)
                && (type.precision == 0 || (fraction_digits <= type.scale && integer_digits <= type.precision - type.scale));
        /// A number is converted to a string in its own form (`001` is `1`, a bit literal `b'01000001'` is `A`),
        /// and it is the ordinal of a value of an `ENUM` or the bits of the values of a `SET`: the strings and the values
        /// of the lists are taken as they are written only from a string literal.
        case Kind::Char:
            return column_default.is_string && !value.ends_with(' ') && is_text_of_column();
        case Kind::VarChar:
        case Kind::Text:
            return column_default.is_string && is_text_of_column();
        /// The bytes of the value are the ones which the client has sent, in its character set, while the text of
        /// the statement here is converted to UTF-8: they are the same only for ASCII.
        case Kind::Binary:
            return column_default.is_string && is_ascii && value.size() == type.length;
        case Kind::VarBinary:
        case Kind::Blob:
            return column_default.is_string && is_ascii && value.size() <= type.length;
        case Kind::Enum:
            return column_default.is_string && std::ranges::find(type.values, value) != type.values.end();
        case Kind::Set:
            return column_default.is_string && (value.empty() || std::ranges::find(type.values, value) != type.values.end());
        case Kind::Date:
            return matches(value, "dddd-dd-dd");
        case Kind::DateTime:
            return remove_fraction(value) && matches(value, "dddd-dd-dd dd:dd:dd");
        case Kind::Time:
            if (value.starts_with('-'))
                value.remove_prefix(1);
            return remove_fraction(value) && (matches(value, "dd:dd:dd") || matches(value, "ddd:dd:dd"));
        case Kind::Timestamp:
        case Kind::JSON:
        case Kind::Geometry:
        case Kind::Vector:
        case Kind::UUID:
        case Kind::Inet4:
        case Kind::Inet6:
            return false;
    }
    return false;
}

}

bool MySQLReplicationHandler::isCoveredBySnapshot(const TableState & table) const
{
    if (!table.snapshot_begin)
        return false;

    if (state.use_gtid)
        return current_gtid && table.snapshot_begin->gtid_set.contains(*current_gtid);

    return compareFilePositions(stream_file, event_begin_offset, table.snapshot_begin->file, table.snapshot_begin->offset) < 0;
}

bool MySQLReplicationHandler::isAlreadyApplied() const
{
    if (state.use_gtid || !state.applied_position)
        return false;
    if (compareFilePositions(stream_file, event_begin_offset, state.applied_position->file, state.applied_position->offset) >= 0)
        return false;
    return current_xid.empty() || std::ranges::find(state.prepared_xids, current_xid) == state.prepared_xids.end();
}

bool MySQLReplicationHandler::isInSnapshotWindow(const TableState & table) const
{
    if (!table.snapshot_end || isCoveredBySnapshot(table))
        return false;

    if (state.use_gtid)
        return current_gtid && table.snapshot_end->gtid_set.contains(*current_gtid);

    return compareFilePositions(stream_file, event_begin_offset, table.snapshot_end->file, table.snapshot_end->offset) < 0;
}

void MySQLReplicationHandler::processQuery(const QueryEvent & event, const EventHeader & header)
{
    /// The text of the statement is in the character set of the client which has sent it.
    String converted_query;
    std::string_view query = event.query;
    /// A server does not check the text of a statement: its strings can have any bytes. What is not valid
    /// in the character set is replaced, and what the statement tells about a table is not taken from it then.
    bool query_is_exact = true;
    if (event.client_charset)
    {
        auto it = server_info.collations.find(event.client_charset);
        if (it != server_info.collations.end() && !CharsetConverter::isCompatibleWithUTF8(it->second))
        {
            CharsetConverter converter(it->second);
            query_is_exact = converter.convertReplacingInvalid(query, converted_query);
            query = converted_query;
        }
    }

    Statement statement;
    try
    {
        statement = parseStatement(
            query, event.sql_mode,
            StatementSource{
                .is_mariadb = server_info.is_mariadb,
                .version = server_info.version_number,
                .explicit_defaults_for_timestamp = event.explicit_defaults_for_timestamp});
    }
    catch (const Exception & e)
    {
        /// The boundaries of an XA transaction must not be missed: its rows would be taken for the rows
        /// of a usual transaction, and would be written before the transaction is prepared.
        std::string_view begin = query;
        while (!begin.empty() && isWhitespaceASCII(begin.front()))
            begin.remove_prefix(1);
        if (begin.size() > 2 && equalsCaseInsensitive(begin.substr(0, 2), "XA") && isWhitespaceASCII(begin[2]))
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Cannot interpret a statement about an XA transaction from the binary log of MySQL: {}. The statement: {}",
                e.message(), query);

        /// It is not known what the statement is about. If it has changed a table which is replicated,
        /// this will be found when the rows of the table come in a form which is not expected.
        ++ignored_statements;
        LOG_WARNING(log, "Cannot interpret a statement from the binary log of MySQL: {}. The statement: {}", e.message(), query);
        if (!in_transaction)
            finishGroup();
        return;
    }

    /// The names, the members of `ENUM` and `SET` and the default values could be among what was replaced.
    if (!query_is_exact && statement.parse_error.empty()
        && (statement.kind == Statement::Kind::CreateTable || statement.kind == Statement::Kind::AlterTable))
        statement.parse_error = "the text of the statement is not valid in the character set of the session which has run it";

    processStatement(statement, event, header.timestamp);
}

void MySQLReplicationHandler::processStatement(const Statement & statement, const QueryEvent & event, UInt32 statement_time)
{
    const String our_database = server_info.lower_case_table_names ? Poco::toLower(connection_parameters.database) : connection_parameters.database;

    /// Whether the name is of a table of the database which is replicated, and the name of the table.
    auto resolve = [&](const TableName & name) -> std::pair<bool, String>
    {
        String database_name = name.database.empty() ? event.schema : name.database;
        if (server_info.lower_case_table_names)
            database_name = Poco::toLower(database_name);
        return {database_name == our_database, normalizeTableName(name.table)};
    };

    switch (statement.kind)
    {
        case Statement::Kind::Begin:
            beginTransaction();
            return;
        case Statement::Kind::Commit:
            commitTransaction();
            return;
        case Statement::Kind::Rollback:
            rollbackTransaction();
            return;
        case Statement::Kind::Savepoint:
        {
            auto & savepoint = savepoints[statement.savepoint];
            savepoint.clear();
            for (const auto & [table, buffer] : buffers)
                savepoint[table] = buffer.transaction_rows;
            return;
        }
        case Statement::Kind::RollbackToSavepoint:
            rollbackToSavepoint(statement.savepoint);
            return;
        case Statement::Kind::ReleaseSavepoint:
            savepoints.erase(statement.savepoint);
            return;
        case Statement::Kind::XAStart:
            beginTransaction();
            current_xid = statement.xid;
            return;
        case Statement::Kind::XAEnd:
            return;
        case Statement::Kind::XAPrepare:
        {
            XAPrepareEvent prepare;
            prepare.xid = statement.xid;
            processXAPrepare(prepare);
            return;
        }
        case Statement::Kind::XACommit:
            if (statement.xa_one_phase && in_transaction && current_xid == statement.xid)
            {
                commitTransaction();
            }
            else if (isAlreadyApplied())
            {
                /// The transaction was not prepared at the applied position, so it is in the tables already
                /// (its preparation can be before the position from which the binary log is read again).
                prepared_transactions.erase(statement.xid);
                finishGroup();
            }
            else
            {
                commitPreparedTransaction(statement.xid);
                finishGroup();
            }
            return;
        case Statement::Kind::XARollback:
            if (isAlreadyApplied())
                prepared_transactions.erase(statement.xid);
            else
                rollbackPreparedTransaction(statement.xid);
            finishGroup();
            return;
        default:
            break;
    }

    /// The other statements are groups by themselves: MySQL commits a transaction before them.
    const bool was_in_transaction = in_transaction;
    const String query(event.query);

    /// The structures of the tables which are saved are the ones after this statement.
    if (isAlreadyApplied())
    {
        if (!was_in_transaction)
            finishGroup();
        return;
    }

    switch (statement.kind)
    {
        case Statement::Kind::CreateTable:
        {
            const auto [is_ours, table] = resolve(statement.table);
            if (is_ours && !statement.temporary && isTableWanted(table))
            {
                /// An unqualified name of the table of `LIKE` is of the database of the session, as the name of the table is.
                std::optional<String> like_table_of_ours;
                if (statement.like_table)
                {
                    const auto [like_is_ours, like_table] = resolve(*statement.like_table);
                    if (like_is_ours)
                        like_table_of_ours = like_table;
                }
                flush();
                applyCreateTable(statement, table, like_table_of_ours);
            }
            break;
        }
        case Statement::Kind::AlterTable:
        {
            const auto [is_ours, table] = resolve(statement.table);

            /// `ALTER TABLE ... RENAME TO` can bring a table to the database from another one.
            const AlterAction * rename = nullptr;
            for (const auto & action : statement.actions)
                if (action.kind == AlterAction::Kind::RenameTable)
                    rename = &action;

            if (is_ours && state.tables.contains(table))
            {
                flush();
                applyAlterTable(
                    statement, table, query, statement_time, event.time_zone, event.microseconds, (event.sql_mode & sql_mode_strict) != 0,
                    event.explicit_defaults_for_timestamp);

                if (rename && state.tables.contains(table))
                {
                    const auto [new_is_ours, new_table] = resolve(rename->new_table);
                    applyRenameTable(table, true, new_table, new_is_ours);
                }
            }
            else if (rename)
            {
                const auto [new_is_ours, new_table] = resolve(rename->new_table);
                if (new_is_ours && isTableWanted(new_table))
                {
                    flush();
                    applyRenameTable(table, false, new_table, true);
                }
            }

            /// The exchange of a partition changes the rows of the other table too, and that table can be replicated
            /// when the table of the statement is not (it is in another database, or it is excluded).
            for (const auto & action : statement.actions)
            {
                if (action.kind != AlterAction::Kind::ChangeData || action.new_table.table.empty())
                    continue;
                const auto [other_is_ours, other_table] = resolve(action.new_table);
                auto other = state.tables.find(other_table);
                if (other_is_ours && other != state.tables.end() && other->second.status == TableState::Status::Replicating
                    && !isCoveredBySnapshot(other->second))
                {
                    flush();
                    scheduleSnapshot(other_table, "the rows of the table are changed by " + action.description);
                }
            }
            break;
        }
        case Statement::Kind::DropTable:
        {
            if (statement.temporary)
                break;
            for (const auto & name : statement.tables)
            {
                const auto [is_ours, table] = resolve(name);
                if (is_ours && state.tables.contains(table))
                {
                    flush();
                    applyDropTable(table);
                }
            }
            break;
        }
        case Statement::Kind::RenameTable:
        {
            /// The names of this database which the statement takes away and gives.
            Names names;
            for (const auto & [from, to] : statement.renames)
            {
                for (const auto & name : {from, to})
                {
                    const auto [is_ours, table] = resolve(name);
                    if (is_ours && (state.tables.contains(table) || isTableWanted(table))
                        && std::ranges::find(names, table) == names.end())
                        names.push_back(table);
                }
            }
            if (names.empty())
                break;

            /// The pairs are applied one after another, and each one renames a table of ClickHouse at once, while
            /// the position is saved after the whole statement. A statement which is applied again after a failure
            /// would find the tables under the names of the middle of it, and the names can be the same ones
            /// (`a TO tmp, b TO a, tmp TO b`). So the names are saved before the first pair and are removed
            /// from the state together with the position: see `recoverUnfinishedRename`.
            flush();
            state.tables_of_unfinished_rename = names;
            saveState();

            for (const auto & [from, to] : statement.renames)
            {
                const auto [from_is_ours, from_table] = resolve(from);
                const auto [to_is_ours, to_table] = resolve(to);
                const bool from_is_tracked = from_is_ours && state.tables.contains(from_table);
                if (from_is_tracked || (to_is_ours && isTableWanted(to_table)))
                    applyRenameTable(from_table, from_is_tracked, to_table, to_is_ours);
            }

            state.tables_of_unfinished_rename.clear();
            state_is_changed = true;
            break;
        }
        case Statement::Kind::TruncateTable:
        {
            const auto [is_ours, table] = resolve(statement.table);
            if (is_ours && state.tables.contains(table))
            {
                flush();
                applyTruncateTable(table);
            }
            break;
        }
        case Statement::Kind::DropDatabase:
        {
            String database_name = statement.database;
            if (server_info.lower_case_table_names)
                database_name = Poco::toLower(database_name);
            if (database_name == our_database)
            {
                dropAllTables("dropped");

                /// There is no database and no default character set of it until it is created again.
                state.database_charset.clear();
                state_is_changed = true;
            }
            break;
        }
        case Statement::Kind::CreateDatabase:
        {
            String database_name = statement.database;
            if (server_info.lower_case_table_names)
                database_name = Poco::toLower(database_name);

            /// MariaDB's `CREATE OR REPLACE DATABASE` drops the database with all its tables first. The binary log
            /// has only this statement: there are no events of `DROP DATABASE` or `DROP TABLE` for it.
            if (database_name == our_database && statement.or_replace)
                dropAllTables("replaced");

            /// `CREATE DATABASE IF NOT EXISTS` of a database which exists changes nothing.
            if (database_name == our_database && !(statement.if_not_exists && !state.database_charset.empty()))
            {
                String charset = statement.charset;
                if (charset.empty())
                {
                    /// The character set of the server, as the session which has created the database had it.
                    if (auto it = server_info.collations.find(event.server_collation); it != server_info.collations.end())
                        charset = it->second;
                }
                if (charset.empty())
                {
                    Connection connection(connection_parameters);
                    charset = connection.getDatabaseCharset();
                }

                if (charset != state.database_charset)
                {
                    LOG_INFO(log, "The database {} is created in MySQL with the default character set {}", connection_parameters.database, charset);
                    state.database_charset = charset;
                    state_is_changed = true;
                }
            }
            break;
        }
        case Statement::Kind::AlterDatabase:
        {
            String database_name = statement.database.empty() ? event.schema : statement.database;
            if (server_info.lower_case_table_names)
                database_name = Poco::toLower(database_name);
            if (database_name == our_database && !statement.charset.empty() && statement.charset != state.database_charset)
            {
                state.database_charset = statement.charset;
                state_is_changed = true;
            }
            break;
        }
        case Statement::Kind::ChangeData:
        {
            /// The statement has changed some rows, and the changes are not in the binary log: its session did not have
            /// `binlog_format = ROW`. Which tables it has changed is not known either: not only the ones which it names,
            /// but also the ones which the triggers of these tables and the stored functions which it calls change.
            ///
            /// MySQL tells which databases the statement has used (read or changed, by itself and by the triggers
            /// and the functions). If this database is not among them, the tables here are what they were.
            /// If it is, or if the server does not tell (MariaDB), any table of this database could be changed.
            ++ignored_statements;

            if (event.accessed_databases)
            {
                const bool uses_our_database = std::ranges::any_of(*event.accessed_databases, [&](String name)
                {
                    if (server_info.lower_case_table_names)
                        name = Poco::toLower(name);
                    return name == our_database;
                });
                if (!uses_our_database)
                    break;
            }

            stopAllTables(fmt::format(
                "a statement which changes rows is in the binary log as a statement, not as the changed rows (its session did not "
                "have `binlog_format = ROW`), and {}: it is not known which tables it has changed, and how. The triggers of the tables "
                "which it names and the stored functions which it calls change tables too. The statement: {}",
                event.accessed_databases
                    ? "the server tells that it has used the tables of this database"
                    : "the server does not tell which databases it has used",
                query));
            break;
        }
        case Statement::Kind::UnknownChange:
        {
            /// A statement which changes a table or a database, and it is not understood which one. If it is a table of
            /// this database, it could have changed the values without row events (`ALTER TABLE ... MODIFY` shortens
            /// the strings): none of the tables can be trusted to have what MySQL has.
            ++ignored_statements;
            stopAllTables(fmt::format(
                "a statement which changes tables or databases cannot be interpreted ({}): it is not known which tables it has "
                "changed, and how. The statement: {}",
                statement.parse_error, query));
            break;
        }
        default:
            break;
    }

    if (!was_in_transaction)
    {
        finishGroup();

        /// The changes of the structure of the tables are saved together with the position after the statement.
        if (state_is_changed)
        {
            flush();
            /// The tables which have to be read from MySQL are read now, before the events which follow.
            snapshotPendingTables();
        }
    }
}

void MySQLReplicationHandler::applyCreateTable(
    const Statement & statement, const String & table, const std::optional<String> & like_table_of_ours)
{
    auto it = state.tables.find(table);
    if (it != state.tables.end())
    {
        if (isCoveredBySnapshot(it->second))
            return;

        if (isInSnapshotWindow(it->second))
        {
            scheduleSnapshot(table, "the table was created in MySQL while it was read");
            return;
        }

        if (statement.if_not_exists)
            return;

        if (!statement.or_replace)
        {
            /// MySQL has created the table, so it did not exist there: what is known about the table is wrong.
            scheduleSnapshot(table, "the table was created in MySQL while it was known as existing");
            return;
        }

        dropNestedTable(table);
        forgetTable(table);
    }

    if (statement.has_timestamp_with_unknown_nullability)
    {
        /// The structure is taken from MySQL then, together with the rows.
        scheduleSnapshot(table,
            "the table is created with a `TIMESTAMP` column without `NULL` and without `NOT NULL`: whether it is nullable "
            "depends on `explicit_defaults_for_timestamp` of the session, which the binary log of this server does not have");
        return;
    }

    if (statement.has_foreign_key && !server_info.foreign_key_actions_are_logged)
    {
        /// The server does not write to the binary log what the actions of a foreign key change: whether this one
        /// has such actions is asked from MySQL (a table with them is not replicated).
        scheduleSnapshot(table, "the table is created with a foreign key: its rules are asked from MySQL");
        return;
    }

    if (!statement.parse_error.empty())
    {
        scheduleSnapshot(table, "the table is created by a statement which cannot be interpreted: " + statement.parse_error);
        return;
    }

    if (statement.as_select)
    {
        scheduleSnapshot(table, "the table is created from the result of a query");
        return;
    }

    TableSchema schema;
    if (statement.like_table)
    {
        /// The table of `LIKE` is in another database: its structure is not known here.
        auto like = like_table_of_ours ? state.tables.find(*like_table_of_ours) : state.tables.end();
        const bool like_is_known = like != state.tables.end() && like->second.status == TableState::Status::Replicating;
        if (!like_is_known)
        {
            scheduleSnapshot(table, "the table is created like a table whose structure is not tracked");
            return;
        }
        schema = like->second.schema;
    }
    else
    {
        try
        {
            schema = createTableSchema(statement, state.database_charset);
        }
        catch (const Exception & e)
        {
            scheduleSnapshot(table, "the table is created by a statement which cannot be interpreted: " + e.message());
            return;
        }
    }

    if (schema.key_columns.empty())
    {
        markTableSkipped(table, "the table has neither a primary key nor a unique key whose columns are not nullable");
        return;
    }

    if (const String reason = getUnsupportedReason(table, schema); !reason.empty())
    {
        markTableSkipped(table, reason);
        return;
    }

    try
    {
        for (const auto & column : schema.columns)
            ValueConverter converter(column);
    }
    catch (const Exception & e)
    {
        markTableSkipped(table, e.message());
        return;
    }

    /// The table can be there if the statement is applied again after a failure.
    dropNestedTable(table);

    try
    {
        createNestedTable(table, table, schema);
    }
    catch (const Exception & e)
    {
        /// The memory or a disk: the statement is applied again when the replication is retried.
        if (isErrorOfResources(e))
            throw;

        /// A name of a column which ClickHouse does not allow, for one.
        markTableSkipped(table, fmt::format("the table cannot be created in ClickHouse: {}", e.message()));
        return;
    }

    auto & table_state = state.tables[table];
    table_state = TableState();
    table_state.status = TableState::Status::Replicating;
    table_state.schema = std::move(schema);
    resetBuffer(table);
    state_is_changed = true;

    LOG_INFO(log, "The table {} is created", table);
}

void MySQLReplicationHandler::applyAlterTable(
    const Statement & statement, const String & table, const String & query, UInt32 statement_time, const String & session_time_zone,
    std::optional<UInt32> statement_microseconds, bool strict_mode, std::optional<bool> explicit_defaults_for_timestamp)
{
    auto & table_state = state.tables.at(table);

    if (isCoveredBySnapshot(table_state) || table_state.status == TableState::Status::Broken
        || table_state.status == TableState::Status::Snapshot)
        return;

    if (table_state.status == TableState::Status::Skipped)
    {
        /// The reason for which the table is not replicated can be gone.
        scheduleSnapshot(table, "the structure of the table is changed");
        return;
    }

    if (isInSnapshotWindow(table_state))
    {
        scheduleSnapshot(table, "the structure of the table was changed while the table was read");
        return;
    }

    if (statement.has_foreign_key && !server_info.foreign_key_actions_are_logged)
    {
        /// As for a new table: a table which gets a foreign key with actions is not replicated anymore.
        scheduleSnapshot(table, "a foreign key is added to the table: its rules are asked from MySQL");
        return;
    }

    if (statement.ignores_errors)
    {
        /// The rows which repeat a value of a new unique key are deleted by the server, without events about them.
        scheduleSnapshot(table, "the table is changed by `ALTER IGNORE TABLE`, which can delete and change its rows "
            "without writing it to the binary log");
        return;
    }

    if (!statement.parse_error.empty())
    {
        markTableBroken(table, fmt::format(
            "the statement which changes the table cannot be interpreted: {}. The statement: {}", statement.parse_error, query));
        return;
    }

    const TableSchema old_schema = table_state.schema;
    TableSchema new_schema = old_schema;
    AlterResult result;
    try
    {
        result = applyAlterActions(new_schema, statement.actions);
    }
    catch (const Exception & e)
    {
        markTableBroken(table, fmt::format(
            "the statement which changes the table cannot be applied to its tracked structure: {}. The statement: {}", e.message(), query));
        return;
    }

    if (!result.resync_reason.empty())
    {
        scheduleSnapshot(table, result.resync_reason);
        return;
    }

    auto get_old_name = [&](const String & new_name)
    {
        for (const auto & [from, to] : result.renamed_columns)
            if (to == new_name)
                return from;
        return new_name;
    };

    for (const auto & column : new_schema.columns)
    {
        const auto * old_column = old_schema.tryGetColumn(get_old_name(column.name));
        if (!old_column)
            continue;

        if (!isSafeColumnChange(*old_column, column, strict_mode))
        {
            scheduleSnapshot(table, fmt::format(
                "the column {} is changed from {}{} to {}{}: MySQL has converted its values", column.name,
                old_column->type.toString(), old_column->nullable ? "" : " NOT NULL", column.type.toString(), column.nullable ? "" : " NOT NULL"));
            return;
        }
    }

    for (const auto & action : statement.actions)
    {
        /// The rows which the table has get the time of the statement in a new column with such a default value.
        /// If the time is needed with a fraction of a second and the binary log does not have the fraction, it is not known.
        if (action.kind == AlterAction::Kind::AddColumn && action.column_default.kind == ColumnDefaultValue::Kind::CurrentTimestamp
            && action.column.type.scale > 0 && !statement_microseconds)
        {
            scheduleSnapshot(table, fmt::format(
                "the column {} is added with the time of the statement as its value, whose fraction of a second is not in the binary log",
                action.column.name));
            return;
        }

        /// A `TIMESTAMP` column without `NULL` and without `DEFAULT` is what the statement says only for a session
        /// with `explicit_defaults_for_timestamp`. Without it MySQL makes the column not nullable and gives it
        /// the time of the statement or a zero time as the default value. Only the newer versions of MySQL
        /// write the setting to the binary log.
        if ((action.kind == AlterAction::Kind::AddColumn || action.kind == AlterAction::Kind::ModifyColumn)
            && action.column.type.kind == Kind::Timestamp && !action.column_has_null_attribute
            && action.column_default.kind == ColumnDefaultValue::Kind::None && !explicit_defaults_for_timestamp.value_or(false))
        {
            scheduleSnapshot(table, fmt::format(
                "the column {} is defined as `TIMESTAMP` without `NULL` and without `DEFAULT`: "
                "what MySQL makes of it depends on `explicit_defaults_for_timestamp` of the session", action.column.name));
            return;
        }

        if (action.kind == AlterAction::Kind::AddColumn)
        {
            const auto * new_column = new_schema.tryGetColumn(action.column.name);

            /// MySQL converts the constant of `DEFAULT` to the type of the column: only the constants which stay
            /// as they are written are put into the rows here.
            if (new_column && action.column_default.kind == ColumnDefaultValue::Kind::Literal
                && !isExactDefaultLiteral(*new_column, action.column_default))
            {
                scheduleSnapshot(table, fmt::format(
                    "the column {} is added with a default value which MySQL converts to the type of the column", action.column.name));
                return;
            }

            /// The value which MySQL gives to the rows in a column of such a type which is not nullable
            /// and has no default value is not a default value of a type of ClickHouse.
            if (new_column && !new_column->nullable && action.column_default.kind == ColumnDefaultValue::Kind::None
                && (new_column->type.kind == Kind::JSON || new_column->type.kind == Kind::Geometry || new_column->type.kind == Kind::Vector))
            {
                scheduleSnapshot(table, fmt::format(
                    "the column {} of the type {} is added without a default value and is not nullable", action.column.name,
                    new_column->type.toString()));
                return;
            }

            /// The numbers of the rows which the table has are given by MySQL.
            if (action.column_default.is_auto_increment)
            {
                scheduleSnapshot(table, fmt::format("the column {} is added with `AUTO_INCREMENT`", action.column.name));
                return;
            }

            /// A constant of the `TIMESTAMP` type is a time in the time zone of the session of the statement.
            if (action.column.type.kind == Kind::Timestamp && action.column_default.kind == ColumnDefaultValue::Kind::Literal)
            {
                scheduleSnapshot(table, fmt::format(
                    "the column {} is added with a default value which is a time in the time zone of the session", action.column.name));
                return;
            }

            /// A column which is dropped and added again by one statement has new values, and it is a column
            /// with the same name for the table in ClickHouse.
            const bool is_dropped = std::ranges::any_of(statement.actions, [&](const AlterAction & other)
            {
                return other.kind == AlterAction::Kind::DropColumn && equalsCaseInsensitive(other.column_name, action.column.name);
            });
            if (is_dropped)
            {
                scheduleSnapshot(table, fmt::format("the column {} is dropped and added again", action.column.name));
                return;
            }
        }

        if (action.column_default.kind != ColumnDefaultValue::Kind::Expression)
            continue;

        if (action.kind == AlterAction::Kind::AddColumn)
        {
            scheduleSnapshot(table, fmt::format(
                "the column {} is added with values which are calculated by MySQL", action.column.name));
            return;
        }

        /// A new expression of a generated column: MySQL calculates the values of all the rows again,
        /// and it is not told here whether the expression is the one which the column had.
        if (action.kind == AlterAction::Kind::ModifyColumn)
        {
            scheduleSnapshot(table, fmt::format(
                "the column {} is redefined with values which are calculated by MySQL", action.column.name));
            return;
        }
    }

    if (new_schema != old_schema)
    {
        try
        {
            for (const auto & column : new_schema.columns)
                ValueConverter converter(column);

            alterNestedTable(
                table, old_schema, new_schema, result.renamed_columns, statement.actions, statement_time, session_time_zone,
                statement_microseconds.value_or(0));
        }
        catch (const Exception & e)
        {
            /// A query has detached the table permanently between the steps: it is forgotten when the commands are processed.
            if (isTableRemoved(table))
            {
                LOG_INFO(log, "The change of the table {} is not applied: the table is detached permanently", table);
                return;
            }

            markTableBroken(table, fmt::format(
                "the change of the table cannot be applied to the table in ClickHouse: {}. The statement: {}", e.message(), query));
            return;
        }

        table_state.schema = new_schema;
        resetBuffer(table);
        state_is_changed = true;
        LOG_INFO(log, "The structure of the table {} is changed", table);
    }
}

void MySQLReplicationHandler::applyDropTable(const String & table)
{
    auto & table_state = state.tables.at(table);
    if (isCoveredBySnapshot(table_state))
        return;

    if (isInSnapshotWindow(table_state))
    {
        scheduleSnapshot(table, "the table was dropped in MySQL while it was read");
        return;
    }

    dropNestedTable(table);
    forgetTable(table);
    LOG_INFO(log, "The table {} is dropped", table);
}

void MySQLReplicationHandler::stopAllTables(const String & reason)
{
    Names tables_to_stop;
    for (const auto & [table, table_state] : state.tables)
    {
        if (table_state.status != TableState::Status::Replicating && table_state.status != TableState::Status::Snapshot)
            continue;
        /// The table was read from MySQL after the statement: it has what the statement has done.
        if (isCoveredBySnapshot(table_state))
            continue;
        tables_to_stop.push_back(table);
    }

    /// The tables do not have what MySQL has anymore, and they must not look as if they did.
    for (const auto & table : tables_to_stop)
        markTableBroken(table, reason);

    if (!tables_to_stop.empty())
        updateInfo();
}

void MySQLReplicationHandler::dropAllTables(std::string_view how)
{
    if (state.tables.empty())
        return;

    flush();
    LOG_INFO(log, "The database {} is {} in MySQL: all its tables are dropped", connection_parameters.database, how);
    Names tables;
    for (const auto & [table, _] : state.tables)
        tables.push_back(table);
    for (const auto & table : tables)
        applyDropTable(table);
    state_is_changed = true;
}

void MySQLReplicationHandler::applyRenameTable(const String & from, bool from_is_tracked, const String & to, bool to_is_ours)
{
    /// A table with a name which the engine uses for its own tables is not kept.
    const bool to_is_wanted = to_is_ours && isTableWanted(to) && !to.starts_with(temporary_table_prefix);

    /// The table with the new name was read from MySQL after this statement: it is what MySQL has under this name,
    /// and the table with the old name, if it is not such a one too, is not there under that name after the statement.
    if (to_is_wanted)
    {
        auto to_it = state.tables.find(to);
        if (to_it != state.tables.end() && isCoveredBySnapshot(to_it->second))
        {
            auto from_it = from_is_tracked ? state.tables.find(from) : state.tables.end();
            if (from_it != state.tables.end() && !isCoveredBySnapshot(from_it->second))
            {
                dropNestedTable(from);
                forgetTable(from);
            }
            return;
        }
    }

    if (from_is_tracked && state.tables.contains(from))
    {
        auto & from_state = state.tables.at(from);
        if (isCoveredBySnapshot(from_state))
            return;

        if (isInSnapshotWindow(from_state))
        {
            /// It is not known which of the two tables was read.
            scheduleSnapshot(from, "the table was renamed in MySQL while it was read");
            if (to_is_wanted)
                scheduleSnapshot(to, "the table was renamed in MySQL while it was read");
            return;
        }

        if (!to_is_wanted)
        {
            dropNestedTable(from);
            forgetTable(from);
            LOG_INFO(log, "The table {} is renamed to {} in MySQL, which is not replicated: the table is dropped", from, to);
            return;
        }

        /// A table override is for a name of a table. The table in ClickHouse was made with the override of its
        /// old name (or without one), so with the new name it is made anew, from what MySQL has under this name.
        if (tryGetTableOverride(from) != tryGetTableOverride(to))
        {
            dropNestedTable(from);
            dropNestedTable(to);
            forgetTable(from);
            scheduleSnapshot(to, "the table is renamed in MySQL, and the table override of its new name differs from the one of its old name");
            return;
        }

        TableState moved = from_state;

        /// The table with the new name can be there if the statement is applied again after a failure
        /// (then there is no table with the old name), or if what is known about it is outdated.
        if (tryGetNestedTable(from))
        {
            dropNestedTable(to);
            renameNestedTable(from, to);
        }

        forgetTable(from);
        resetBuffer(to);
        state.tables[to] = std::move(moved);
        state_is_changed = true;
        LOG_INFO(log, "The table {} is renamed to {}", from, to);
        return;
    }

    if (to_is_wanted)
    {
        auto it = state.tables.find(to);
        if (it != state.tables.end() && isCoveredBySnapshot(it->second))
            return;

        /// A table which was not replicated gets a name under which it is: its rows have to be read.
        dropNestedTable(to);
        scheduleSnapshot(to, "a table which was not replicated is renamed to it");
    }
}

void MySQLReplicationHandler::applyTruncateTable(const String & table)
{
    auto & table_state = state.tables.at(table);
    if (isCoveredBySnapshot(table_state) || table_state.status != TableState::Status::Replicating)
        return;

    if (isInSnapshotWindow(table_state))
    {
        scheduleSnapshot(table, "the table was truncated in MySQL while it was read");
        return;
    }

    executeInternalQuery(fmt::format("TRUNCATE TABLE {}.{}", backQuote(getDatabaseName()), backQuote(table)));
    resetBuffer(table);
    state_is_changed = true;
    LOG_INFO(log, "The table {} is truncated", table);
}

void MySQLReplicationHandler::processTableMap(TableMapEvent event)
{
    String & mapped_table = table_maps[event.table_id];
    mapped_table.clear();

    /// The tables which are not replicated are filtered out before anything of them is looked into.
    const bool lower_case = server_info.lower_case_table_names;
    const String our_database = lower_case ? Poco::toLower(connection_parameters.database) : connection_parameters.database;
    if ((lower_case ? Poco::toLower(event.schema) : event.schema) != our_database)
        return;

    const String table = normalizeTableName(event.table);
    auto it = state.tables.find(table);
    if (it == state.tables.end() || it->second.status != TableState::Status::Replicating || isCoveredBySnapshot(it->second))
        return;

    try
    {
        EventParser::parseTableMapColumns(event, server_info.is_mariadb);

        auto & buffer = getBuffer(table);
        if (!buffer.decoder || !buffer.decoder->matches(event))
            buffer.decoder.emplace(it->second.schema, event, server_info.collations, server_info.json_whole_doubles_with_fraction);

        mapped_table = table;
    }
    catch (const Exception & e)
    {
        markTableBroken(table, fmt::format(
            "the rows of the table in the binary log do not correspond to the structure of the table which is tracked: {}", e.message()));
    }
}

void MySQLReplicationHandler::processRows(const RowsEvent & event)
{
    /// The identifiers of the tables are valid until the end of the statement.
    SCOPE_EXIT({
        if (event.end_of_statement)
            table_maps.clear();
    });

    auto mapped = table_maps.find(event.table_id);
    if (mapped == table_maps.end())
    {
        if (event.table_id == dummy_table_id)
            return;
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "An event with rows refers to the table with the identifier {}, which was not described before it", event.table_id);
    }

    const String table = mapped->second;
    if (table.empty())
        return;

    /// The rows are in the table already, and the structure of the table can be the one after them.
    if (isAlreadyApplied())
        return;

    auto it = state.tables.find(table);
    if (it == state.tables.end() || it->second.status != TableState::Status::Replicating)
        return;

    if (!in_transaction)
        beginTransaction();

    auto & buffer = getBuffer(table);
    if (!buffer.decoder)
        return;

    if (event.partial_json)
    {
        markTableBroken(table,
            "the binary log has partial updates of JSON values (`binlog_row_value_options = PARTIAL_JSON`), which are not supported");
        return;
    }

    const size_t rows_before = buffer.rows();
    const size_t bytes_before = buffer.bytes();
    const size_t columns = buffer.columns.size();

    try
    {
        auto & is_deleted = assert_cast<ColumnUInt8 &>(*buffer.columns[columns - 2]).getData();
        auto & versions = assert_cast<ColumnUInt64 &>(*buffer.columns[columns - 1]).getData();
        auto & decoder = *buffer.decoder;

        PayloadReader in(event.rows);
        while (!in.eof())
        {
            switch (event.kind)
            {
                case RowsEvent::Kind::Write:
                    decoder.decodeRow(in, event.columns_present, buffer.columns);
                    is_deleted.push_back(static_cast<UInt8>(0));
                    versions.push_back(next_version);
                    ++next_version;
                    break;

                case RowsEvent::Kind::Delete:
                    decoder.decodeRow(in, event.columns_present, buffer.columns, &buffer.identity_columns);
                    is_deleted.push_back(static_cast<UInt8>(1));
                    versions.push_back(next_version);
                    ++next_version;
                    break;

                case RowsEvent::Kind::Update:
                {
                    /// The row before the update and the row after it. If the update has changed what identifies the row
                    /// in the table in ClickHouse, the old row is another row there and has to be deleted.
                    PayloadReader before = in;
                    identity_before.clear();
                    decoder.skipRow(in, event.columns_present, buffer.identity_columns, identity_before);

                    PayloadReader after = in;
                    identity_after.clear();
                    decoder.skipRow(in, event.columns_present_after, buffer.identity_columns, identity_after);

                    if (identity_before != identity_after)
                    {
                        decoder.decodeRow(before, event.columns_present, buffer.columns, &buffer.identity_columns);
                        is_deleted.push_back(static_cast<UInt8>(1));
                        versions.push_back(next_version);
                        ++next_version;
                    }

                    decoder.decodeRow(after, event.columns_present_after, buffer.columns);
                    is_deleted.push_back(static_cast<UInt8>(0));
                    versions.push_back(next_version);
                    ++next_version;
                    break;
                }
            }
        }
    }
    catch (const Exception & e)
    {
        /// The columns can have a part of a row, and a column of a row can have a part of a value (the mark of a value
        /// which is not `NULL` without the value): they are not put back to what they were. The table is stopped,
        /// and its buffer is dropped as a whole.
        resetBuffer(table);
        markTableBroken(table, fmt::format("the rows of the table cannot be read from the binary log: {}", e.message()));
        return;
    }

    const size_t rows = buffer.rows() - rows_before;
    buffer.transaction_rows += rows;
    buffered_rows += rows;
    /// The same measure as in `updateBufferedSizes`.
    const size_t bytes_after = buffer.bytes();
    buffered_bytes += bytes_after > bytes_before ? bytes_after - bytes_before : 0;
}

void MySQLReplicationHandler::processXAPrepare(const XAPrepareEvent & event)
{
    if (event.one_phase)
    {
        commitTransaction();
        return;
    }

    /// The rows of the transaction are put aside until it is committed or rolled back.
    PreparedTransaction prepared;
    prepared.gtid = current_gtid;
    prepared.file = group_begin_file;
    prepared.offset = group_begin_offset;

    Names broken;
    for (auto & [table, buffer] : buffers)
    {
        if (buffer.transaction_is_partially_written)
        {
            broken.push_back(table);
            continue;
        }

        const size_t rows = buffer.transaction_rows;
        if (!rows)
            continue;

        const size_t total = buffer.rows();
        MutableColumns tail;
        tail.reserve(buffer.columns.size());
        for (auto & column : buffer.columns)
        {
            tail.push_back(IColumn::mutate(column->cut(total - rows, rows)));
            column->popBack(rows);
        }

        buffer.transaction_rows = 0;
        prepared.rows.emplace(table, std::move(tail));
    }
    updateBufferedSizes();

    for (const auto & table : broken)
        markTableBroken(table,
            "a part of an XA transaction was written to the table before the transaction was prepared, "
            "because the transaction was larger than `materialized_mysql_max_bytes_in_buffer`");

    prepared_transactions[event.xid] = std::move(prepared);

    /// The transaction is not finished: it is not in the set of the applied transactions yet.
    finishGroup(/*keep_gtid_pending=*/ true);
}

void MySQLReplicationHandler::commitPreparedTransaction(const String & xid)
{
    auto it = prepared_transactions.find(xid);
    if (it == prepared_transactions.end())
    {
        /// The transaction was prepared before the replication has started, so its rows were neither in the tables
        /// when they were read nor in the binary log after that. It is not known which tables it has changed.
        LOG_WARNING(log,
            "The XA transaction {} is committed, while it was prepared before the replication has started: "
            "its changes are not known. All the tables will be read from MySQL again", xid);

        Names tables;
        for (const auto & [table, table_state] : state.tables)
            if (table_state.status == TableState::Status::Replicating)
                tables.push_back(table);
        for (const auto & table : tables)
            scheduleSnapshot(table, fmt::format("the XA transaction {} was prepared before the replication has started", xid));
        return;
    }

    for (auto & [table, rows] : it->second.rows)
    {
        auto table_state = state.tables.find(table);
        if (table_state == state.tables.end() || table_state->second.status != TableState::Status::Replicating)
            continue;

        auto & buffer = getBuffer(table);

        bool same_structure = rows.size() == buffer.columns.size();
        for (size_t i = 0; same_structure && i < rows.size(); ++i)
            same_structure = rows[i]->getName() == buffer.columns[i]->getName();

        if (!same_structure)
        {
            markTableBroken(table, fmt::format(
                "the structure of the table was changed between the preparation and the commit of the XA transaction {}", xid));
            continue;
        }

        /// The changes take effect now: they get the versions of this moment.
        const size_t count = rows.front()->size();
        auto & versions = assert_cast<ColumnUInt64 &>(*rows.back()).getData();
        for (auto & version : versions)
        {
            version = next_version;
            ++next_version;
        }

        for (size_t i = 0; i < rows.size(); ++i)
            buffer.columns[i]->insertRangeFrom(*rows[i], 0, count);
    }
    updateBufferedSizes();

    if (it->second.gtid)
        finished_position.gtid_set.add(*it->second.gtid);
    prepared_transactions.erase(it);
    ++transactions;
}

void MySQLReplicationHandler::rollbackPreparedTransaction(const String & xid)
{
    auto it = prepared_transactions.find(xid);
    if (it == prepared_transactions.end())
        return;

    if (it->second.gtid)
        finished_position.gtid_set.add(*it->second.gtid);
    prepared_transactions.erase(it);
}

void MySQLReplicationHandler::processTransactionPayload(const TransactionPayloadEvent & event)
{
    /// The events of a transaction which are written to the binary log as one compressed event.
    TransactionPayloadReader reader(event);
    while (true)
    {
        std::string_view data = reader.next();
        if (data.empty())
            break;

        const Event inner = parser.parseEmbedded(data);
        if (std::holds_alternative<TransactionPayloadEvent>(inner.body))
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "A TRANSACTION_PAYLOAD_EVENT inside of another one");

        processEvent(inner);

        /// A large transaction is written to the tables in parts.
        flushLargeTransaction();
    }
}

}

#endif
