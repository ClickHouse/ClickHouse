#include <Storages/MySQL/MySQLReplicationConnection.h>

#if USE_MYSQL

#include <Common/MapWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Databases/MySQL/MySQLDDLParser.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Poco/String.h>

#include <fmt/ranges.h>
#include <base/getFQDNOrHostName.h>

#include <mysqlxx/Connection.h>
#include <mysqlxx/Query.h>
#include <mysqlxx/UseQueryResult.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_MYSQL_VARIABLE;
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

namespace
{

constexpr UInt8 command_binlog_dump = 0x12;
constexpr UInt8 command_register_replica = 0x15;
constexpr UInt8 command_binlog_dump_gtid = 0x1E;

void writeLittleEndian(UInt64 value, size_t size, WriteBuffer & out)
{
    for (size_t i = 0; i < size; ++i)
        out.write(static_cast<char>(value >> (8 * i)));
}

/// The numbers of a version as one number: 8.0.36 is 80036.
UInt32 parseVersion(const String & version)
{
    UInt32 parts[3] = {0, 0, 0};
    size_t part = 0;
    for (char c : version)
    {
        if (isNumericASCII(c))
            parts[part] = parts[part] * 10 + (c - '0');
        else if (c == '.' && part < 2)
            ++part;
        else
            break;
    }
    return parts[0] * 10000 + parts[1] * 100 + parts[2];
}

String getValueOrEmpty(const std::optional<String> & value)
{
    return value ? *value : String{};
}

}

String quoteMySQLString(std::string_view value)
{
    String res;
    res.reserve(value.size() + 2);
    res += '\'';
    for (char c : value)
    {
        switch (c)
        {
            case '\0': res += "\\0"; break;
            case '\n': res += "\\n"; break;
            case '\r': res += "\\r"; break;
            case '\x1a': res += "\\Z"; break;
            case '\'': res += "\\'"; break;
            case '\\': res += "\\\\"; break;
            default: res += c; break;
        }
    }
    res += '\'';
    return res;
}

Connection::Connection(const ConnectionParameters & parameters_, UInt64 read_write_timeout)
    : parameters(parameters_)
    , connection(std::make_unique<mysqlxx::Connection>())
{
    connection->setInterruptible();
    connection->connect(
        parameters.database.c_str(),
        parameters.host.c_str(),
        parameters.user.c_str(),
        parameters.password.c_str(),
        parameters.port,
        "",
        parameters.ssl_params,
        static_cast<unsigned>(parameters.connect_timeout),
        static_cast<unsigned>(read_write_timeout ? read_write_timeout : parameters.read_write_timeout),
        /// A connection which is made again in the middle of a session has lost the state of the session:
        /// the transaction with the snapshot, the variables, the stream of the binary log.
        /*opt_reconnect=*/ false,
        parameters.enable_compression);

    /// The queries of the connection do not depend on the global `sql_mode` of the server: `quoteMySQLString` needs
    /// the session without `NO_BACKSLASH_ESCAPES`, the queries are written without `ANSI_QUOTES` and `PIPES_AS_CONCAT`,
    /// and `PAD_CHAR_TO_FULL_LENGTH` (MySQL 5.7) would make the values of `CHAR` which are read from the tables not the
    /// ones which are in the binary log. The statements from the binary log have their own `sql_mode`.
    execute("SET SESSION sql_mode = ''");
    /// The values of `TIMESTAMP` are returned in the time zone of the session.
    execute("SET time_zone = '+00:00'");
    /// The server must not give up while ClickHouse is busy writing what it has read.
    execute("SET SESSION net_write_timeout = 86400, net_read_timeout = 86400");
}

Connection::~Connection() = default;

void Connection::execute(const String & query)
{
    connection->query(query).execute();
}

void Connection::query(const String & query, const std::function<void(const mysqlxx::Row &)> & on_row)
{
    auto query_object = connection->query(query);
    auto result = query_object.use();
    while (auto row = result.fetch())
        on_row(row);
}

Connection::Rows Connection::query(const String & query)
{
    Rows rows;
    this->query(query, [&](const mysqlxx::Row & row)
    {
        Row values(row.size());
        for (size_t i = 0; i < row.size(); ++i)
        {
            auto value = row[i];
            if (!value.isNull())
                values[i].emplace(value.data(), value.size());
        }
        rows.push_back(std::move(values));
    });
    return rows;
}

std::optional<String> Connection::queryValue(const String & query)
{
    auto rows = this->query(query);
    if (rows.empty() || rows.front().empty())
        return {};
    return rows.front().front();
}

ServerInfo Connection::getServerInfo()
{
    ServerInfo info;

    info.version = getValueOrEmpty(queryValue("SELECT VERSION()"));
    info.is_mariadb = info.version.contains("MariaDB");
    info.version_number = parseVersion(info.version);

    for (const auto & row : query(
        "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('server_uuid', 'server_id', 'gtid_mode', 'lower_case_table_names', "
        "'binlog_checksum', 'log_bin', 'binlog_format', 'binlog_row_image', 'binlog_row_value_options', 'innodb_native_foreign_keys')"))
    {
        if (row.size() >= 2 && row[0])
            info.variables[Poco::toLower(*row[0])] = getValueOrEmpty(row[1]);
    }

    auto get_variable = [&](const char * name) -> String
    {
        auto it = info.variables.find(name);
        return it == info.variables.end() ? String{} : it->second;
    };

    /// MariaDB has no UUID of a server.
    info.identity = info.is_mariadb ? "server_id:" + get_variable("server_id") : get_variable("server_uuid");
    info.gtid_mode = !info.is_mariadb && Poco::toUpper(get_variable("gtid_mode")) == "ON";
    info.lower_case_table_names = !get_variable("lower_case_table_names").empty() && get_variable("lower_case_table_names") != "0";
    info.binlog_checksum = Poco::toUpper(get_variable("binlog_checksum")) == "CRC32" ? ChecksumAlgorithm::CRC32 : ChecksumAlgorithm::None;
    /// The servers without the variable have the foreign keys in the storage engine.
    const String native_foreign_keys = Poco::toUpper(get_variable("innodb_native_foreign_keys"));
    info.foreign_key_actions_are_logged = native_foreign_keys == "OFF" || native_foreign_keys == "0";

    /// The values of `JSON` are in the binary log in a binary form (MySQL since 5.7.8; in MariaDB it is a string),
    /// and their text must be the one which the server makes of them.
    if (!info.is_mariadb && parseVersion(info.version) >= 50708)
        info.json_whole_doubles_with_fraction = getValueOrEmpty(queryValue("SELECT JSON_ARRAY(1e0)")) == "[1.0]";

    for (const auto & row : query(
        "SELECT ID, CHARACTER_SET_NAME FROM information_schema.COLLATIONS WHERE ID IS NOT NULL AND CHARACTER_SET_NAME IS NOT NULL"))
    {
        if (row.size() >= 2 && row[0] && row[1])
            info.collations[parse<UInt32>(*row[0])] = getCharsetOfCollation(*row[1]);
    }

    return info;
}

void Connection::checkPrerequisites(const ServerInfo & info)
{
    Strings problems;

    /// A variable which the server does not have is not a problem: the versions differ in what is configurable.
    auto check = [&](const char * name, auto && is_good, const char * requirement)
    {
        auto it = info.variables.find(name);
        if (it != info.variables.end() && !is_good(Poco::toUpper(it->second)))
            problems.push_back(fmt::format("`{}` is '{}', {}", name, it->second, requirement));
    };

    check("log_bin", [](const String & value) { return value == "ON" || value == "1"; }, "the binary log has to be enabled");
    check("binlog_format", [](const String & value) { return value == "ROW"; }, "it has to be 'ROW'");
    check("binlog_row_image", [](const String & value) { return value == "FULL"; }, "it has to be 'FULL'");
    check("binlog_row_value_options", [](const String & value) { return !value.contains("PARTIAL_JSON"); }, "it must not have 'PARTIAL_JSON'");

    if (!problems.empty())
        throw Exception(ErrorCodes::ILLEGAL_MYSQL_VARIABLE,
            "The MySQL server {}:{} (version {}) is not configured in a way which allows the replication to ClickHouse: {}",
            parameters.host, parameters.port, info.version, fmt::join(problems, "; "));
}

Position Connection::getPosition(const ServerInfo & info)
{
    Position position;

    if (info.gtid_mode)
        position.gtid_set = getExecutedGTIDs();

    /// The statement was renamed in MySQL 8.2 and the old name was removed in 8.4.
    const bool new_statement = !info.is_mariadb && parseVersion(info.version) >= 80200;
    auto rows = query(new_statement ? "SHOW BINARY LOG STATUS" : "SHOW MASTER STATUS");
    if (rows.empty() || rows.front().size() < 2 || !rows.front()[0] || !rows.front()[1])
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The MySQL server {}:{} does not tell the position of its binary log: the binary log is not enabled",
            parameters.host, parameters.port);

    position.file = *rows.front()[0];
    position.offset = parse<UInt64>(*rows.front()[1]);
    return position;
}

GTIDSet Connection::getExecutedGTIDs()
{
    return GTIDSet::parse(getValueOrEmpty(queryValue("SELECT @@GLOBAL.gtid_executed")));
}

std::optional<Position> Connection::tryGetSnapshotPosition()
{
    Position position;
    bool has_offset = false;

    for (const auto & row : query("SHOW STATUS LIKE 'binlog_snapshot_%'"))
    {
        if (row.size() < 2 || !row[0] || !row[1])
            continue;

        const String name = Poco::toLower(*row[0]);
        if (name == "binlog_snapshot_file")
        {
            position.file = *row[1];
        }
        else if (name == "binlog_snapshot_position")
        {
            position.offset = parse<UInt64>(*row[1]);
            has_offset = true;
        }
    }

    if (position.file.empty() || !has_offset)
        return {};
    return position;
}

Names Connection::getTables()
{
    Names tables;
    for (const auto & row : query(fmt::format(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = {} AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
        quoteMySQLString(parameters.database))))
    {
        if (!row.empty() && row[0])
            tables.push_back(*row[0]);
    }
    return tables;
}

String Connection::getDatabaseCharset()
{
    auto charset = queryValue(fmt::format(
        "SELECT DEFAULT_CHARACTER_SET_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = {}", quoteMySQLString(parameters.database)));
    return charset ? getCharsetOfCollation(*charset) : String{};
}

MapWithMemoryTracking<String, FetchedTableSchema> Connection::getTableSchemas(const Names & tables, const ServerInfo & info)
{
    const bool case_insensitive_names = info.lower_case_table_names;
    MapWithMemoryTracking<String, FetchedTableSchema> res;

    /// With a short list of tables only they are asked about, otherwise it is the whole database.
    String filter = fmt::format("TABLE_SCHEMA = {}", quoteMySQLString(parameters.database));
    if (!tables.empty() && tables.size() <= 100)
    {
        filter += " AND TABLE_NAME IN (";
        for (size_t i = 0; i < tables.size(); ++i)
        {
            if (i)
                filter += ", ";
            filter += quoteMySQLString(tables[i]);
        }
        filter += ")";
    }

    /// The names are compared as the server compares them. A server which keeps the case of the names and compares
    /// them without it (`lower_case_table_names = 2`) returns `MixedCase` when it is asked about `mixedcase`.
    auto normalize = [&](const String & name) { return case_insensitive_names ? Poco::toLower(name) : name; };
    NameSet wanted;
    for (const auto & name : tables)
        wanted.insert(normalize(name));
    auto is_wanted = [&](const String & name) { return wanted.empty() || wanted.contains(normalize(name)); };

    for (const auto & row : query(fmt::format(
        "SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES WHERE {} AND TABLE_TYPE = 'BASE TABLE'", filter)))
    {
        if (row.size() < 2 || !row[0] || !is_wanted(*row[0]))
            continue;
        auto & table = res[*row[0]];
        if (row[1])
            table.schema.default_charset = getCharsetOfCollation(*row[1]);
    }

    for (const auto & row : query(fmt::format(
        "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, CHARACTER_SET_NAME "
        "FROM information_schema.COLUMNS WHERE {} ORDER BY TABLE_NAME, ORDINAL_POSITION", filter)))
    {
        if (row.size() < 5 || !row[0] || !row[1] || !row[2])
            continue;

        auto it = res.find(*row[0]);
        if (it == res.end())
            continue;
        auto & table = it->second;

        ColumnDefinition column;
        column.name = *row[1];
        column.nullable = !row[3] || Poco::toUpper(*row[3]) != "NO";

        try
        {
            column.type = parseColumnDataType(*row[2]);
        }
        catch (const Exception & e)
        {
            if (table.error.empty())
                table.error = fmt::format("the type {} of the column {} is not supported: {}", *row[2], column.name, e.message());
            continue;
        }

        if (column.type.isCharacter() && row[4])
            column.charset = getCharsetOfCollation(*row[4]);

        table.schema.columns.push_back(std::move(column));
    }

    /// The keys: the primary key and the unique keys (in the order of their names) whose columns are not nullable
    /// and which have no expressions in them.
    struct Key
    {
        Strings columns;
        bool usable = true;
    };
    MapWithMemoryTracking<String, MapWithMemoryTracking<String, Key>> keys;

    for (const auto & row : query(fmt::format(
        "SELECT TABLE_NAME, INDEX_NAME, COLUMN_NAME, NON_UNIQUE, NULLABLE "
        "FROM information_schema.STATISTICS WHERE {} ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX", filter)))
    {
        if (row.size() < 5 || !row[0] || !row[1])
            continue;
        if (!res.contains(*row[0]))
            continue;

        /// Only unique keys.
        if (!row[3] || *row[3] != "0")
            continue;

        auto & key = keys[*row[0]][*row[1]];
        if (!row[2] || (row[4] && Poco::toUpper(*row[4]) == "YES"))
            key.usable = false;
        else
            key.columns.push_back(*row[2]);
    }

    for (auto & [table_name, table] : res)
    {
        auto it = keys.find(table_name);
        if (it == keys.end())
            continue;

        auto & table_keys = it->second;
        VectorWithMemoryTracking<KeyCandidate> candidates;
        auto primary = table_keys.find("PRIMARY");
        if (primary != table_keys.end() && primary->second.usable)
            candidates.push_back(KeyCandidate{.name = "PRIMARY", .columns = primary->second.columns});

        for (auto & [key_name, key] : table_keys)
            if (key_name != "PRIMARY" && key.usable && !key.columns.empty())
                candidates.push_back(KeyCandidate{.name = key_name, .columns = key.columns});

        table.schema.chooseKey(candidates);
    }

    for (auto & [table_name, table] : res)
    {
        if (!table.error.empty())
            continue;

        if (table.schema.columns.empty())
            table.error = "the table has no columns";
        else if (table.schema.key_columns.empty())
            table.error = "the table has neither a primary key nor a unique key whose columns are not nullable";
    }

    /// The actions of the foreign keys change the rows of a table when the rows of another table are deleted or updated,
    /// and this server does not write such changes to the binary log: a table with them would not have these changes.
    if (!info.foreign_key_actions_are_logged)
    {
        Names tables_with_foreign_keys;
        for (const auto & row : query(fmt::format(
            "SELECT DISTINCT TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE {} AND REFERENCED_TABLE_NAME IS NOT NULL", filter)))
        {
            if (!row.empty() && row[0] && res.contains(*row[0]))
                tables_with_foreign_keys.push_back(*row[0]);
        }

        for (const auto & table_name : tables_with_foreign_keys)
        {
            auto & table = res.at(table_name);
            if (!table.error.empty())
                continue;

            /// The rules are read from the definition of the table: the table of the rules in `information_schema`
            /// is empty for a user without more privileges in MariaDB.
            String definition;
            for (const auto & row : query(fmt::format(
                "SHOW CREATE TABLE {}.{}", backQuoteMySQL(parameters.database), backQuoteMySQL(table_name))))
            {
                if (row.size() >= 2 && row[1])
                    definition = *row[1];
            }

            if (const String action = findForeignKeyAction(definition); !action.empty())
                table.error = fmt::format(
                    "the table has a foreign key with the action `{}`, which changes the rows of the table when the rows of another "
                    "table are deleted or updated. This server does not write such changes to the binary log (its storage engine "
                    "makes them), so the table would not have them. MySQL 9 writes them when its `innodb_native_foreign_keys` is off. "
                    "The table can be replicated if the foreign key is without such actions", action);
        }
    }

    return res;
}

void Connection::startBinlogDump(
    const ServerInfo & info, const Position & position, bool use_gtid, UInt32 server_id, const String & replica_uuid, UInt64 heartbeat_interval_ms)
{
    /// This replica understands the checksums of the events. The variables have two names: the newer versions
    /// of MySQL read the second one.
    execute("SET @master_binlog_checksum = @@global.binlog_checksum, @source_binlog_checksum = @@global.binlog_checksum");

    /// The server sends an event when there is nothing to send for this time, in nanoseconds:
    /// this is how a connection which is alive differs from a dead one.
    const UInt64 heartbeat_period = heartbeat_interval_ms * 1000000;
    execute(fmt::format("SET @master_heartbeat_period = {}, @source_heartbeat_period = {}", heartbeat_period, heartbeat_period));

    execute(fmt::format("SET @slave_uuid = {}, @replica_uuid = {}", quoteMySQLString(replica_uuid), quoteMySQLString(replica_uuid)));

    if (info.is_mariadb)
        execute("SET @mariadb_slave_capability = 4");

    {
        /// The registration makes the replica visible in `SHOW REPLICAS`.
        String host = getFQDNOrHostName();
        if (host.size() > 255)
            host.resize(255);

        WriteBufferFromOwnString out;
        writeLittleEndian(server_id, 4, out);
        out.write(static_cast<char>(host.size()));
        out.write(host.data(), host.size());
        out.write('\0'); /// No user.
        out.write('\0'); /// No password.
        writeLittleEndian(0, 2, out); /// No port.
        writeLittleEndian(0, 4, out);
        writeLittleEndian(0, 4, out);

        connection->sendCommand(command_register_replica, out.str());
        connection->readPacket();
    }

    WriteBufferFromOwnString out;
    if (use_gtid)
    {
        const String encoded_set = position.gtid_set.encode();
        writeLittleEndian(0, 2, out); /// Flags.
        writeLittleEndian(server_id, 4, out);
        writeLittleEndian(0, 4, out); /// No name of a file: the server finds the place by the set.
        writeLittleEndian(4, 8, out);
        writeLittleEndian(encoded_set.size(), 4, out);
        out.write(encoded_set.data(), encoded_set.size());
        connection->sendCommand(command_binlog_dump_gtid, out.str());
    }
    else
    {
        if (position.file.empty() || position.offset > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Cannot read the binary log from the position {}:{}", position.file, position.offset);

        writeLittleEndian(std::max<UInt64>(position.offset, 4), 4, out);
        writeLittleEndian(0, 2, out); /// Flags.
        writeLittleEndian(server_id, 4, out);
        out.write(position.file.data(), position.file.size());
        connection->sendCommand(command_binlog_dump, out.str());
    }
}

std::string_view Connection::readBinlogEvent()
{
    std::string_view packet = connection->readPacket();
    if (packet.empty())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "An empty packet in the stream of the binary log");

    const UInt8 status = static_cast<UInt8>(packet[0]);
    if (status == 0)
        return packet.substr(1);

    /// The end of the stream.
    if (status == 0xFE && packet.size() < 9)
        return {};

    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
        "An unexpected packet in the stream of the binary log: it begins with the byte {}", static_cast<UInt32>(status));
}

}

}

#endif
