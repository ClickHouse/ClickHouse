#include <Storages/MySQL/MySQLReplicationState.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>

#include <sstream>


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

/// The files of the binary log are named with a common prefix and a number: `binlog.000042`.
bool splitBinlogFileName(const String & file, String & prefix, UInt64 & number)
{
    const size_t dot = file.rfind('.');
    if (dot == String::npos || dot + 1 == file.size())
        return false;

    number = 0;
    for (size_t i = dot + 1; i < file.size(); ++i)
    {
        if (!isNumericASCII(file[i]) || i - dot > 18)
            return false;
        number = number * 10 + (file[i] - '0');
    }

    prefix = file.substr(0, dot);
    return true;
}

Poco::JSON::Object positionToJSON(const Position & position, bool use_gtid)
{
    Poco::JSON::Object object;
    if (use_gtid)
        object.set("gtid_set", position.gtid_set.toString());
    object.set("file", position.file);
    object.set("offset", position.offset);
    return object;
}

Position positionFromJSON(const Poco::JSON::Object::Ptr & object)
{
    Position position;
    if (object->has("gtid_set"))
        position.gtid_set = GTIDSet::parse(object->getValue<String>("gtid_set"));
    position.file = object->optValue<String>("file", "");
    position.offset = object->optValue<UInt64>("offset", 0);
    return position;
}

TableState::Status statusFromString(const String & status)
{
    if (status == "snapshot")
        return TableState::Status::Snapshot;
    if (status == "replicating")
        return TableState::Status::Replicating;
    if (status == "broken")
        return TableState::Status::Broken;
    if (status == "skipped")
        return TableState::Status::Skipped;
    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Unknown status '{}' of a table", status);
}

}

String Position::toString(bool use_gtid) const
{
    if (use_gtid)
        return gtid_set.toString();
    return fmt::format("{}:{}", file, offset);
}

int compareFilePositions(const String & left_file, UInt64 left_offset, const String & right_file, UInt64 right_offset)
{
    if (left_file == right_file)
        return left_offset < right_offset ? -1 : (left_offset > right_offset ? 1 : 0);

    String left_prefix;
    String right_prefix;
    UInt64 left_number = 0;
    UInt64 right_number = 0;
    if (!splitBinlogFileName(left_file, left_prefix, left_number) || !splitBinlogFileName(right_file, right_prefix, right_number)
        || left_prefix != right_prefix)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Cannot compare the positions in the files '{}' and '{}' of the binary log: they are not from one sequence of files",
            left_file, right_file);

    return left_number < right_number ? -1 : 1;
}

const char * TableState::statusToString(Status status)
{
    switch (status)
    {
        case Status::Snapshot: return "snapshot";
        case Status::Replicating: return "replicating";
        case Status::Broken: return "broken";
        case Status::Skipped: return "skipped";
    }
    UNREACHABLE();
}

String ReplicationState::toJSON() const
{
    Poco::JSON::Object object;
    object.set("format_version", format_version);
    object.set("use_gtid", use_gtid);
    object.set("server_identity", server_identity);
    object.set("mysql_database", mysql_database);
    object.set("position", positionToJSON(position, use_gtid));
    object.set("next_version", next_version);
    object.set("database_charset", database_charset);

    if (applied_position)
    {
        object.set("applied_position", positionToJSON(*applied_position, use_gtid));
        Poco::JSON::Array xids;
        for (const auto & xid : prepared_xids)
            xids.add(xid);
        object.set("prepared_xids", xids);
    }

    if (!tables_of_unfinished_rename.empty())
    {
        Poco::JSON::Array names;
        for (const auto & name : tables_of_unfinished_rename)
            names.add(name);
        object.set("tables_of_unfinished_rename", names);
    }

    Poco::JSON::Object tables_object;
    for (const auto & [name, table] : tables)
    {
        Poco::JSON::Object table_object;
        table_object.set("status", String(TableState::statusToString(table.status)));
        if (!table.message.empty())
            table_object.set("message", table.message);

        Poco::JSON::Parser parser;
        table_object.set("schema", parser.parse(table.schema.toJSON()));

        if (table.snapshot_begin)
            table_object.set("snapshot_begin", positionToJSON(*table.snapshot_begin, use_gtid));
        if (table.snapshot_end)
            table_object.set("snapshot_end", positionToJSON(*table.snapshot_end, use_gtid));

        tables_object.set(name, table_object);
    }
    object.set("tables", tables_object);

    std::ostringstream out; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    out.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(object, out, 1);
    return out.str();
}

ReplicationState ReplicationState::fromJSON(const String & json)
{
    ReplicationState res;

    try
    {
        Poco::JSON::Parser parser;
        auto object = parser.parse(json).extract<Poco::JSON::Object::Ptr>();

        const UInt32 version = object->getValue<UInt32>("format_version");
        if (version != format_version)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "The saved state of the replication has the version {} of the format, while this version of ClickHouse supports the version {}",
                version, format_version);

        res.use_gtid = object->getValue<bool>("use_gtid");
        res.server_identity = object->optValue<String>("server_identity", "");
        res.mysql_database = object->getValue<String>("mysql_database");
        res.position = positionFromJSON(object->getObject("position"));
        res.next_version = object->getValue<UInt64>("next_version");
        res.database_charset = object->optValue<String>("database_charset", "");

        if (object->has("applied_position"))
        {
            res.applied_position = positionFromJSON(object->getObject("applied_position"));
            if (auto xids = object->getArray("prepared_xids"))
                for (size_t i = 0; i < xids->size(); ++i)
                    res.prepared_xids.push_back(xids->getElement<String>(static_cast<unsigned>(i)));
        }

        if (auto names = object->getArray("tables_of_unfinished_rename"))
            for (size_t i = 0; i < names->size(); ++i)
                res.tables_of_unfinished_rename.push_back(names->getElement<String>(static_cast<unsigned>(i)));

        auto tables_object = object->getObject("tables");
        for (const auto & name : tables_object->getNames())
        {
            auto table_object = tables_object->getObject(name);
            TableState table;
            table.status = statusFromString(table_object->getValue<String>("status"));
            table.message = table_object->optValue<String>("message", "");

            std::ostringstream schema; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
            schema.exceptions(std::ios::failbit);
            Poco::JSON::Stringifier::stringify(table_object->getObject("schema"), schema);
            table.schema = TableSchema::fromJSON(schema.str());

            if (table_object->has("snapshot_begin"))
                table.snapshot_begin = positionFromJSON(table_object->getObject("snapshot_begin"));
            if (table_object->has("snapshot_end"))
                table.snapshot_end = positionFromJSON(table_object->getObject("snapshot_end"));

            res.tables.emplace(name, std::move(table));
        }
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Cannot read the saved state of the replication from MySQL: {}", e.displayText());
    }

    return res;
}

}

}
