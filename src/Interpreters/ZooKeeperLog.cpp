#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Interpreters/ZooKeeperLog.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Interpreters/QueryLog.h>
#include <Poco/Net/IPAddress.h>
#include <Common/IPv6ToBinary.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ZooKeeper/SystemTablesDataTypes.h>

namespace DB
{


DataTypePtr getCoordinationErrorCodesEnumType()
{
    return make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
            {
                {"ZOK",                         static_cast<Int8>(Coordination::Error::ZOK)},

                {"ZSYSTEMERROR",                static_cast<Int8>(Coordination::Error::ZSYSTEMERROR)},
                {"ZRUNTIMEINCONSISTENCY",       static_cast<Int8>(Coordination::Error::ZRUNTIMEINCONSISTENCY)},
                {"ZDATAINCONSISTENCY",          static_cast<Int8>(Coordination::Error::ZDATAINCONSISTENCY)},
                {"ZCONNECTIONLOSS",             static_cast<Int8>(Coordination::Error::ZCONNECTIONLOSS)},
                {"ZMARSHALLINGERROR",           static_cast<Int8>(Coordination::Error::ZMARSHALLINGERROR)},
                {"ZUNIMPLEMENTED",              static_cast<Int8>(Coordination::Error::ZUNIMPLEMENTED)},
                {"ZOPERATIONTIMEOUT",           static_cast<Int8>(Coordination::Error::ZOPERATIONTIMEOUT)},
                {"ZBADARGUMENTS",               static_cast<Int8>(Coordination::Error::ZBADARGUMENTS)},
                {"ZINVALIDSTATE",               static_cast<Int8>(Coordination::Error::ZINVALIDSTATE)},

                {"ZAPIERROR",                   static_cast<Int8>(Coordination::Error::ZAPIERROR)},
                {"ZNONODE",                     static_cast<Int8>(Coordination::Error::ZNONODE)},
                {"ZNOAUTH",                     static_cast<Int8>(Coordination::Error::ZNOAUTH)},
                {"ZBADVERSION",                 static_cast<Int8>(Coordination::Error::ZBADVERSION)},
                {"ZNOCHILDRENFOREPHEMERALS",    static_cast<Int8>(Coordination::Error::ZNOCHILDRENFOREPHEMERALS)},
                {"ZNODEEXISTS",                 static_cast<Int8>(Coordination::Error::ZNODEEXISTS)},
                {"ZNOTEMPTY",                   static_cast<Int8>(Coordination::Error::ZNOTEMPTY)},
                {"ZSESSIONEXPIRED",             static_cast<Int8>(Coordination::Error::ZSESSIONEXPIRED)},
                {"ZINVALIDCALLBACK",            static_cast<Int8>(Coordination::Error::ZINVALIDCALLBACK)},
                {"ZINVALIDACL",                 static_cast<Int8>(Coordination::Error::ZINVALIDACL)},
                {"ZAUTHFAILED",                 static_cast<Int8>(Coordination::Error::ZAUTHFAILED)},
                {"ZCLOSING",                    static_cast<Int8>(Coordination::Error::ZCLOSING)},
                {"ZNOTHING",                    static_cast<Int8>(Coordination::Error::ZNOTHING)},
                {"ZSESSIONMOVED",               static_cast<Int8>(Coordination::Error::ZSESSIONMOVED)},
                {"ZNOTREADONLY",                static_cast<Int8>(Coordination::Error::ZNOTREADONLY)},
            });
}

ColumnsDescription ZooKeeperLogElement::getColumnsDescription()
{
    auto type_enum = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
            {
                {"Request",         static_cast<Int8>(REQUEST)},
                {"Response",        static_cast<Int8>(RESPONSE)},
                {"Finalize",        static_cast<Int8>(FINALIZE)},
            });

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"type", std::move(type_enum), "Event type in the ZooKeeper client. Can have one of the following values: Request — The request has been sent, Response — The response was received, Finalize — The connection is lost, no response was received."},
        {"event_date", make_intrusive<DataTypeDate>(), "The date when the event happened."},
        {"event_time", make_intrusive<DataTypeDateTime64>(6), "The date and time when the event happened."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "The ID of the thread executed this request."},
        {"query_id", make_intrusive<DataTypeString>(), "The ID of a query in scope of which this request was executed."},
        {"address", DataTypeFactory::instance().get("IPv6"), "IP address of ZooKeeper server that was used to make the request."},
        {"port", make_intrusive<DataTypeUInt16>(), "The port of ZooKeeper server that was used to make the request."},
        {"session_id", make_intrusive<DataTypeInt64>(), "The session ID that the ZooKeeper server sets for each connection."},
        {"duration_microseconds", make_intrusive<DataTypeUInt64>(), "The time taken by ZooKeeper to execute the request."},

        {"xid", make_intrusive<DataTypeInt64>(), "The ID of the request within the session. This is usually a sequential request number. It is the same for the request row and the paired response/finalize row."},
        {"has_watch", make_intrusive<DataTypeUInt8>(), "The request whether the watch has been set."},
        {"op_num", Coordination::SystemTablesDataTypes::operationEnum(), "The type of request or response."},
        {"path", make_intrusive<DataTypeString>(), "The path to the ZooKeeper node specified in the request, or an empty string if the request not requires specifying a path."},

        {"data", make_intrusive<DataTypeString>(), "The data written to the ZooKeeper node (for the SET and CREATE requests — what the request wanted to write, for the response to the GET request — what was read) or an empty string."},

        {"is_ephemeral", make_intrusive<DataTypeUInt8>(), "Is the ZooKeeper node being created as an ephemeral."},
        {"is_sequential", make_intrusive<DataTypeUInt8>(), "Is the ZooKeeper node being created as a sequential."},

        {"version", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt32>()), "The version of the ZooKeeper node that the request expects when executing. This is supported for CHECK, SET, REMOVE requests (is relevant -1 if the request does not check the version or NULL for other requests that do not support version checking)."},

        {"requests_size", make_intrusive<DataTypeUInt32>(), "The number of requests included in the multi request (this is a special request that consists of several consecutive ordinary requests and executes them atomically). All requests included in multi request will have the same xid."},
        {"request_idx", make_intrusive<DataTypeUInt32>(), "The number of the request included in multi request (for multi request — 0, then in order from 1)."},

        {"zxid", make_intrusive<DataTypeInt64>(), "ZooKeeper transaction ID. The serial number issued by the ZooKeeper server in response to a successfully executed request (0 if the request was not executed/returned an error/the client does not know whether the request was executed)."},
        {"error", make_intrusive<DataTypeNullable>(Coordination::SystemTablesDataTypes::errorCodeEnum()), "Error code. Can have many values, here are just some of them: ZOK — The request was executed successfully, ZCONNECTIONLOSS — The connection was lost, ZOPERATIONTIMEOUT — The request execution timeout has expired, ZSESSIONEXPIRED — The session has expired, NULL — The request is completed."},

        {"watch_type", make_intrusive<DataTypeNullable>(Coordination::SystemTablesDataTypes::watchEventTypeEnum()), "The type of the watch event (for responses with op_num = Watch), for the remaining responses: NULL."},
        {"watch_state", make_intrusive<DataTypeNullable>(Coordination::SystemTablesDataTypes::watchStateEnum()), "The status of the watch event (for responses with op_num = Watch), for the remaining responses: NULL."},

        {"path_created", make_intrusive<DataTypeString>(), "The path to the created ZooKeeper node (for responses to the CREATE request), may differ from the path if the node is created as a sequential."},

        {"stat_czxid", make_intrusive<DataTypeInt64>(), "The zxid of the change that caused this ZooKeeper node to be created."},
        {"stat_mzxid", make_intrusive<DataTypeInt64>(), "The zxid of the change that last modified this ZooKeeper node."},
        {"stat_pzxid", make_intrusive<DataTypeInt64>(), "The transaction ID of the change that last modified children of this ZooKeeper node."},
        {"stat_version", make_intrusive<DataTypeInt32>(), "The number of changes to the data of this ZooKeeper node."},
        {"stat_cversion", make_intrusive<DataTypeInt32>(), "The number of changes to the children of this ZooKeeper node."},
        {"stat_dataLength", make_intrusive<DataTypeInt32>(), "The length of the data field of this ZooKeeper node."},
        {"stat_numChildren", make_intrusive<DataTypeInt32>(), "The number of children of this ZooKeeper node."},

        {"children", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The list of child ZooKeeper nodes (for responses to LIST request)."},
    };
}

void ZooKeeperLogElement::appendToBlock(MutableColumns & columns) const
{
    chassert(type != UNKNOWN);
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(type);
    ++i;
    auto event_time_seconds = event_time / 1000000;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time_seconds).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(thread_id);
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insertData(IPv6ToBinary(address.host()).data(), 16);
    ++i;
    columns[i]->insert(address.port());
    ++i;
    columns[i]->insert(session_id);
    ++i;
    columns[i]->insert(duration_microseconds);
    ++i;

    columns[i]->insert(xid);
    ++i;
    columns[i]->insert(has_watch);
    ++i;
    columns[i]->insert(op_num);
    ++i;
    columns[i]->insert(path);
    ++i;

    columns[i]->insert(data);
    ++i;

    columns[i]->insert(is_ephemeral);
    ++i;
    columns[i]->insert(is_sequential);
    ++i;

    columns[i]->insert(version ? Field(*version) : Field());
    ++i;

    columns[i]->insert(requests_size);
    ++i;
    columns[i]->insert(request_idx);
    ++i;

    columns[i]->insert(zxid);
    ++i;
    columns[i]->insert(error ? Field(*error) : Field());
    ++i;

    columns[i]->insert(watch_type ? Field(*watch_type) : Field());
    ++i;
    columns[i]->insert(watch_state ? Field(*watch_state) : Field());
    ++i;

    columns[i]->insert(path_created);
    ++i;

    columns[i]->insert(stat.czxid);
    ++i;
    columns[i]->insert(stat.mzxid);
    ++i;
    columns[i]->insert(stat.pzxid);
    ++i;
    columns[i]->insert(stat.version);
    ++i;
    columns[i]->insert(stat.cversion);
    ++i;
    columns[i]->insert(stat.dataLength);
    ++i;
    columns[i]->insert(stat.numChildren);
    ++i;

    Array children_array;
    for (const auto & c : children)
        children_array.emplace_back(c);
    columns[i]->insert(children_array);
    ++i;
}

}
