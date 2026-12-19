#include <Interpreters/ZooKeeperConnectionLog.h>

#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Poco/NumberParser.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUTImpl.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>


namespace DB
{

ColumnsDescription ZooKeeperConnectionLogElement::getColumnsDescription()
{
    auto type_enum = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Connected",         static_cast<Int8>(EventType::Connected)},
            {"Disconnected",    static_cast<Int8>(EventType::Disconnected)},
        });

    DataTypeEnum16::Values feature_flags_enum_values;
    feature_flags_enum_values.reserve(magic_enum::enum_count<KeeperFeatureFlag>());
    for (const auto & [feature_flag, feature_flag_string] : magic_enum::enum_entries<KeeperFeatureFlag>())
        feature_flags_enum_values.push_back(std::pair{std::string{feature_flag_string}, static_cast<Int16>(feature_flag)});

    auto feature_flags_enum = make_intrusive<DataTypeEnum16>(std::move(feature_flags_enum_values));

    return ColumnsDescription{
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server which is connected to or disconnected from ZooKeeper."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"type", std::move(type_enum), "The type of the event. Possible values: Connected, Disconnected."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the entry."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Time of the entry"},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Time of the entry with microseconds precision."},
        {"name", make_intrusive<DataTypeString>(), "ZooKeeper cluster's name."},
        {"host", make_intrusive<DataTypeString>(), "The hostname/IP of the ZooKeeper node that ClickHouse connected to or disconnected from."},
        {"port", make_intrusive<DataTypeUInt16>(), "The port of the ZooKeeper node that ClickHouse connected to or disconnected from."},
        {"index", make_intrusive<DataTypeUInt8>(), "The index of the ZooKeeper node that ClickHouse connected to or disconnected from. The index is from ZooKeeper config."},
        {"client_id", make_intrusive<DataTypeInt64>(), "Session id of the connection."},
        {"keeper_api_version", make_intrusive<DataTypeUInt8>(), "Keeper API version."},
        {"enabled_feature_flags", make_intrusive<DataTypeArray>(std::move(feature_flags_enum)), "Feature flags which are enabled. Only applicable to ClickHouse Keeper."},
        {"availability_zone", make_intrusive<DataTypeString>(), "Availability zone"},
        {"reason", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Reason for the connection or disconnection."}, // Updated field
    };
}

void ZooKeeperConnectionLog::addConnected(const std::string_view name, const zkutil::ZooKeeper & zookeeper, const std::string_view reason)
{
    addWithEventType(ZooKeeperConnectionLogElement::EventType::Connected, name, zookeeper, reason);
}

void ZooKeeperConnectionLog::addDisconnected(
    const std::string_view name, const zkutil::ZooKeeper & zookeeper, const std::string_view reason)
{
    addWithEventType(ZooKeeperConnectionLogElement::EventType::Disconnected, name, zookeeper, reason);
}

Array ZooKeeperConnectionLog::getEnabledFeatureFlags(const zkutil::ZooKeeper& zookeeper)
{
    Array enabled_feature_flags;
    const auto * feature_flags = zookeeper.getKeeperFeatureFlags();
    if (feature_flags)
    {
        for (const auto & feature_flag : magic_enum::enum_values<KeeperFeatureFlag>())
        {
            if (feature_flags->isEnabled(feature_flag))
            {
                enabled_feature_flags.push_back(feature_flag);
            }
        }
    }
    return enabled_feature_flags;
}

void ZooKeeperConnectionLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(event_type);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(event_time_microseconds);
    ++i;

    columns[i]->insert(cluster_name);
    ++i;
    columns[i]->insert(host);
    ++i;
    columns[i]->insert(port);
    ++i;

    if (index)
    {
        columns[i]->insert(index);
        ++i;
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
    }

    columns[i]->insert(client_id);
    ++i;
    columns[i]->insert(keeper_api_version);
    ++i;
    columns[i]->insert(enabled_feature_flags);
    ++i;
    columns[i]->insert(availability_zone);
    ++i;
    columns[i]->insert(reason);
    ++i;
}

void ZooKeeperConnectionLog::addWithEventType(
    ZooKeeperConnectionLogElement::EventType type,
    const std::string_view name,
    const zkutil::ZooKeeper & zookeeper,
    const std::string_view reason)
{
    add([&](ZooKeeperConnectionLogElement & element)
    {
    element.event_type = type;

    std::chrono::time_point<std::chrono::system_clock> current_time = std::chrono::system_clock::now();
    element.event_time = timeInSeconds(current_time);
    element.event_time_microseconds = timeInMicroseconds(current_time);

    element.cluster_name = name;

    const auto host_port = zookeeper.getConnectedHostPort();
    if (!host_port.empty())
    {
        const auto offset = host_port.find_last_of(':');
        element.host = host_port.substr(0, offset);
        element.port = static_cast<UInt16>(Poco::NumberParser::parseUnsigned(host_port.substr(offset + 1)));
    }
    const auto maybe_index = zookeeper.getConnectedHostIdx();
    chassert(maybe_index.has_value(), "Already connected ZooKeeper host index is not set");
    element.index = *maybe_index;
    element.keeper_api_version = 0;
    element.client_id = zookeeper.getClientID();
    element.enabled_feature_flags = getEnabledFeatureFlags(zookeeper);
    element.availability_zone = zookeeper.getConnectedHostAvailabilityZone();
    element.reason = reason;
    });
}
}
