#include <Interpreters/Context.h>
#include <Core/AccurateComparison.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Storages/System/StorageSystemZooKeeperInfo.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>
#include <Poco/NumberParser.h>
#include <Common/logger_useful.h>
#include <base/find_symbols.h>
#include <Common/DNSResolver.h>
#include <Common/NameResolutionFilter.h>
#include <Common/isLocalAddress.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <Poco/Net/StreamSocket.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_NUMBER;
}

/// ZooKeeper 3.6+ prints a `mntr` metric that is not a Java `long` or `int` (with `PrometheusMetricsProvider`, every metric)
/// with `Double.toString`, which always has a `.`: `5.7692`, `5.0`, `1.2345678E7`. The fractional part is dropped.
static UInt64 parseMntrValue(std::string_view value)
{
    if (!value.contains('.'))
        return parse<UInt64>(value);

    UInt64 result = 0;
    if (!accurate::convertNumeric<Float64, UInt64, /*strict=*/ false>(parse<Float64>(value), result))
        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Cannot parse '{}' from the mntr response: expected a non-negative number", value);
    return result;
}

ColumnsDescription StorageSystemZooKeeperInfo::getColumnsDescription()
{
    DataTypeEnum16::Values feature_flags_enum_values;
    feature_flags_enum_values.reserve(magic_enum::enum_count<KeeperFeatureFlag>());
    for (const auto & [feature_flag, feature_flag_string] : magic_enum::enum_entries<KeeperFeatureFlag>())
        feature_flags_enum_values.push_back(std::pair{std::string{feature_flag_string}, static_cast<Int16>(feature_flag)});

    auto feature_flags_enum = std::make_shared<DataTypeEnum16>(std::move(feature_flags_enum_values));

    return ColumnsDescription
    {
        /* 0 */ {"zookeeper_cluster_name", std::make_shared<DataTypeString>(), "ZooKeeper cluster's name."},
        /* 1 */ {"host", std::make_shared<DataTypeString>(), "The hostname/IP of the ZooKeeper node that ClickHouse connected to."},
        /* 2 */ {"port", std::make_shared<DataTypeUInt16>(), "The port of the ZooKeeper node that ClickHouse connected to."},
        /* 3 */ {"index", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt8>()), "The index of the ZooKeeper node that ClickHouse connected to. The index is from ZooKeeper config. If not connected, this column is NULL."},
        /* 4 */ {"is_connected", std::make_shared<DataTypeUInt8>(), "Is the zookeeper connected."},

        /// isro command
        /* 5 */ {"is_readonly", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt8>()), "Is readonly."},

        /// mntr command
        /* 6 */ {"version", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()), "The ZooKeeper version."},
        /* 7 */ {"avg_latency", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The average latency."},
        /* 8 */ {"max_latency", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The max latency."},
        /* 9 */ {"min_latency", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The min latency."},
        /* 10 */ {"packets_received", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The number of packets received."},
        /* 11 */ {"packets_sent", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The number of packets sent."},
        /* 12 */ {"outstanding_requests", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The number of outstanding requests."},
        /* 13 */ {"server_state", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>()), "Server state."},
        /* 14 */ {"is_leader", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt8>()), "Is this zookeeper leader."},
        /* 15 */ {"znode_count", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The znode count."},
        /* 16 */ {"watch_count", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The watch count."},
        /* 17 */ {"ephemerals_count", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ephemerals count."},
        /* 18 */ {"approximate_data_size", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The approximate data size."},
        /* 19 */ {"followers", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The followers of the leader. This field is only exposed by the leader."},
        /* 20 */ {"synced_followers", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The synced followers of the leader. This field is only exposed by the leader."},
        /* 21 */ {"pending_syncs", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The pending syncs of the leader. This field is only exposed by the leader."},
        /* 22 */ {"open_file_descriptor_count", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The open file descriptor count. Only available on Unix platforms."},
        /* 23 */ {"max_file_descriptor_count", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The max file descriptor count. Only available on Unix platforms."},


        ///srvr command
        /* 24 */ {"connections", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper connections."},
        /* 25 */ {"outstanding", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper outstanding."},
        /* 26 */ {"zxid", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()), "The ZooKeeper zxid."},
        /* 27 */ {"node_count", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper node count."},


        /// dirs command
        /* 28 */ {"snapshot_dir_size", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper snapshot directory size."},
        /* 29 */ {"log_dir_size", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper log directory size."},


        /// lgif command
        /* 30 */ {"first_log_idx", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper first log index."},
        /* 31 */ {"first_log_term", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper first log term."},
        /* 32 */ {"last_log_idx", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper last log index."},
        /* 33 */ {"last_log_term", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper last log term."},
        /* 34 */ {"last_committed_idx", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper last committed index."},
        /* 35 */ {"leader_committed_log_idx", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper leader committed log index."},
        /* 36 */ {"target_committed_log_idx", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper target committed log index."},
        /* 37 */ {"last_snapshot_idx", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The ZooKeeper last snapshot index."},
    };
}

static std::map<std::string_view, std::string_view> getTokens(std::string_view response, std::string_view separator)
{
    std::vector<std::string_view> result_split;
    splitInto<'\n'>(result_split, response);

    std::map<std::string_view, std::string_view> responses_map;
    for (auto line : result_split)
    {
        auto pos = line.rfind(separator);
        if (pos != std::string_view::npos)
        {
            std::string_view key = line.substr(0, pos);
            std::string_view value = line.substr(pos + separator.size());
            responses_map[key] = value;
        }
    }
    return responses_map;
}

void StorageSystemZooKeeperInfo::fillData(MutableColumns & res_columns, ContextPtr context,
                                                    const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto zk = context->getZooKeeper();
    auto zookeepers = context->getAuxiliaryZooKeepers();

    zookeepers[zk->getArgs().zookeeper_name] = zk;

    auto insert_defaults = [&](size_t first, size_t last)
    {
        for (size_t i = first; i <= last; ++i)
            res_columns[i]->insertDefault();
    };

    for (const auto & elem : zookeepers)
    {
        auto zookeeper = elem.second;
        zkutil::ZooKeeperArgs zk_args = zookeeper->getArgs();

        for (unsigned int index = 0;index < zk_args.hosts.size();++index)
        {
            const auto & host_port = zk_args.hosts[index];
            if (host_port.empty())
                continue;

            size_t offset = host_port.find_last_of(':');
            String host = host_port.substr(0, offset);
            String port_string = host_port.substr(offset + 1);
            UInt16 port = static_cast<UInt16>(Poco::NumberParser::parseUnsigned(port_string));

            res_columns[0]->insert(elem.first);
            res_columns[1]->insert(host);
            res_columns[2]->insert(port);
            res_columns[3]->insert(index);

            /// ruok command
            auto ruok_output = sendFourLetterCommand(host, port, "ruok", zk_args);
            if (ruok_output.has_value())
            {
                if (ruok_output.value() == "imok")
                    res_columns[4]->insert(true);
                else
                    res_columns[4]->insert(false);
            }
            else
                res_columns[4]->insertDefault();


            /// isro command
            /// The server will respond with "ro" if in read-only mode or "rw" if not in read-only mode.
            auto isro_output = sendFourLetterCommand(host, port, "isro", zk_args);
            if (isro_output.has_value())
                res_columns[5]->insert(isro_output.value() == "ro");
            else
                res_columns[5]->insertDefault();


            /// mntr command
            auto mntr_output_expected = sendFourLetterCommand(host, port, "mntr", zk_args);
            if (mntr_output_expected.has_value())
            {
                const String & mntr_output = mntr_output_expected.value();
                auto mntr_responses_map = getTokens(mntr_output, "\t");

                /// /* 6 */{"version", std::make_shared<DataTypeString>(), "The ZooKeeper version."},
                if (const auto it = mntr_responses_map.find("zk_version"); it != mntr_responses_map.end())
                    res_columns[6]->insert(it->second);
                else
                    res_columns[6]->insertDefault();

                // /* 7 */ {"avg_latency", std::make_shared<DataTypeUInt64>(), "The average latency."},
                if (const auto it = mntr_responses_map.find("zk_avg_latency"); it != mntr_responses_map.end())
                    res_columns[7]->insert(parseMntrValue(it->second));
                else
                    res_columns[7]->insertDefault();

                // /* 8 */ {"max_latency", std::make_shared<DataTypeUInt64>(), "The max latency."},
                if (const auto it = mntr_responses_map.find("zk_max_latency"); it != mntr_responses_map.end())
                    res_columns[8]->insert(parseMntrValue(it->second));
                else
                    res_columns[8]->insertDefault();

                //  /* 9 */ {"min_latency", std::make_shared<DataTypeUInt64>(), "The min latency."},
                if (const auto it = mntr_responses_map.find("zk_min_latency"); it != mntr_responses_map.end())
                    res_columns[9]->insert(parseMntrValue(it->second));
                else
                    res_columns[9]->insertDefault();

                // /* 10 */ {"packets_received", std::make_shared<DataTypeUInt64>(), "The number of packets received."},
                if (const auto it = mntr_responses_map.find("zk_packets_received"); it != mntr_responses_map.end())
                    res_columns[10]->insert(parseMntrValue(it->second));
                else
                    res_columns[10]->insertDefault();

                // /* 11 */ {"packets_sent", std::make_shared<DataTypeUInt64>(), "The number of packets sent."},
                if (const auto it = mntr_responses_map.find("zk_packets_sent"); it != mntr_responses_map.end())
                    res_columns[11]->insert(parseMntrValue(it->second));
                else
                    res_columns[11]->insertDefault();

                // /* 12 */ {"outstanding_requests", std::make_shared<DataTypeUInt64>(), "The number of outstanding requests."},
                if (const auto it = mntr_responses_map.find("zk_outstanding_requests"); it != mntr_responses_map.end())
                    res_columns[12]->insert(parseMntrValue(it->second));
                else
                    res_columns[12]->insertDefault();

                // /* 13 */ {"server_state", std::make_shared<DataTypeString>(), "Server state."},
                if (const auto it = mntr_responses_map.find("zk_server_state"); it != mntr_responses_map.end())
                    res_columns[13]->insert(it->second);
                else
                    res_columns[13]->insertDefault();

                ///* 14 */ {"is_leader", std::make_shared<DataTypeUInt8>(), "Is this zookeeper leader."},
                /// ClickHouse Keeper reports a leader with no responding voting followers, like an observer, as `standalone`.
                /// Only the leader reports `zk_synced_followers`.
                if (const auto it = mntr_responses_map.find("zk_server_state"); it != mntr_responses_map.end())
                    res_columns[14]->insert(it->second == "leader" || mntr_responses_map.contains("zk_synced_followers"));
                else
                    res_columns[14]->insertDefault();

                ///* 15 */ {"znode_count", std::make_shared<DataTypeUInt64>(), "The znode count."},
                if (const auto it = mntr_responses_map.find("zk_znode_count"); it != mntr_responses_map.end())
                    res_columns[15]->insert(parseMntrValue(it->second));
                else
                    res_columns[15]->insertDefault();

                // /* 16 */ {"watch_count", std::make_shared<DataTypeUInt64>(), "The watch count."},
                if (const auto it = mntr_responses_map.find("zk_watch_count"); it != mntr_responses_map.end())
                    res_columns[16]->insert(parseMntrValue(it->second));
                else
                    res_columns[16]->insertDefault();

                // /* 17 */ {"ephemerals_count", std::make_shared<DataTypeUInt64>(), "The ephemerals count."},
                if (const auto it = mntr_responses_map.find("zk_ephemerals_count"); it != mntr_responses_map.end())
                    res_columns[17]->insert(parseMntrValue(it->second));
                else
                    res_columns[17]->insertDefault();

                // /* 18 */ {"approximate_data_size", std::make_shared<DataTypeUInt64>(), "The approximate data size."},
                if (const auto it = mntr_responses_map.find("zk_approximate_data_size"); it != mntr_responses_map.end())
                    res_columns[18]->insert(parseMntrValue(it->second));
                else
                    res_columns[18]->insertDefault();

                // /* 19 */ {"followers", std::make_shared<DataTypeUInt64>(), "The followers of the leader. This field is only exposed by the leader."},
                if (const auto it = mntr_responses_map.find("zk_followers"); it != mntr_responses_map.end())
                    res_columns[19]->insert(parseMntrValue(it->second));
                else
                    res_columns[19]->insertDefault();

                // /* 20 */ {"synced_followers", std::make_shared<DataTypeUInt64>(), "The synced followers of the leader. This field is only exposed by the leader."},
                if (const auto it = mntr_responses_map.find("zk_synced_followers"); it != mntr_responses_map.end())
                    res_columns[20]->insert(parseMntrValue(it->second));
                else
                    res_columns[20]->insertDefault();

                // /* 21 */ {"pending_syncs", std::make_shared<DataTypeUInt64>(), "The pending syncs of the leader. This field is only exposed by the leader."},
                if (const auto it = mntr_responses_map.find("zk_pending_syncs"); it != mntr_responses_map.end())
                    res_columns[21]->insert(parseMntrValue(it->second));
                else
                    res_columns[21]->insertDefault();

                /// Keeper and ZooKeeper report -1 (`-1.0` with the Prometheus metrics provider) for an unknown file descriptor count.
                /// Otherwise the values are unsigned: `max_file_descriptor_count` is printed as a `size_t`
                /// and equals 2^64 - 1 (`RLIM_INFINITY`) when the limit is unlimited, so it must not be parsed as `Int64`.
                auto insert_if_non_negative = [](IColumn & column, std::string_view value)
                {
                    if (value == "-1" || value == "-1.0")
                        column.insertDefault();
                    else
                        column.insert(parseMntrValue(value));
                };

                // /* 22 */ {"open_file_descriptor_count", std::make_shared<DataTypeUInt64>(), "The open file descriptor count. Only available on Unix platforms."},
                if (const auto it = mntr_responses_map.find("zk_open_file_descriptor_count"); it != mntr_responses_map.end())
                    insert_if_non_negative(*res_columns[22], it->second);
                else
                    res_columns[22]->insertDefault();

                // /* 23 */ {"max_file_descriptor_count", std::make_shared<DataTypeUInt64>(), "The max file descriptor count. Only available on Unix platforms."},
                if (const auto it = mntr_responses_map.find("zk_max_file_descriptor_count"); it != mntr_responses_map.end())
                    insert_if_non_negative(*res_columns[23], it->second);
                else
                    res_columns[23]->insertDefault();
            }
            else
                insert_defaults(6, 23);

            /// srvr command
            auto srvr_output_expected = sendFourLetterCommand(host, port, "srvr", zk_args);
            if (srvr_output_expected.has_value())
            {
                const String & srvr_output = srvr_output_expected.value();
                auto srvr_responses_map = getTokens(srvr_output, ": ");

                ///* 24 */ {"connections", std::make_shared<DataTypeUInt64>(), "The ZooKeeper connections."},
                if (const auto it = srvr_responses_map.find("Connections"); it != srvr_responses_map.end())
                    res_columns[24]->insert(parse<UInt64>(it->second));
                else
                    res_columns[24]->insertDefault();

                ///* 25 */ {"outstanding", std::make_shared<DataTypeUInt64>(), "The ZooKeeper outstanding."},
                if (const auto it = srvr_responses_map.find("Outstanding"); it != srvr_responses_map.end())
                    res_columns[25]->insert(parse<UInt64>(it->second));
                else
                    res_columns[25]->insertDefault();

                //* 26 */ {"zxid", std::make_shared<DataTypeInt64>(), "The ZooKeeper zxid."},
                if (const auto it = srvr_responses_map.find("Zxid"); it != srvr_responses_map.end())
                {
                    std::string_view zxid = it->second;
                    if (zxid.size() <= 2 || !zxid.starts_with("0x"))
                        throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER,
                            "Cannot parse Zxid '{}' from the srvr response of {}:{}: expected a hexadecimal number with the 0x prefix",
                            zxid, host, port);
                    res_columns[26]->insert(parseIntInBase<16, Int64>(zxid.substr(2)));
                }
                else
                    res_columns[26]->insertDefault();

                //* 27 */ {"node_count", std::make_shared<DataTypeUInt64>(), "The ZooKeeper node count."},
                if (const auto it = srvr_responses_map.find("Node count"); it != srvr_responses_map.end())
                    res_columns[27]->insert(parse<UInt64>(it->second));
                else
                    res_columns[27]->insertDefault();
            }
            else
                insert_defaults(24, 27);


            /// dirs command
            auto dirs_output_expected = sendFourLetterCommand(host, port, "dirs", zk_args);
            if (dirs_output_expected.has_value())
            {
                const String & dirs_output = dirs_output_expected.value();
                auto dirs_responses_map = getTokens(dirs_output, ": ");

                //* 28 */ {"snapshot_dir_size", std::make_shared<DataTypeUInt64>(), "The ZooKeeper snapshot directory size."},
                if (const auto it = dirs_responses_map.find("snapshot_dir_size"); it != dirs_responses_map.end())
                    res_columns[28]->insert(parse<UInt64>(it->second));
                else
                    res_columns[28]->insertDefault();

                //* 29 */ {"log_dir_size", std::make_shared<DataTypeUInt64>(), "The ZooKeeper log directory size."},
                if (const auto it = dirs_responses_map.find("log_dir_size"); it != dirs_responses_map.end())
                    res_columns[29]->insert(parse<UInt64>(it->second));
                else
                    res_columns[29]->insertDefault();
            }
            else
                insert_defaults(28, 29);

            /// lgif command
            auto lgif_output_expected = sendFourLetterCommand(host, port, "lgif", zk_args);
            if (lgif_output_expected.has_value())
            {
                const String & lgif_output = lgif_output_expected.value();
                auto lgif_responses_map = getTokens(lgif_output, "\t");

                // /* 30 */ {"first_log_idx", std::make_shared<DataTypeUInt64>(), "The ZooKeeper first log index."},
                if (const auto it = lgif_responses_map.find("first_log_idx"); it != lgif_responses_map.end())
                    res_columns[30]->insert(parse<UInt64>(it->second));
                else
                    res_columns[30]->insertDefault();

                // /* 31 */ {"first_log_term", std::make_shared<DataTypeUInt64>(), "The ZooKeeper first log term."},
                if (const auto it = lgif_responses_map.find("first_log_term"); it != lgif_responses_map.end())
                    res_columns[31]->insert(parse<UInt64>(it->second));
                else
                    res_columns[31]->insertDefault();

                // /* 32 */ {"last_log_idx", std::make_shared<DataTypeUInt64>(), "The ZooKeeper last log index."},
                if (const auto it = lgif_responses_map.find("last_log_idx"); it != lgif_responses_map.end())
                    res_columns[32]->insert(parse<UInt64>(it->second));
                else
                    res_columns[32]->insertDefault();

                // /* 33 */ {"last_log_term", std::make_shared<DataTypeUInt64>(), "The ZooKeeper last log term."},
                if (const auto it = lgif_responses_map.find("last_log_term"); it != lgif_responses_map.end())
                    res_columns[33]->insert(parse<UInt64>(it->second));
                else
                    res_columns[33]->insertDefault();

                // /* 34 */ {"last_committed_idx", std::make_shared<DataTypeUInt64>(), "The ZooKeeper last committed index."},
                if (const auto it = lgif_responses_map.find("last_committed_log_idx"); it != lgif_responses_map.end())
                    res_columns[34]->insert(parse<UInt64>(it->second));
                else
                    res_columns[34]->insertDefault();

                // /* 35 */ {"leader_committed_log_idx", std::make_shared<DataTypeUInt64>(), "The ZooKeeper leader committed log index."},
                if (const auto it = lgif_responses_map.find("leader_committed_log_idx"); it != lgif_responses_map.end())
                    res_columns[35]->insert(parse<UInt64>(it->second));
                else
                    res_columns[35]->insertDefault();

                // /* 36 */ {"target_committed_log_idx", std::make_shared<DataTypeUInt64>(), "The ZooKeeper target committed log index."},
                if (const auto it = lgif_responses_map.find("target_committed_log_idx"); it != lgif_responses_map.end())
                    res_columns[36]->insert(parse<UInt64>(it->second));
                else
                    res_columns[36]->insertDefault();

                // /* 37 */ {"last_snapshot_idx", std::make_shared<DataTypeUInt64>(), "The ZooKeeper last snapshot index."},
                if (const auto it = lgif_responses_map.find("last_snapshot_idx"); it != lgif_responses_map.end())
                    res_columns[37]->insert(parse<UInt64>(it->second));
                else
                    res_columns[37]->insertDefault();
            }
            else
                insert_defaults(30, 37);
        }
    }
}


std::expected<String,String> StorageSystemZooKeeperInfo::sendFourLetterCommand(const String & host, UInt16 port, std::string_view command, const zkutil::ZooKeeperArgs & zk_args) const
{
    Poco::Net::StreamSocket socket;

    String response;
    try
    {
        /// The host of a ZooKeeper node from the server configuration.
        NameResolutionFilter::InternalScope internal_scope;
        auto address = DNSResolver::instance().resolveAddress(host, port);
        socket = Poco::Net::StreamSocket();
        socket.connect(address, Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(zk_args.connection_timeout_ms) * 1000));
        const Poco::Timespan operation_timeout(static_cast<Poco::Timespan::TimeDiff>(zk_args.operation_timeout_ms) * 1000);
        socket.setReceiveTimeout(operation_timeout);
        socket.setSendTimeout(operation_timeout);
        socket.setNoDelay(true);

        auto in = std::make_shared<ReadBufferFromPocoSocket>(socket);
        auto out = std::make_shared<AutoCanceledWriteBuffer<WriteBufferFromPocoSocket>>(socket);

        int32_t res = 0;
        std::memcpy(&res, command.data(), sizeof(int32_t));
        /// keep consistent with Coordination::read method by changing big endian to little endian.
        int32_t cmd_int = std::byteswap(res);

        Coordination::write(cmd_int,*out);
        out->next();

        readStringUntilEOF(response,*in);
    }
    catch (...)
    {
        /// Remove this possibly stale entry from the DNS cache, so that the next read of this table
        /// resolves the host again instead of retrying a dead address until the cache is refreshed.
        DNSResolver::instance().removeHostFromCache(host);

        LOG_INFO(getLogger("StorageSystemZooKeeperInfo"), "Exception  {} ", getCurrentExceptionMessage(true));
        return std::unexpected(getCurrentExceptionMessage(true));
    }

    return response;
}


}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemZooKeeperInfo) }
