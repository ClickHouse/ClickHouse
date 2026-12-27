#include <Storages/StorageDistributedMergeTree.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Client/ConnectionPool.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Core/Settings.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/IAST.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/DistributedCreateLocalPlan.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/MergeTree/Distributed/DistributedMergeTreeRemoteIO.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageDummy.h>
#include <Storages/buildQueryTreeForShard.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Common/NetException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>

#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/split.hpp>

#include <set>
#include <tuple>


namespace DB
{

namespace Setting
{
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsUInt64 distributed_connections_pool_size;
    extern const SettingsString distributed_merge_tree_parts_to_read;
    extern const SettingsBool distributed_merge_tree_read_with_remote_io;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 select_sequential_consistency;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 distributed_placement_groups;
    extern const MergeTreeSettingsString distributed_placement_key;
    extern const MergeTreeSettingsString distributed_queries_cluster;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_REPLICA_HAS_PART;
    extern const int NO_SUCH_DATA_PART;
}

namespace
{

/// The value of the `distributed_merge_tree_parts_to_read` setting is the path of the table in Keeper (so the other tables
/// of the query do not take it for themselves), a line feed, and the parts: their names separated by commas, or `@` and a number
/// of a list of parts that is kept in memory (for the plan that this replica makes for its own parts).
constexpr char PARTS_SEPARATOR = ',';
/// A part on a disk that is shared between the replicas is followed by the disk and the path of the part on it.
constexpr char PART_PLACE_SEPARATOR = '\t';
constexpr char LOCAL_PARTS_MARK = '@';

/// The text of the query for another replica: with the secrets and with all identifiers quoted, as for the shards of a `Distributed` table.
String formatQueryForReplica(const ASTPtr & ast)
{
    WriteBufferFromOwnString buf;
    IAST::FormatSettings format_settings(
        /*one_line=*/ true,
        /*identifier_quoting_rule=*/ IdentifierQuotingRule::Always,
        /*identifier_quoting_style=*/ IdentifierQuotingStyle::Backticks,
        /*show_secrets=*/ true);
    ast->format(buf, format_settings);
    return buf.str();
}

size_t countTableExpressions(const QueryTreeNodePtr & query_tree)
{
    size_t res = 0;

    VectorWithMemoryTracking<const IQueryTreeNode *> nodes_to_visit{query_tree.get()};
    while (!nodes_to_visit.empty())
    {
        const auto * node = nodes_to_visit.back();
        nodes_to_visit.pop_back();

        const auto type = node->getNodeType();
        if (type == QueryTreeNodeType::TABLE || type == QueryTreeNodeType::TABLE_FUNCTION)
            ++res;

        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_visit.push_back(child.get());
    }

    return res;
}

/// The query for the replica whose table is `table_id_of_replica`: the query of this replica with the table replaced.
QueryTreeNodePtr buildQueryTreeForReplica(
    const SelectQueryInfo & query_info, const StorageSnapshotPtr & storage_snapshot, const StorageID & table_id_of_replica)
{
    const auto & query_context = query_info.planner_context->getQueryContext();

    const auto column_options = GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
    const auto columns = storage_snapshot->getColumns(column_options);

    auto storage = std::make_shared<StorageDummy>(table_id_of_replica, ColumnsDescription{columns});
    auto table_node = std::make_shared<TableNode>(std::move(storage), query_context);

    if (const auto * query_table_node = query_info.table_expression->as<TableNode>())
        if (const auto & modifiers = query_table_node->getTableExpressionModifiers())
            table_node->setTableExpressionModifiers(*modifiers);

    table_node->setAlias(query_info.table_expression->getAlias());

    auto query_tree = query_info.query_tree->cloneAndReplace(query_info.table_expression, std::move(table_node));
    inlineAliasColumns(query_tree);

    return buildQueryTreeForShard(query_info.planner_context, query_tree, /*allow_global_join_for_right_table=*/ false);
}

}


bool StorageDistributedMergeTree::hasAllParts() const
{
    std::lock_guard lock(state_mutex);
    auto parts_lock = readLockParts();

    for (const auto & [partition_id, parts] : common_parts)
        for (const auto & [info, name] : parts)
            if (!isDropMarker(info) && !getPartIfExistsUnlocked(info, {DataPartState::Active}, parts_lock))
                return false;

    return true;
}

bool StorageDistributedMergeTree::shouldProcessQueryOnOtherReplicas(
    const ContextPtr & query_context, QueryProcessingStage::Enum to_stage, const SelectQueryInfo & query_info) const
{
    const auto & settings = query_context->getSettingsRef();

    if (to_stage < QueryProcessingStage::WithMergeableState)
        return false;

    /// The query is sent by another replica (or it is a plan of this replica for its own parts): it processes local parts.
    if (!settings[Setting::distributed_merge_tree_parts_to_read].value.empty())
        return false;

    if (settings[Setting::distributed_merge_tree_read_with_remote_io])
        return false;

    if (query_context->getCurrentTransaction() || query_info.isStream())
        return false;

    /// The rows of different parts are merged by a query with `FINAL`, and the parts are on different replicas.
    if (query_info.isFinal())
        return false;

    /// The query is sent to the other replicas as a whole. If it reads from other tables as well (a join, a subquery),
    /// every replica would read them, and the result is defined in the way of the `Distributed` tables, which is not
    /// what is expected of a query to one table. Such a query is processed by this replica.
    if (!query_info.query_tree || !query_info.table_expression || !query_info.planner_context
        || !query_info.table_expression->as<TableNode>() || countTableExpressions(query_info.query_tree) != 1)
        return false;

    return !hasAllParts();
}

QueryProcessingStage::Enum StorageDistributedMergeTree::getQueryProcessingStage(
    ContextPtr query_context, QueryProcessingStage::Enum to_stage, const StorageSnapshotPtr & storage_snapshot, SelectQueryInfo & query_info) const
{
    if (shouldProcessQueryOnOtherReplicas(query_context, to_stage, query_info))
        return QueryProcessingStage::WithMergeableState;

    return MergeTreeData::getQueryProcessingStage(query_context, to_stage, storage_snapshot, query_info);
}

MergeTreeData::DataPartsVector StorageDistributedMergeTree::getPartsToProcessForAnotherReplica(const String & parts)
{
    if (parts.starts_with(LOCAL_PARTS_MARK))
    {
        const UInt64 id = parse<UInt64>(parts.substr(1));

        std::lock_guard lock(local_parts_to_process_mutex);
        auto it = local_parts_to_process.find(id);
        if (it == local_parts_to_process.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "There is no list of parts {} of the table {} for the `distributed_merge_tree_parts_to_read` setting",
                id, getStorageID().getNameForLogs());
        return it->second;
    }

    Strings part_names;
    if (!parts.empty())
        boost::split(part_names, parts, [](char c) { return c == PARTS_SEPARATOR; });

    DataPartsVector res;
    res.reserve(part_names.size());

    for (const auto & part_name_and_place : part_names)
    {
        /// A part on a disk that is shared between the replicas is processed by any replica: it reads the part from the disk.
        if (part_name_and_place.contains(PART_PLACE_SEPARATOR))
        {
            Strings fields;
            boost::split(fields, part_name_and_place, [](char c) { return c == PART_PLACE_SEPARATOR; });
            if (fields.size() != 3)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "A part on a shared disk in the `distributed_merge_tree_parts_to_read` setting must be a name, a disk and a path");

            /// This replica can have the part too: it has written the part, or it has fetched it.
            auto part = getPartIfExists(fields[0], {DataPartState::Active, DataPartState::Outdated});
            if (!part)
                part = tryGetSharedDiskPartByPlace(fields[0], fields[1], fields[2]);
            if (!part)
                throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                    "The replica {} of the table {} cannot read the part {} that it is asked to process from the disk {}: "
                    "the part was removed. The query has to be repeated", replica_name, getStorageID().getNameForLogs(), fields[0], fields[1]);

            res.push_back(std::move(part));
            continue;
        }

        const String & part_name = part_name_and_place;

        /// The replica that has sent the query has decided what to read by the common set of parts as it was at some moment.
        /// A part could be replaced after that: then it is outdated, and it is still on the disk for some time.
        auto part = getPartIfExists(part_name, {DataPartState::Active, DataPartState::Outdated});
        if (!part)
        {
            /// The replica that has sent the query can know about a part that an `INSERT` of this replica is adding right now.
            waitForPartBeingAdded(part_name, /*until_in_working_set=*/ true);
            part = getPartIfExists(part_name, {DataPartState::Active, DataPartState::Outdated});
        }
        if (!part)
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                "The replica {} of the table {} does not have the part {} that it is asked to process: the part was removed. "
                "The query has to be repeated", replica_name, getStorageID().getNameForLogs(), part_name);

        res.push_back(std::move(part));
    }

    return res;
}

bool StorageDistributedMergeTree::isPlacementForFewReplicas() const
{
    const auto settings = getSettings();
    return (*settings)[MergeTreeSetting::distributed_placement_groups] != 0
        || parseDistributedMergeTreePlacementKey((*settings)[MergeTreeSetting::distributed_placement_key].value) != DistributedMergeTreePlacementKey::Part;
}

StorageDistributedMergeTree::DividedParts StorageDistributedMergeTree::chooseFewestReplicasToAsk(
    const Replicas & replicas_snapshot, const VectorWithMemoryTracking<RemotePartToRead> & parts, const NameSet & replicas_without_connection) const
{
    /// The working replicas that have the parts, and the parts of each.
    MapWithMemoryTracking<String, VectorWithMemoryTracking<size_t>> parts_of_replicas;

    /// A replica to which a request has failed recently is asked only for the parts that no other replica has:
    /// most probably it has stopped, and it takes time to find it out for every query.
    const NameSet recently_unreachable = recently_unreachable_replicas->get();
    Strings replicas_of_last_resort;

    for (size_t i = 0; i < parts.size(); ++i)
    {
        bool has_replica = false;
        replicas_of_last_resort.clear();

        for (const auto & name : parts[i].replicas)
        {
            if (!replicas_snapshot.tryGetActive(name) || replicas_without_connection.contains(name))
                continue;

            if (recently_unreachable.contains(name))
            {
                replicas_of_last_resort.push_back(name);
                continue;
            }

            parts_of_replicas[name].push_back(i);
            has_replica = true;
        }

        if (!has_replica)
        {
            for (const auto & name : replicas_of_last_resort)
            {
                parts_of_replicas[name].push_back(i);
                has_replica = true;
            }
        }

        if (!has_replica)
            throw Exception(ErrorCodes::NO_REPLICA_HAS_PART,
                "No working replica has the part {} of the table {}: it is registered on the replicas [{}]{}",
                parts[i].name, getStorageID().getNameForLogs(), fmt::join(parts[i].replicas, ", "),
                replicas_without_connection.empty()
                    ? ""
                    : fmt::format(", and there is no connection to the replicas [{}]", fmt::join(replicas_without_connection, ", ")));
    }

    /// The replica that has the most of the remaining parts is taken, until every part has a replica.
    /// It is the greedy solution of the set cover problem: the number of replicas is close to the minimum.
    DividedParts res;
    VectorWithMemoryTracking<bool> is_assigned(parts.size(), false);
    size_t num_assigned = 0;

    while (num_assigned < parts.size())
    {
        const String * best_replica = nullptr;
        size_t best_count = 0;

        for (const auto & [name, part_indexes] : parts_of_replicas)
        {
            const size_t count = static_cast<size_t>(std::ranges::count_if(part_indexes, [&](size_t i) { return !is_assigned[i]; }));
            if (count > best_count)
            {
                best_replica = &name;
                best_count = count;
            }
        }

        chassert(best_replica);

        ReplicaToAsk replica_to_ask;
        replica_to_ask.replica = replicas_snapshot.tryGetActive(*best_replica);
        for (size_t i : parts_of_replicas.at(*best_replica))
        {
            if (is_assigned[i])
                continue;

            is_assigned[i] = true;
            ++num_assigned;
            replica_to_ask.parts.push_back(parts[i].name);
        }

        res.replicas.push_back(std::move(replica_to_ask));
    }

    return res;
}

StorageDistributedMergeTree::DividedParts StorageDistributedMergeTree::chooseReplicasToAsk(
    const Replicas & replicas_snapshot, const PartsToRead & parts_to_read, const NameSet & replicas_without_connection) const
{
    /// The parts of this replica are not divided then, see `read`.
    if (isPlacementForFewReplicas())
        return chooseFewestReplicasToAsk(replicas_snapshot, parts_to_read.remote, replicas_without_connection);

    /// A replica to which a request has failed recently is asked only for the parts that no other replica has:
    /// most probably it has stopped, and it takes time to find it out for every query.
    const NameSet recently_unreachable = recently_unreachable_replicas->get();

    /// The parts are taken from the largest to the smallest, and each is given to the replica that has it
    /// and has the fewest rows to process so far: the replicas get about the same number of rows.
    struct PartToDivide
    {
        UInt64 rows = 0;
        /// The index in `parts_to_read.local_of_other_replicas` or in `parts_to_read.remote`.
        bool is_local = false;
        size_t index = 0;
    };

    VectorWithMemoryTracking<PartToDivide> parts;
    parts.reserve(parts_to_read.remote.size() + parts_to_read.local_of_other_replicas.size());
    for (size_t i = 0; i < parts_to_read.remote.size(); ++i)
        parts.push_back(PartToDivide{.rows = std::max<UInt64>(parts_to_read.remote[i].rows, 1), .is_local = false, .index = i});
    for (size_t i = 0; i < parts_to_read.local_of_other_replicas.size(); ++i)
        parts.push_back(PartToDivide{
            .rows = std::max<UInt64>(parts_to_read.local_of_other_replicas[i].part->rows_count, 1), .is_local = true, .index = i});

    std::sort(parts.begin(), parts.end(), [](const PartToDivide & left, const PartToDivide & right)
    {
        return std::tie(right.rows, left.is_local, left.index) < std::tie(left.rows, right.is_local, right.index);
    });

    /// The rows that this replica processes in any case.
    UInt64 rows_of_this_replica = 0;
    for (const auto & part : parts_to_read.local)
        rows_of_this_replica += part->rows_count;

    struct PartsOfReplica
    {
        UInt64 rows = 0;
        Strings parts;
    };
    MapWithMemoryTracking<String, PartsOfReplica> parts_of_replicas;

    /// A part on a shared disk can be processed by every working replica: these are the replicas by the number of rows
    /// they have got so far, to take the one with the fewest.
    std::set<std::pair<UInt64, String>> all_replicas_by_rows;
    const bool has_parts_on_shared_disks = std::ranges::any_of(
        parts_to_read.local_of_other_replicas, [](const auto & part) { return part.is_on_shared_disk; });
    if (has_parts_on_shared_disks)
    {
        for (const auto & [name, state] : replicas_snapshot.replicas)
            if (name != replica_name && !state.inactive_since_ms && !replicas_without_connection.contains(name) && !recently_unreachable.contains(name))
                all_replicas_by_rows.emplace(0, name);
    }

    auto give_part = [&](const String & name, const String & part_name, UInt64 rows)
    {
        auto & parts_of_replica = parts_of_replicas[name];
        if (has_parts_on_shared_disks)
        {
            auto it = all_replicas_by_rows.find({parts_of_replica.rows, name});
            if (it != all_replicas_by_rows.end())
            {
                all_replicas_by_rows.erase(it);
                all_replicas_by_rows.emplace(parts_of_replica.rows + rows, name);
            }
        }
        parts_of_replica.rows += rows;
        parts_of_replica.parts.push_back(part_name);
    };

    DividedParts res;
    Strings replicas_of_last_resort;

    for (const auto & part : parts)
    {
        if (part.is_local && parts_to_read.local_of_other_replicas[part.index].is_on_shared_disk)
        {
            const auto & shared_part = parts_to_read.local_of_other_replicas[part.index].part;
            if (all_replicas_by_rows.empty() || rows_of_this_replica <= all_replicas_by_rows.begin()->first)
            {
                res.local.push_back(shared_part);
                rows_of_this_replica += part.rows;
            }
            else
            {
                /// The other replica is told where the part is: this replica has opened it, and the record of the part
                /// in Keeper can be removed by the time that the other replica looks for it (the part was merged).
                const String name = all_replicas_by_rows.begin()->second;
                const auto & storage_of_part = shared_part->getDataPartStorage();
                give_part(
                    name,
                    fmt::format("{}{}{}{}{}", shared_part->name, PART_PLACE_SEPARATOR, storage_of_part.getDiskName(),
                        PART_PLACE_SEPARATOR, storage_of_part.getRelativePath()),
                    part.rows);
            }
            continue;
        }

        const Strings & replicas_with_part = part.is_local
            ? parts_to_read.local_of_other_replicas[part.index].replicas
            : parts_to_read.remote[part.index].replicas;

        const String * best_replica = nullptr;
        UInt64 best_rows = 0;
        auto consider = [&](const String & name)
        {
            auto it = parts_of_replicas.find(name);
            const UInt64 rows = it == parts_of_replicas.end() ? 0 : it->second.rows;
            if (!best_replica || rows < best_rows || (rows == best_rows && name < *best_replica))
            {
                best_replica = &name;
                best_rows = rows;
            }
        };

        replicas_of_last_resort.clear();
        for (const auto & name : replicas_with_part)
        {
            if (!replicas_snapshot.tryGetActive(name) || replicas_without_connection.contains(name))
                continue;

            if (recently_unreachable.contains(name))
                replicas_of_last_resort.push_back(name);
            else
                consider(name);
        }

        /// This replica has the part: it processes the part if no other replica has less work (or can be asked at all).
        if (part.is_local && (!best_replica || rows_of_this_replica <= best_rows))
        {
            res.local.push_back(parts_to_read.local_of_other_replicas[part.index].part);
            rows_of_this_replica += part.rows;
            continue;
        }

        if (!best_replica)
            for (const auto & name : replicas_of_last_resort)
                consider(name);

        if (!best_replica)
        {
            const auto & remote_part = parts_to_read.remote[part.index];
            throw Exception(ErrorCodes::NO_REPLICA_HAS_PART,
                "No working replica has the part {} of the table {}: it is registered on the replicas [{}]{}",
                remote_part.name, getStorageID().getNameForLogs(), fmt::join(remote_part.replicas, ", "),
                replicas_without_connection.empty()
                    ? ""
                    : fmt::format(", and there is no connection to the replicas [{}]", fmt::join(replicas_without_connection, ", ")));
        }

        give_part(
            *best_replica,
            part.is_local ? parts_to_read.local_of_other_replicas[part.index].part->name : parts_to_read.remote[part.index].name,
            part.rows);
    }

    res.replicas.reserve(parts_of_replicas.size());
    for (auto & [name, parts_of_replica] : parts_of_replicas)
        res.replicas.push_back(ReplicaToAsk{.replica = replicas_snapshot.tryGetActive(name), .parts = std::move(parts_of_replica.parts)});

    return res;
}

bool StorageDistributedMergeTree::readOnReplicas(
    QueryPlan & query_plan,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    PartsToRead && parts_to_read,
    NameSet & replicas_without_connection)
{
    const auto & settings = local_context->getSettingsRef();
    const auto replicas_snapshot = getReplicas();

    /// The query of this replica for its own parts, and the header of the results.
    const auto this_table_id = getStorageID();
    auto query_tree = buildQueryTreeForReplica(query_info, storage_snapshot, this_table_id);

    Block header_block = *InterpreterSelectQueryAnalyzer::getSampleBlock(query_tree, local_context, SelectQueryOptions(processed_stage).analyze());
    for (auto & column : header_block)
        column.column = column.column->convertToFullColumnIfConst();
    const auto header = std::make_shared<const Block>(std::move(header_block));

    auto to_query_ast = [](QueryTreeNodePtr tree)
    {
        removeGroupingFunctionSpecializations(tree);
        return queryNodeToDistributedSelectQuery(tree);
    };

    const String setting_prefix = zookeeper_path + "\n";
    QueryPlanPtrs plans;

    /// The parts that this replica processes: its parts that no other replica has, and its share of the parts
    /// that other replicas have too, see `chooseReplicasToAsk`.
    DataPartsVector parts_of_this_replica = parts_to_read.local;

    /// The other replicas that process the query, and the connections to them.
    struct ConnectionToReplica
    {
        ConnectionPoolWithFailoverPtr pool;
        IConnectionPool::Entry entry;
    };
    VectorWithMemoryTracking<ReplicaToAsk> replicas_to_ask;
    VectorWithMemoryTracking<ConnectionToReplica> connections;

    if (!parts_to_read.remote.empty() || !parts_to_read.local_of_other_replicas.empty())
    {
        /// The user and the password for the other replicas.
        String user = "default";
        String password;
        String cluster_name;
        String cluster_secret;

        const String queries_cluster = (*getSettings())[MergeTreeSetting::distributed_queries_cluster].value;
        if (!queries_cluster.empty())
        {
            const auto cluster = local_context->getCluster(queries_cluster);
            const auto & addresses = cluster->getShardsAddresses();
            if (addresses.empty() || addresses.front().empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The cluster {} of the `distributed_queries_cluster` setting of the table {} has no servers",
                    queries_cluster, this_table_id.getNameForLogs());

            const auto & address = addresses.front().front();
            user = address.user;
            password = String(std::string_view(address.password));
            cluster_name = address.cluster;
            cluster_secret = String(std::string_view(address.cluster_secret));
        }

        /// The connections are established before the query is sent. A replica that has stopped is in the list of working
        /// replicas until its session in Keeper expires: when there is no connection to a replica, the replicas are chosen
        /// again without it, so its parts are processed by the other replicas that have them.
        const auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(settings);

        DataPartsVector divided_parts_of_this_replica;
        const bool has_shared_disks = !getSharedDisks().empty();

        while (true)
        {
            auto divided_parts = chooseReplicasToAsk(*replicas_snapshot, parts_to_read, replicas_without_connection);
            replicas_to_ask = std::move(divided_parts.replicas);
            divided_parts_of_this_replica = std::move(divided_parts.local);
            connections.clear();
            connections.reserve(replicas_to_ask.size());

            for (const auto & replica_to_ask : replicas_to_ask)
            {
                const ReplicatedMergeTreeAddress address(replica_to_ask.replica->address);

                auto pool = ConnectionPoolFactory::instance().get(
                    static_cast<unsigned>(settings[Setting::distributed_connections_pool_size]),
                    address.host,
                    address.queries_port,
                    address.database,
                    user,
                    password,
                    "notchunked",
                    "notchunked",
                    /*quota_key=*/ "",
                    cluster_name,
                    cluster_secret,
                    "server",
                    Protocol::Compression::Enable,
                    Protocol::Secure::Disable,
                    /*bind_host=*/ "",
                    Priority{1});

                try
                {
                    auto entry = pool->get(timeouts, settings);

                    /// The connection refers to its pool, and the pool is kept by the query.
                    connections.push_back(ConnectionToReplica{
                        .pool = std::make_shared<ConnectionPoolWithFailover>(ConnectionPoolPtrs{pool}, LoadBalancing::IN_ORDER),
                        .entry = std::move(entry)});
                }
                catch (const NetException & e)
                {
                    LOG_INFO(log, "There is no connection to the replica {}, the other replicas that have its parts will process them: {}",
                        replica_to_ask.replica->name, e.message());

                    replicas_without_connection.insert(replica_to_ask.replica->name);
                    recently_unreachable_replicas->add(replica_to_ask.replica->name);

                    /// The parts of that replica on a shared disk are read from the disk: it is decided along with the parts to read.
                    if (has_shared_disks)
                        return false;

                    break;
                }
            }

            if (connections.size() == replicas_to_ask.size())
                break;
        }

        parts_of_this_replica.insert(parts_of_this_replica.end(), divided_parts_of_this_replica.begin(), divided_parts_of_this_replica.end());
    }

    if (!parts_of_this_replica.empty())
    {
        UInt64 id = 0;
        {
            std::lock_guard lock(local_parts_to_process_mutex);
            id = ++last_local_parts_to_process_id;
            local_parts_to_process.emplace(id, std::move(parts_of_this_replica));
        }

        /// The plan is made right here, and it takes the parts when it is made.
        SCOPE_EXIT({
            std::lock_guard lock(local_parts_to_process_mutex);
            local_parts_to_process.erase(id);
        });

        auto context_for_local_parts = Context::createCopy(local_context);
        context_for_local_parts->setSetting("distributed_merge_tree_parts_to_read", setting_prefix + LOCAL_PARTS_MARK + toString(id));

        plans.push_back(createLocalPlan(to_query_ast(query_tree->clone()), *header, context_for_local_parts, processed_stage, 0, 0));
    }

    if (!replicas_to_ask.empty())
    {
        const Scalars scalars = local_context->hasQueryContext() ? local_context->getQueryContext()->getScalars() : Scalars{};
        const Tables external_tables = local_context->getExternalTables();

        const bool async_read = settings[Setting::async_socket_for_remote];
        const bool async_query_sending = settings[Setting::async_query_sending_for_remote];
        const size_t max_threads = settings[Setting::max_threads];
        const size_t parallel_marshalling_threads = max_threads / replicas_to_ask.size() + (max_threads % replicas_to_ask.size() != 0);

        /// The replicas of a table usually have the same name of the table, so the text of the query is the same.
        MapWithMemoryTracking<String, String> queries_by_table;

        Pipes pipes;
        for (size_t i = 0; i < replicas_to_ask.size(); ++i)
        {
            const auto & replica_to_ask = replicas_to_ask[i];
            const ReplicatedMergeTreeAddress address(replica_to_ask.replica->address);
            const StorageID table_id_of_replica(address.database, address.table);

            auto [it, inserted] = queries_by_table.try_emplace(table_id_of_replica.getFullTableName());
            if (inserted)
            {
                auto query_tree_for_replica = table_id_of_replica.getFullTableName() == this_table_id.getFullTableName()
                    ? query_tree->clone()
                    : buildQueryTreeForReplica(query_info, storage_snapshot, table_id_of_replica);
                it->second = formatQueryForReplica(to_query_ast(std::move(query_tree_for_replica)));
            }

            auto context_for_replica = Context::createCopy(local_context);
            context_for_replica->setSetting(
                "distributed_merge_tree_parts_to_read", setting_prefix + boost::algorithm::join(replica_to_ask.parts, String(1, PARTS_SEPARATOR)));

            ConnectionPoolEntries entries;
            entries.push_back(std::move(connections[i].entry));

            auto executor = std::make_shared<RemoteQueryExecutor>(
                std::move(entries), it->second, header, context_for_replica, /*throttler=*/ nullptr, scalars, external_tables, processed_stage,
                /*query_plan_=*/ nullptr, /*extension_=*/ std::nullopt, connections[i].pool);
            executor->setLogger(log.load());

            LOG_TRACE(log, "The replica {} processes {} parts of the query", replica_to_ask.replica->name, replica_to_ask.parts.size());

            pipes.emplace_back(createRemoteSourcePipe(
                executor,
                /*add_aggregation_info=*/ processed_stage == QueryProcessingStage::WithMergeableState,
                /*add_totals=*/ false,
                /*add_extremes=*/ false,
                async_read,
                async_query_sending,
                parallel_marshalling_threads));
        }

        auto read_from_replicas = std::make_unique<ReadFromPreparedSource>(Pipe::unitePipes(std::move(pipes)));
        read_from_replicas->setStepDescription("Read from the replicas of a DistributedMergeTree table");

        auto plan = std::make_unique<QueryPlan>();
        plan->addStep(std::move(read_from_replicas));
        plans.push_back(std::move(plan));
    }

    if (plans.empty())
    {
        auto read_nothing = std::make_unique<ReadFromPreparedSource>(Pipe(std::make_shared<NullSource>(header)));
        read_nothing->setStepDescription("The DistributedMergeTree table has no parts");
        query_plan.addStep(std::move(read_nothing));
        return true;
    }

    if (plans.size() == 1)
    {
        query_plan = std::move(*plans.front());
        return true;
    }

    SharedHeaders input_headers;
    input_headers.reserve(plans.size());
    for (const auto & plan : plans)
        input_headers.emplace_back(plan->getCurrentHeader());

    auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
    query_plan.unitePlans(std::move(union_step), std::move(plans));
    return true;
}

void StorageDistributedMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    /// The parts to read are chosen by what is recorded in Keeper.
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::read");

    const auto & settings = local_context->getSettingsRef();

    if (settings[Setting::select_sequential_consistency])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The setting `select_sequential_consistency` is not supported by the table engine {}", getName());

    /// A streaming query reads the parts of this replica.
    if (query_info.isStream())
    {
        StorageSimpleReplicatedMergeTree::read(
            query_plan, column_names, storage_snapshot, query_info, local_context, processed_stage, max_block_size, num_streams);
        return;
    }

    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);

    DataPartsVector parts;

    const String & parts_to_read_setting = settings[Setting::distributed_merge_tree_parts_to_read].value;
    const String setting_prefix = zookeeper_path + "\n";

    if (parts_to_read_setting.starts_with(setting_prefix))
    {
        /// Another replica (or a plan of this replica) asks to process some of the parts of this replica.
        parts = getPartsToProcessForAnotherReplica(parts_to_read_setting.substr(setting_prefix.size()));
    }
    else
    {
        DataPartsVector local_parts;
        local_parts.reserve(snapshot_data.parts->size());
        for (const auto & part_with_ranges : *snapshot_data.parts)
            local_parts.push_back(part_with_ranges.data_part);

        /// The query is processed by the replicas that have the parts, or all parts are read by this replica.
        /// In the former case this replica processes its share of its own parts, unless the query has to ask few replicas.
        const bool process_on_replicas = processed_stage != QueryProcessingStage::FetchColumns;
        auto parts_to_read = choosePartsToRead(local_parts, /*divide_local_parts=*/ process_on_replicas && !isPlacementForFewReplicas());

        if (process_on_replicas)
        {
            /// If there is no connection to a replica and the table has shared disks, the parts are chosen again:
            /// the parts of that replica on a shared disk are read from the disk then. Every time one more replica
            /// is not asked anymore, so it ends.
            NameSet replicas_without_connection;
            while (!readOnReplicas(
                query_plan, storage_snapshot, query_info, local_context, processed_stage, std::move(parts_to_read), replicas_without_connection))
                parts_to_read = choosePartsToRead(local_parts, /*divide_local_parts=*/ !isPlacementForFewReplicas());

            return;
        }

        parts = std::move(parts_to_read.local);
        for (const auto & remote_part : parts_to_read.remote)
            parts.push_back(getRemotePart(remote_part));
    }

    std::sort(parts.begin(), parts.end(), [](const DataPartPtr & left, const DataPartPtr & right) { return left->info < right->info; });

    /// The reading step for parallel replicas is built in the Planner, so don't do it here.
    const bool enable_parallel_reading = local_context->canUseParallelReplicasOnFollower();

    auto step = MergeTreeDataSelectExecutor(*this).readFromParts(
        std::make_shared<RangesInDataParts>(parts),
        snapshot_data.mutations_snapshot,
        column_names,
        storage_snapshot,
        query_info,
        local_context,
        max_block_size,
        num_streams,
        local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        /*merge_tree_select_result_ptr=*/ nullptr,
        enable_parallel_reading);

    if (step)
        query_plan.addStep(std::move(step));
}

}
