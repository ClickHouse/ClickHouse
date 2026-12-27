#include <Access/AccessControl.h>
#include <Access/EnabledRolesInfo.h>
#include <Access/SettingsProfilesInfo.h>
#include <Access/User.h>
#include <Client/IConnections.h>
#include <Core/Settings.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Parsers/ASTSelectQuery.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/DistributedCreateLocalPlan.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/VectorWithMemoryTracking.h>


namespace ProfileEvents
{
    extern const Event DistributedConnectionMissingTable;
    extern const Event DistributedConnectionStaleReplica;
    extern const Event DistributedShardsSkipped;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool fallback_to_stale_replicas_for_distributed_queries;
    extern const SettingsUInt64 max_replica_delay_for_distributed_queries;
    extern const SettingsBool prefer_localhost_replica;
    extern const SettingsBool serialize_query_plan;
    extern const SettingsBool skip_unavailable_shards;
    extern const SettingsUInt64 distributed_group_by_no_merge;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
}

namespace ErrorCodes
{
    extern const int ALL_REPLICAS_ARE_STALE;
}

namespace FailPoints
{
    extern const char use_delayed_remote_source[];
}

namespace ClusterProxy
{

static String getSessionDefaultDatabase(const Cluster::Address & replica, const ContextPtr & context)
{
    const auto & access_control = context->getAccessControl();
    const String & user_name = replica.cluster_secret.empty() ? replica.user : context->getClientInfo().initial_user;
    auto user_id = access_control.find<User>(user_name);
    if (auto user = user_id ? access_control.tryRead<User>(*user_id) : nullptr)
    {
        if (!user->default_database.empty())
            return user->default_database;
        /// `executeQuery` applies a `database` setting from the user's profiles when the user has no default database.
        auto enabled_roles = access_control.getEnabledRolesInfo(user->granted_roles.findGranted(user->default_roles), {});
        auto enabled_profiles = access_control.getEnabledSettingsInfo(
            *user_id, user->settings, enabled_roles->enabled_roles, enabled_roles->settings_from_enabled_roles);
        String profile_database;
        for (const auto & change : enabled_profiles->settings)
            if (change.name == "database")
                profile_database = change.value.safeGet<String>();
        if (!profile_database.empty())
            return profile_database;
    }
    return context->getGlobalContext()->getCurrentDatabase();
}

/// A TCP connection can still read a table on this server. Only those replicas have a schema we can check.
static VectorWithMemoryTracking<String> getDatabasesOnThisServer(
    const Cluster::Addresses & replicas,
    const StorageID & main_table,
    const Cluster::ShardInfo & shard_info,
    bool serialize_plan,
    const ContextPtr & context)
{
    VectorWithMemoryTracking<String> databases;
    for (const auto & replica : replicas)
    {
        if (!replica.is_this_server)
            continue;
        if (main_table.hasDatabase())
            return {main_table.database_name};

        /// A serialized plan uses the first replica's database. `RemoteQueryExecutor::sendQueryUnlocked`
        /// can fall back to SQL, which resolves the table in the actual replica's TCP session.
        if (serialize_plan && databases.empty())
            databases.push_back(shard_info.default_database.empty() ? context->getCurrentDatabase() : shard_info.default_database);
        databases.push_back(replica.default_database.empty() ? getSessionDefaultDatabase(replica, context) : replica.default_database);
    }
    return databases;
}

SelectStreamFactory::SelectStreamFactory(
    SharedHeader header_,
    const StorageSnapshotPtr & storage_snapshot_,
    QueryProcessingStage::Enum processed_stage_)
    : header(std::move(header_)),
    storage_snapshot(storage_snapshot_),
    processed_stage(processed_stage_)
{
}

void SelectStreamFactory::createForShard(
    const Cluster::ShardInfo & shard_info,
    const QueryTreeNodePtr & query_tree,
    const StorageID & main_table,
    const ASTPtr & table_func_ptr,
    ContextPtr context,
    QueryPlanPtrs & local_plans,
    Shards & remote_shards,
    UInt32 shard_count,
    const Cluster::Addresses & replicas,
    AdditionalShardFilterGenerator shard_filter_generator,
    const UnavailableShardTrackerPtr & unavailable_shard_tracker)
{
    if (query.tree != query_tree)
    {
        /// Convert grouping function specializations (e.g. __groupingForGroupingSets -> grouping)
        /// so the AST contains the generic function name that the shard's analyzer can re-resolve.
        /// Use a clone to keep the original query_tree with specialized functions intact,
        /// since it is reused later for getSampleBlock / plan building.
        auto query_tree_for_ast = query_tree->clone();
        removeGroupingFunctionSpecializations(query_tree_for_ast);

        query = {.tree = query_tree, .ast = queryNodeToDistributedSelectQuery(query_tree_for_ast), .header = {}, .planner_context = {}};
    }

    ContextPtr context_without_parallel_replicas;

    auto check_database = [&](const String & database)
    {
        if (checked_databases.insert(database).second)
            check_local_table(database);
    };

    auto local_database = [&] { return main_table.hasDatabase() ? main_table.database_name : context->getCurrentDatabase(); };

    /// `local_storage` is the table the local plan will read, null when it is not resolved.
    auto emplace_local_stream = [&](const StoragePtr & local_storage)
    {
        if (check_local_table)
            check_database(local_database());

        /// A local plan does not go through `ReadFromRemote`, so nothing sets `cluster_for_parallel_replicas`
        /// to this hop's cluster and the read would be scoped by another one. Keep parallel replicas only
        /// for a nested `Distributed`, which sets up its own cluster. A `View` over a `Distributed` is left
        /// out: it reads without parallel replicas, as it did before.
        auto local_context = context;
        if (context->canUseTaskBasedParallelReplicas()
            && !castStorage<StorageDistributed>(local_storage, DeferredTable::Load))
        {
            if (!context_without_parallel_replicas)
            {
                auto mutable_context = Context::createCopy(context);
                Settings settings_without_parallel_replicas = mutable_context->getSettingsCopy();
                settings_without_parallel_replicas[Setting::allow_experimental_parallel_reading_from_replicas] = 0;
                mutable_context->setSettings(settings_without_parallel_replicas);
                context_without_parallel_replicas = std::move(mutable_context);
            }
            local_context = context_without_parallel_replicas;
        }

        local_plans.emplace_back(createLocalPlan(
            query.ast->clone(), *header, local_context, processed_stage, shard_info.shard_num, shard_count));
    };

    // If lazy is true, a lazy pipe will be created. It will try to use the local replica and, if not possible, will use DelayedSource for reading from remote replica.
    auto emplace_remote_stream = [&](bool lazy = false)
    {
        SharedHeader shard_header;
        PlannerContextPtr planner_context;
        std::unique_ptr<QueryPlan> query_plan;

        const auto & settings = context->getSettingsRef();

        /// Disable for distributed_group_by_no_merge now, because distributed-over-distributed only works up to FetchColumns,
        /// But distributed_group_by_no_merge requires Complete.
        const bool serialize_plan = settings[Setting::serialize_query_plan] && !settings[Setting::distributed_group_by_no_merge];
        std::function<void(bool)> check_lazy_read;
        if (check_local_table)
        {
            auto databases = getDatabasesOnThisServer(replicas, main_table, shard_info, serialize_plan, context);
            if (lazy)
            {
                check_lazy_read = [check = check_local_table, local_db = local_database(), remote_dbs = std::move(databases)](bool local)
                {
                    if (local)
                        check(local_db);
                    else
                        for (const auto & database : remote_dbs)
                            check(database);
                };
            }
            else
            {
                for (const auto & database : databases)
                    check_database(database);
            }
        }

        if (serialize_plan)
        {
            query_plan = createLocalPlan(
                query.ast->clone(), *header, context, processed_stage, shard_info.shard_num, shard_count, true, shard_info.default_database);

            shard_header = query_plan->getCurrentHeader();
        }
        else
        {
            /// The same for all shards with this query tree, so do not plan the query again for each of them.
            if (!query.header)
                std::tie(query.header, query.planner_context) = InterpreterSelectQueryAnalyzer::getSampleBlockAndPlannerContext(query_tree, context, SelectQueryOptions(processed_stage).analyze());

            shard_header = query.header;
            planner_context = query.planner_context;
        }

        /// Strip initiator-only settings from the query text forwarded to the shard. The AST carries them
        /// from a nested `SETTINGS` clause, and on the analyzer path from `QueryNode::settings_changes`,
        /// which `queryNodeToDistributedSelectQuery` (`QueryNode::toAST`) materializes into the SELECT's
        /// `SETTINGS`. They are irrelevant to the remote query and can trip `UNKNOWN_SETTING` on an older
        /// shard during a rolling upgrade; the inter-server settings packet is stripped separately in
        /// `updateSettings`. The local plan (`emplace_local_stream`) keeps the unstripped query.
        auto forwarded_query = query.ast->clone();
        stripInitiatorOnlySettingsFromQuery(forwarded_query);

        remote_shards.emplace_back(Shard{
            .query = forwarded_query,
            .query_tree = query_tree,
            .planner_context = planner_context,
            .query_plan = std::move(query_plan),
            .main_table = main_table,
            .header = shard_header,
            .shard_info = shard_info,
            .lazy = lazy,
            .check_lazy_read = std::move(check_lazy_read),
            .shard_filter_generator = std::move(shard_filter_generator),
        });
    };

    const auto & settings = context->getSettingsRef();

    fiu_do_on(FailPoints::use_delayed_remote_source,
    {
        emplace_remote_stream(/*lazy=*/true);
        return;
    });

    // prefer_localhost_replica is not effective in case of parallel replicas
    // (1) prefer_localhost_replica is about choosing one replica on a shard
    // (2) parallel replica coordinator has own logic to choose replicas to read from
    const bool parallel_replicas_enabled = replicas.size() > 1 && context->canUseTaskBasedParallelReplicas();
    if (settings[Setting::prefer_localhost_replica] && shard_info.isLocal() && !parallel_replicas_enabled)
    {
        StoragePtr main_table_storage;

        if (table_func_ptr)
        {
            TableFunctionPtr table_function_ptr = TableFunctionFactory::instance().get(table_func_ptr, context);
            main_table_storage = table_function_ptr->execute(table_func_ptr, context, table_function_ptr->getName());
        }
        else
        {
            auto resolved_id = context->resolveStorageID(main_table);
            main_table_storage = DatabaseCatalog::instance().tryGetTable(resolved_id, context);
        }


        if (!main_table_storage) /// Table is absent on a local server.
        {
            ProfileEvents::increment(ProfileEvents::DistributedConnectionMissingTable);
            if (shard_info.hasRemoteConnections())
            {
                LOG_WARNING(getLogger("ClusterProxy::SelectStreamFactory"),
                    "There is no table {} on local replica of shard {}, will try remote replicas.",
                    main_table.getNameForLogs(), shard_info.shard_num);
                emplace_remote_stream();
            }
            else if (settings[Setting::skip_unavailable_shards])
            {
                LOG_WARNING(getLogger("ClusterProxy::SelectStreamFactory"),
                    "There is no table {} on local replica of shard {}, and no remote replicas configured. Skipping.",
                    main_table.getNameForLogs(), shard_info.shard_num);
                ProfileEvents::increment(ProfileEvents::DistributedShardsSkipped);
                if (unavailable_shard_tracker)
                    unavailable_shard_tracker->onShardSkipped();
            }
            else
                emplace_local_stream(main_table_storage);  /// Let it fail the usual way.

            return;
        }

        const auto * replicated_storage = castStorage<StorageReplicatedMergeTree>(main_table_storage, DeferredTable::Load).get();

        if (!replicated_storage)
        {
            /// Table is not replicated, use local server.
            emplace_local_stream(main_table_storage);
            return;
        }

        const UInt64 max_allowed_delay = settings[Setting::max_replica_delay_for_distributed_queries];

        if (!max_allowed_delay)
        {
            emplace_local_stream(main_table_storage);
            return;
        }

        UInt64 local_delay = replicated_storage->getAbsoluteDelay();

        if (local_delay < max_allowed_delay)
        {
            emplace_local_stream(main_table_storage);
            return;
        }

        /// If we reached this point, local replica is stale.
        ProfileEvents::increment(ProfileEvents::DistributedConnectionStaleReplica);
        LOG_WARNING(getLogger("ClusterProxy::SelectStreamFactory"), "Local replica of shard {} is stale (delay: {}s.)", shard_info.shard_num, local_delay);

        if (!settings[Setting::fallback_to_stale_replicas_for_distributed_queries])
        {
            if (shard_info.hasRemoteConnections())
            {
                /// If we cannot fallback, then we cannot use local replica. Try our luck with remote replicas.
                emplace_remote_stream();
                return;
            }
            throw Exception(
                ErrorCodes::ALL_REPLICAS_ARE_STALE,
                "Local replica of shard {} is stale (delay: "
                "{}s.), but no other replica configured",
                shard_info.shard_num,
                toString(local_delay));
        }

        if (!shard_info.hasRemoteConnections())
        {
            /// There are no remote replicas but we are allowed to fall back to stale local replica.
            emplace_local_stream(main_table_storage);
            return;
        }

        /// Try our luck with remote replicas, but if they are stale too, then fallback to local replica.
        /// Do it lazily to avoid connecting in the main thread.
        emplace_remote_stream(true /* lazy */);
    }
    else
        emplace_remote_stream();
}


}
}
