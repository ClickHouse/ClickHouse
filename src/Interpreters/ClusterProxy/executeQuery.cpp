#include <Core/ProtocolDefines.h>
#include <Common/VectorWithMemoryTracking.h>
#include <memory>
#include <optional>
#include <Access/ContextAccess.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <base/scope_guard.h>
#include <Columns/ColumnConst.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseReplicated.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/OptimizeShardingKeyRewriteInVisitor.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/getCustomKeyFilterForParallelReplicas.h>
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Parsers/stripQuerySettings.h>
#include <Planner/Utils.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/ParallelReplicasLocalPlan.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ParallelReplicasSplitStep.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <QueryPipeline/UnavailableShardTracker.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/MergeTree/ParallelReplicasReadingCoordinator.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/buildQueryTreeForShard.h>
#include <Storages/getStructureOfRemoteTable.h>
#include <Storages/removeGroupingFunctionSpecializations.h>

#include <string_view>
#include <unordered_set>


namespace ProfileEvents
{
    extern const Event Shards;
}

namespace DB
{
namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool async_insert_select_as_async_insert;
    extern const SettingsUInt64 force_optimize_skip_unused_shards;
    extern const SettingsUInt64 force_optimize_skip_unused_shards_nesting;
    extern const SettingsBool http_allow_database_as_path;
    extern const SettingsBool http_allow_filters_as_path;
    extern const SettingsBool http_allow_filters_as_unrecognized_url_parameters;
    extern const SettingsBool http_allow_table_as_file;
    extern const SettingsString implicit_table_at_top_level;
    extern const SettingsDouble limit;
    extern const SettingsLoadBalancing load_balancing;
    extern const SettingsUInt64 max_concurrent_queries_for_user;
    extern const SettingsUInt64 max_distributed_depth;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsSeconds max_execution_time_leaf;
    extern const SettingsUInt64 max_memory_usage_for_user;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsUInt64 max_skip_unavailable_shards_num;
    extern const SettingsFloat max_skip_unavailable_shards_ratio;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsDouble offset;
    extern const SettingsDouble page;
    extern const SettingsString format;
    extern const SettingsString input_format;
    extern const SettingsString output_format;
    extern const SettingsString default_format;
    extern const SettingsString compression;
    extern const SettingsString database;
    extern const SettingsString select;
    extern const SettingsString order;
    extern const SettingsString sort;
    extern const SettingsString filter;
    extern const SettingsString additional_result_filter;
    extern const SettingsBool optimize_skip_unused_shards;
    extern const SettingsUInt64 optimize_skip_unused_shards_nesting;
    extern const SettingsBool optimize_skip_unused_shards_rewrite_in;
    extern const SettingsString parallel_replicas_custom_key;
    extern const SettingsParallelReplicasMode parallel_replicas_mode;
    extern const SettingsUInt64 parallel_replicas_custom_key_range_lower;
    extern const SettingsUInt64 parallel_replicas_custom_key_range_upper;
    extern const SettingsBool parallel_replicas_local_plan;
    extern const SettingsBool parallel_replicas_prefer_local_replica;
    extern const SettingsBool parallel_replicas_allow_view_over_mergetree;
    extern const SettingsBool parallel_replicas_for_object_storage_tables;
    extern const SettingsMilliseconds queue_max_wait_ms;
    extern const SettingsBool run_query_in_background;
    extern const SettingsBool skip_unavailable_shards;
    extern const SettingsSkipUnavailableShardsMode skip_unavailable_shards_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode_leaf;
    extern const SettingsBool use_hedged_requests;
    extern const SettingsBool serialize_query_plan;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsBool parallel_replicas_support_projection;
    extern const SettingsUInt64 distributed_group_by_top_k;
    extern const SettingsString cluster_table_function_pushed_down_filter;
}

namespace DistributedSetting
{
    extern const DistributedSettingsBool skip_unavailable_shards;
    extern const DistributedSettingsSkipUnavailableShardsMode skip_unavailable_shards_mode;
}

namespace ErrorCodes
{
    extern const int TOO_LARGE_DISTRIBUTED_DEPTH;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int UNEXPECTED_CLUSTER;
    extern const int INCONSISTENT_CLUSTER_DEFINITION;
    extern const int NOT_IMPLEMENTED;
}

namespace FailPoints
{
    extern const char parallel_replicas_force_local_replica_inactive[];
    extern const char parallel_replicas_insert_select_drop_active_replica[];
}

namespace
{
    /// `isSuitableForInsertSelectWithParallelReplicas` builds a throwaway parallel-replicas plan just to detect
    /// whether the SELECT reads with parallel replicas. That probe runs the same connection-pool preparation as
    /// the real coordinator-building pass, so without this guard it would consume the `ONCE` test failpoint
    /// `parallel_replicas_insert_select_drop_active_replica` before the executed coordinator is built, and the
    /// regression test would no longer exercise the reuse path it is meant to guard. Suppress the test failpoint
    /// while the discarded probe plan is built (the probe and the real build run on the same thread in sequence).
    thread_local bool in_insert_select_suitability_probe = false;
}

namespace ClusterProxy
{

void stripDatabaseSetting(Settings & settings)
{
    /// Also reset a `database` that is merely *marked* changed (e.g. explicitly reset to the
    /// default with `SET database = ''`), so the inter-server packet does not carry it.
    if (settings[Setting::database].changed || !settings[Setting::database].value.empty())
    {
        settings[Setting::database] = "";
        settings[Setting::database].changed = false;
    }
}

void stripInitiatorOnlySettings(Settings & settings)
{
    /// Not propagated to the next layer of distribution: it applies only to the servers the initiator queries directly,
    /// which have the initiator's sort above them. The initiator sets it for those reads (`enableGroupByTopK`) after
    /// this strip.
    if (settings[Setting::distributed_group_by_top_k].changed || settings[Setting::distributed_group_by_top_k] != 0)
    {
        settings[Setting::distributed_group_by_top_k] = 0;
        settings[Setting::distributed_group_by_top_k].changed = false;
    }

    /// Only the initiator of a cluster table function sets it, for its own replicas, after this strip
    /// (`ReadFromCluster::updateSettings`).
    if (settings[Setting::cluster_table_function_pushed_down_filter].changed
        || !settings[Setting::cluster_table_function_pushed_down_filter].value.empty())
    {
        settings[Setting::cluster_table_function_pushed_down_filter] = "";
        settings[Setting::cluster_table_function_pushed_down_filter].changed = false;
    }

    /// All of the settings below are interpreted only at the initiator: they either shape the
    /// final query (`select`, `order`, `sort`, `filter`, `limit`, `offset`, `page`,
    /// `additional_result_filter`) or shape how the result is serialised to the user
    /// (`format`, `output_format`, `default_format`, `compression`). Forwarding them to remote
    /// shards is at best wasted work and at worst breaks distributed queries — `format = 'Null'`,
    /// for example, sets `null_format = true` on each shard, suppressing TCP `sendData` and
    /// producing empty blocks; `getStructureOfRemoteTable` then `continue`s without throwing
    /// `NetException`, leaving `fail_messages` empty and surfacing as
    /// `NO_REMOTE_SHARD_AVAILABLE. Log: ` with an empty body. The query-shaping settings would
    /// similarly cause the per-shard subquery to be re-shaped a second time. Strip the settings
    /// here so the inter-server `Settings` packet does not carry them. This is shared by the
    /// `Distributed` fan-out and the `*Cluster` table functions (`IStorageCluster`), which both
    /// materialize these settings on the initiator before reaching the remote servers.
    if (settings[Setting::offset].changed || settings[Setting::offset] != 0)
    {
        settings[Setting::offset] = 0;
        settings[Setting::offset].changed = false;
    }
    if (settings[Setting::limit].changed || settings[Setting::limit] != 0)
    {
        settings[Setting::limit] = 0;
        settings[Setting::limit].changed = false;
    }
    if (settings[Setting::page].changed || settings[Setting::page] != 0)
    {
        settings[Setting::page] = 0;
        settings[Setting::page].changed = false;
    }
    if (settings[Setting::select].changed || !settings[Setting::select].value.empty())
    {
        settings[Setting::select] = "";
        settings[Setting::select].changed = false;
    }
    if (settings[Setting::order].changed || !settings[Setting::order].value.empty())
    {
        settings[Setting::order] = "";
        settings[Setting::order].changed = false;
    }
    if (settings[Setting::sort].changed || !settings[Setting::sort].value.empty())
    {
        settings[Setting::sort] = "";
        settings[Setting::sort].changed = false;
    }
    if (settings[Setting::filter].changed || !settings[Setting::filter].value.empty())
    {
        settings[Setting::filter] = "";
        settings[Setting::filter].changed = false;
    }
    if (settings[Setting::additional_result_filter].changed || !settings[Setting::additional_result_filter].value.empty())
    {
        settings[Setting::additional_result_filter] = "";
        settings[Setting::additional_result_filter].changed = false;
    }
    if (settings[Setting::format].changed || !settings[Setting::format].value.empty())
    {
        settings[Setting::format] = "";
        settings[Setting::format].changed = false;
    }
    if (settings[Setting::input_format].changed || !settings[Setting::input_format].value.empty())
    {
        settings[Setting::input_format] = "";
        settings[Setting::input_format].changed = false;
    }
    if (settings[Setting::output_format].changed || !settings[Setting::output_format].value.empty())
    {
        settings[Setting::output_format] = "";
        settings[Setting::output_format].changed = false;
    }
    if (settings[Setting::default_format].changed || !settings[Setting::default_format].value.empty())
    {
        settings[Setting::default_format] = "";
        settings[Setting::default_format].changed = false;
    }
    if (settings[Setting::compression].changed || !settings[Setting::compression].value.empty())
    {
        settings[Setting::compression] = "";
        settings[Setting::compression].changed = false;
    }

    /// The HTTP/path-only settings are interpreted exclusively by the HTTP query-construction path on
    /// the initiator (`http_allow_database_as_path`, `http_allow_table_as_file`,
    /// `http_allow_filters_as_path`, `http_allow_filters_as_unrecognized_url_parameters`) or only
    /// rewrite a FROM-less top-level query before it is wrapped (`implicit_table_at_top_level`, which
    /// is already cleared for subqueries). They are irrelevant on a remote TCP query, and — for the
    /// settings introduced here — forwarding them to an older shard during a rolling upgrade triggers
    /// `UNKNOWN_SETTING`. Strip them in the shared helper so every remote path has the same contract.
    if (settings[Setting::http_allow_database_as_path].changed || settings[Setting::http_allow_database_as_path])
    {
        settings[Setting::http_allow_database_as_path] = false;
        settings[Setting::http_allow_database_as_path].changed = false;
    }
    if (settings[Setting::http_allow_table_as_file].changed || settings[Setting::http_allow_table_as_file])
    {
        settings[Setting::http_allow_table_as_file] = false;
        settings[Setting::http_allow_table_as_file].changed = false;
    }
    if (settings[Setting::http_allow_filters_as_path].changed || settings[Setting::http_allow_filters_as_path])
    {
        settings[Setting::http_allow_filters_as_path] = false;
        settings[Setting::http_allow_filters_as_path].changed = false;
    }
    if (settings[Setting::http_allow_filters_as_unrecognized_url_parameters].changed
        || settings[Setting::http_allow_filters_as_unrecognized_url_parameters])
    {
        settings[Setting::http_allow_filters_as_unrecognized_url_parameters] = false;
        settings[Setting::http_allow_filters_as_unrecognized_url_parameters].changed = false;
    }
    if (settings[Setting::implicit_table_at_top_level].changed || !settings[Setting::implicit_table_at_top_level].value.empty())
    {
        settings[Setting::implicit_table_at_top_level] = "";
        settings[Setting::implicit_table_at_top_level].changed = false;
    }

    /// `async_insert_select_as_async_insert` gates the initiator's local `INSERT ... SELECT` async-queue
    /// route, which the `parallel_distributed_insert_select` path never reaches on the initiator. A shard
    /// resolves its own value (including through the forwarded `compatibility`), so the initiator's copy is
    /// redundant, and forwarding this name to an older shard on a rolling upgrade triggers `UNKNOWN_SETTING`.
    /// Its default is `true`.
    if (settings[Setting::async_insert_select_as_async_insert].changed
        || !settings[Setting::async_insert_select_as_async_insert])
    {
        settings[Setting::async_insert_select_as_async_insert] = true;
        settings[Setting::async_insert_select_as_async_insert].changed = false;
    }

    /// `parallel_replicas_for_object_storage_tables` is consulted only by the initiator's analysis. Its default is `true`.
    if (settings[Setting::parallel_replicas_for_object_storage_tables].changed
        || !settings[Setting::parallel_replicas_for_object_storage_tables])
    {
        settings[Setting::parallel_replicas_for_object_storage_tables] = true;
        settings[Setting::parallel_replicas_for_object_storage_tables].changed = false;
    }

    /// `database` is an initiator-only setting as well: the query sent to a shard may leave the remote
    /// table unqualified (e.g. a `Distributed` table created with an empty database argument), and
    /// the shard must resolve it against its own default database.
    stripDatabaseSetting(settings);
}

/// Single source of truth for the initiator-only setting names. MUST list exactly the settings reset by
/// `stripInitiatorOnlySettings` above. Used both to test membership (`isInitiatorOnlySettingName`) and to
/// remove these settings from a query's own `SETTINGS` clause before that query *text* is forwarded to a
/// shard: a forwarded query string — the optimized `parallel_distributed_insert_select` paths in
/// `StorageDistributed`, and `IStorageCluster`'s `formatWithSecretsOneLine()` — would otherwise carry an
/// initiator-only setting written in the user's `SETTINGS` clause, getting it re-applied or, for the
/// settings new to the HTTP table-as-file feature, rejected as `UNKNOWN_SETTING` by an older shard during
/// a rolling upgrade.
constexpr std::string_view initiator_only_setting_names[] = {
    "select", "order", "sort", "filter", "limit", "offset", "page", "additional_result_filter",
    "format", "input_format", "output_format", "default_format", "compression",
    "http_allow_database_as_path", "http_allow_table_as_file", "http_allow_filters_as_path",
    "http_allow_filters_as_unrecognized_url_parameters", "implicit_table_at_top_level",
    "async_insert_select_as_async_insert",
    "parallel_replicas_for_object_storage_tables",
    "database",
    "distributed_group_by_top_k",
    "cluster_table_function_pushed_down_filter",
};

bool isInitiatorOnlySettingName(std::string_view name)
{
    for (std::string_view candidate : initiator_only_setting_names)
        if (candidate == name)
            return true;
    return false;
}

void stripInitiatorOnlySettingsFromQuery(const ASTPtr & query)
{
    /// `removeSettingsFromQuery` clears the names from every query-level `SETTINGS` carrier, covering both
    /// the `name = value` (`changes`) and `name = DEFAULT` (`default_settings`) forms.
    removeSettingsFromQuery(query, initiator_only_setting_names);
}

namespace
{

/// Whether the table function can read tables that the query text does not name, e.g. `merge`, `remote` or `eval`.
bool canReadUnnamedTables(const ITableFunction & table_function)
{
    /// Files and foreign servers do not know the temporary tables of the session.
    if (const auto source = table_function.getSourceAccessObject())
        return *source == AccessTypeObjects::Source::REMOTE;

    static const NameSet generators{
        "numbers", "numbers_mt", "zeros", "zeros_mt", "primes", "generateSeries", "generate_series", "generateRandom",
        "values", "SQLStandardValues", "null"};
    return !generators.contains(table_function.getName());
}

/// Collects the names that the replicas may resolve as the tables a query reads: every identifier of the query,
/// of the `additional_table_filters` values, of the bodies of the SQL UDFs it calls and of the stored queries
/// of the views it reads (the replicas expand them, the forwarded text has only their names), also of views behind an `Alias`.
/// When a source can read tables that these texts do not name, or a filter does not parse here, all temporary tables are needed.
class ReadIdentifierNamesCollector
{
public:
    struct ParserLimits
    {
        UInt64 max_query_size;
        UInt64 max_parser_depth;
        UInt64 max_parser_backtracks;
    };

    ReadIdentifierNamesCollector(const ContextPtr & context_, IdentifierNameSet & names_) : context(context_), names(names_) {}

    void collect(const ASTPtr & query, const Map & additional_filters, ParserLimits limits)
    {
        pending.emplace_back(query, limits);
        visitAdditionalFilters(additional_filters, limits);

        /// Not recursive: no limit bounds the depth of a chain of SQL UDFs or of a parsed filter.
        while (!pending.empty() && !needs_all_tables)
        {
            const auto [ast, ast_limits] = std::move(pending.back());
            pending.pop_back();
            visit(*ast, ast_limits);
        }
    }

    [[nodiscard]] bool needsAllTables() const { return needs_all_tables; }

private:
    void visit(const IAST & ast, ParserLimits limits)
    {
        /// The `SETTINGS` of a query apply to its whole subtree, so the replica parses its filters with these limits.
        for (const auto & child : ast.children)
            if (const auto * set_query = child->as<ASTSetQuery>())
                applyParserLimits(set_query->changes, limits);

        if (const auto * set_query = ast.as<ASTSetQuery>())
        {
            for (const auto & change : set_query->changes)
            {
                if (change.name == "additional_table_filters")
                    visitAdditionalFilters(SettingFieldMap(change.value).value, limits);
                else if (change.name == "profile") /// It can set filters too.
                    needs_all_tables = true;
            }
        }

        /// Not `as`, which matches the exact type only: an `ASTTableIdentifier` is an `ASTIdentifier` too.
        if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&ast))
        {
            names.insert(identifier->name());
            if (ast.as<ASTTableIdentifier>())
                visitTable(*identifier, limits);
            else
                visitFunction(identifier->name(), limits); /// `arrayMap(f, arr)`
        }
        else if (const auto * apply = ast.as<ASTColumnsApplyTransformer>())
        {
            visitFunction(apply->func_name, limits);
        }
        else if (const auto * table_expression = ast.as<ASTTableExpression>())
        {
            /// A parameterized view, `FROM v(param = value)`, is not in the factory, and a parameter can be the name of a table.
            if (table_expression->table_function)
            {
                const auto * function = table_expression->table_function->as<ASTFunction>();
                const auto table_function = function ? TableFunctionFactory::instance().tryGet(function->name, context) : nullptr;
                if (!table_function || canReadUnnamedTables(*table_function))
                    needs_all_tables = true;
            }
        }
        else if (const auto * function = ast.as<ASTFunction>())
        {
            /// `x IN v` reads the table `v`.
            if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
                if (const auto * table = dynamic_cast<const ASTIdentifier *>(function->arguments->children[1].get()))
                    visitTable(*table, limits);

            visitFunction(function->name, limits);
        }

        for (const auto & child : ast.children)
            pending.emplace_back(child, limits);
    }

    void visitFunction(const String & name, ParserLimits limits)
    {
        if (visited_functions.insert(name).second)
            if (auto create_function = UserDefinedSQLFunctionFactory::instance().tryGet(name))
                pending.emplace_back(std::move(create_function), limits);
    }

    void visitAdditionalFilters(const Map & additional_filters, ParserLimits limits)
    {
        for (const auto & additional_filter : additional_filters)
        {
            const auto & filter = additional_filter.safeGet<Tuple>().at(1).safeGet<String>();
            ParserExpression parser;
            ASTPtr filter_ast;
            try
            {
                filter_ast = parseQuery(parser, filter, "additional filter", limits.max_query_size, limits.max_parser_depth,
                    limits.max_parser_backtracks);
            }
            catch (const Exception & e)
            {
                /// A replica that applies a filter that does not parse fails on it as well.
                /// Otherwise the replica may parse it with other parser limits (a nested `SETTINGS`, a `DEFAULT` reset),
                /// so the tables it reads are unknown here.
                if (e.code() == ErrorCodes::LOGICAL_ERROR || e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                    throw;
                needs_all_tables = true;
                continue;
            }
            pending.emplace_back(std::move(filter_ast), limits);
        }
    }

    static void applyParserLimits(const SettingsChanges & changes, ParserLimits & limits)
    {
        for (const auto & change : changes)
        {
            if (change.name == "max_query_size")
                limits.max_query_size = SettingFieldUInt64(change.value).value;
            else if (change.name == "max_parser_depth")
                limits.max_parser_depth = SettingFieldUInt64(change.value).value;
            else if (change.name == "max_parser_backtracks")
                limits.max_parser_backtracks = SettingFieldUInt64(change.value).value;
        }
    }

    void visitTable(const ASTIdentifier & table, ParserLimits limits)
    {
        /// A path with a namespace, `db.namespace.table`.
        if (table.name_parts.size() > 2)
        {
            needs_all_tables = true;
            return;
        }
        visitStorage(table.name_parts.size() == 2 ? StorageID(table.name_parts[0], table.name_parts[1]) : StorageID("", table.name_parts[0]), limits);
    }

    void visitStorage(StorageID storage_id, ParserLimits limits)
    {
        storage_id = context->tryResolveStorageID(storage_id);
        if (!storage_id)
            return;
        /// The amount of data that is sent must not tell anything about a table that the user cannot read.
        if (!canSelect(storage_id))
        {
            needs_all_tables = true;
            return;
        }
        auto storage = unwrapStorageProxy(DatabaseCatalog::instance().tryGetTable(storage_id, context));
        if (!storage)
            return;
        /// An `Alias` and a materialized view read their target. A missing target is treated as one that the user cannot read.
        if (const auto * alias = storage->as<StorageAlias>())
            storage = unwrapStorageProxy(alias->tryGetTargetTable());
        if (const auto * materialized_view = storage ? storage->as<StorageMaterializedView>() : nullptr)
            storage = unwrapStorageProxy(materialized_view->tryGetTargetTable());
        /// The tables that e.g. a `Merge` or a `Distributed` table reads may be views.
        if (!storage || storage->readsFromOtherTables() || storage->as<StorageMaterializedView>() || !canSelect(storage->getStorageID()))
        {
            needs_all_tables = true;
            return;
        }
        if (!storage->isView() || !visited_views.insert(storage->getStorageID().getFullTableName()).second)
            return;
        const auto metadata = storage->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
        if (const auto & inner_query = metadata->getSelectQuery().inner_query)
            pending.emplace_back(inner_query, limits);
    }

    [[nodiscard]] bool canSelect(const StorageID & storage_id) const
    {
        return context->getAccess()->isGranted(AccessType::SELECT, storage_id.database_name, storage_id.table_name);
    }

    ContextPtr context;
    IdentifierNameSet & names;
    VectorWithMemoryTracking<std::pair<ASTPtr, ParserLimits>> pending;
    UnorderedSetWithMemoryTracking<String> visited_functions;
    UnorderedSetWithMemoryTracking<String> visited_views;
    bool needs_all_tables = false;
};

}

Tables getExternalTablesUsedInQuery(const ASTPtr & query, const ContextPtr & context)
{
    Tables external_tables = context->getExternalTables();
    if (external_tables.empty())
        return external_tables;

    const auto & settings = context->getSettingsRef();
    const ReadIdentifierNamesCollector::ParserLimits limits{
        settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]};

    IdentifierNameSet names;
    ReadIdentifierNamesCollector collector(context, names);
    collector.collect(query, settings[Setting::additional_table_filters].value, limits);
    if (collector.needsAllTables())
        return external_tables;

    std::erase_if(external_tables, [&](const auto & table) { return !names.contains(table.first); });
    return external_tables;
}

void stripInitiatorOnlySettingsFromDDLQuery(const ASTPtr & query)
{
    /// A stored view body keeps the setting that decides how the view reads its table.
    std::vector<std::string_view> names;
    for (std::string_view name : initiator_only_setting_names)
        if (name != "parallel_replicas_for_object_storage_tables")
            names.push_back(name);
    removeSettingsFromQuery(query, names);
}

static ContextMutablePtr updateSettingsAndClientInfoForCluster(const Cluster & cluster,
    bool is_remote_function,
    ContextPtr context,
    const Settings & settings,
    const StorageID & main_table,
    ASTPtr additional_filter_ast,
    LoggerPtr log,
    const DistributedSettings * distributed_settings)
{
    ClientInfo new_client_info = context->getClientInfo();
    Settings new_settings {settings};
    new_settings[Setting::queue_max_wait_ms] = Cluster::saturate(new_settings[Setting::queue_max_wait_ms], settings[Setting::max_execution_time]);

    /// In case of interserver mode we should reset initial_user for remote() function to use passed user from the query.
    if (is_remote_function)
    {
        const auto & address = cluster.getShardsAddresses().front().front();
        /// The forwarded current roles are the roles of the initial user, so they cannot be passed on for another user.
        if (new_client_info.initial_user != address.user)
            new_client_info.current_roles.reset();
        new_client_info.initial_user = address.user;
    }

    /// If "secret" (in remote_servers) is not in use,
    /// user on the shard is not the same as the user on the initiator,
    /// hence per-user limits should not be applied.
    const bool interserver_mode = !cluster.getSecret().empty();
    if (!interserver_mode)
    {
        /// Does not matter on remote servers, because queries are sent under different user.
        new_settings[Setting::max_concurrent_queries_for_user] = 0;
        new_settings[Setting::max_memory_usage_for_user] = 0;

        /// Set as unchanged to avoid sending to remote server.
        new_settings[Setting::max_concurrent_queries_for_user].changed = false;
        new_settings[Setting::max_memory_usage_for_user].changed = false;
    }

    if (settings[Setting::force_optimize_skip_unused_shards_nesting] && settings[Setting::force_optimize_skip_unused_shards])
    {
        if (new_settings[Setting::force_optimize_skip_unused_shards_nesting] == 1)
        {
            new_settings[Setting::force_optimize_skip_unused_shards] = false;
            new_settings[Setting::force_optimize_skip_unused_shards].changed = false;

            if (log)
                LOG_TRACE(log, "Disabling force_optimize_skip_unused_shards for nested queries (force_optimize_skip_unused_shards_nesting exceeded)");
        }
        else
        {
            --new_settings[Setting::force_optimize_skip_unused_shards_nesting].value;
            new_settings[Setting::force_optimize_skip_unused_shards_nesting].changed = true;

            if (log)
                LOG_TRACE(
                    log, "force_optimize_skip_unused_shards_nesting is now {}", new_settings[Setting::force_optimize_skip_unused_shards_nesting].value);
        }
    }

    if (settings[Setting::optimize_skip_unused_shards_nesting] && settings[Setting::optimize_skip_unused_shards])
    {
        if (new_settings[Setting::optimize_skip_unused_shards_nesting] == 1)
        {
            new_settings[Setting::optimize_skip_unused_shards] = false;
            new_settings[Setting::optimize_skip_unused_shards].changed = false;

            if (log)
                LOG_TRACE(log, "Disabling optimize_skip_unused_shards for nested queries (optimize_skip_unused_shards_nesting exceeded)");
        }
        else
        {
            --new_settings[Setting::optimize_skip_unused_shards_nesting].value;
            new_settings[Setting::optimize_skip_unused_shards_nesting].changed = true;

            if (log)
                LOG_TRACE(log, "optimize_skip_unused_shards_nesting is now {}", new_settings[Setting::optimize_skip_unused_shards_nesting].value);
        }
    }

    if (!settings[Setting::skip_unavailable_shards].changed && distributed_settings)
    {
        new_settings[Setting::skip_unavailable_shards] = (*distributed_settings)[DistributedSetting::skip_unavailable_shards].value;
        new_settings[Setting::skip_unavailable_shards].changed = true;
    }

    if (!settings[Setting::skip_unavailable_shards_mode].changed && distributed_settings)
    {
        new_settings[Setting::skip_unavailable_shards_mode] = (*distributed_settings)[DistributedSetting::skip_unavailable_shards_mode].value;
        new_settings[Setting::skip_unavailable_shards_mode].changed = true;
    }

    /// Strip the initiator-only settings (query-shaping and result-serialisation) so the
    /// inter-server `Settings` packet does not carry them; see `stripInitiatorOnlySettings`.
    stripInitiatorOnlySettings(new_settings);

    /// Limits on the result apply only to the final result, which is produced on the initiator.
    /// A shard may run the query up to `Complete` (e.g. for `INSERT SELECT`), and would apply them to its partial result.
    new_settings[Setting::max_result_rows] = 0;
    new_settings[Setting::max_result_bytes] = 0;
    new_settings[Setting::max_result_rows].changed = false;
    new_settings[Setting::max_result_bytes].changed = false;

    new_settings[Setting::run_query_in_background] = false;

    /// Setting additional_table_filters may be applied to Distributed table.
    /// In case if query is executed up to WithMergableState on remote shard, it is impossible to filter on initiator.
    /// We need to propagate the setting, but change the table name from distributed to source.
    ///
    /// Here we don't try to analyze setting again. In case if query_info->additional_filter_ast is not empty, some filter was applied.
    /// It's just easier to add this filter for a source table.
    if (additional_filter_ast)
    {
        Tuple tuple;
        tuple.push_back(main_table.getShortName());
        tuple.push_back(additional_filter_ast->formatWithSecretsOneLine());
        new_settings[Setting::additional_table_filters].value.push_back(std::move(tuple));
    }

    if (context->canUseTaskBasedParallelReplicas() && is_remote_function)
    {
        /// `remote()` without a configured cluster has no cluster to scope parallel replicas to.
        if (cluster.getName().empty())
            new_settings[Setting::allow_experimental_parallel_reading_from_replicas] = 0;
        else
            new_settings[Setting::cluster_for_parallel_replicas] = cluster.getName();
    }

    /// `clusterAllReplicas` already reads every replica as a shard of its own, so there is nothing left
    /// for parallel replicas to split
    if (context->canUseTaskBasedParallelReplicas() && cluster.replicasAsShards())
        new_settings[Setting::allow_experimental_parallel_reading_from_replicas] = 0;

    /// The body of a `SQL SECURITY DEFINER` / `NONE` view must not hand its reads to the replicas of a shard,
    /// in any parallel replicas mode: a replica cannot run them with the privileges of the view definer.
    /// With the setting cleared, `ReadFromRemote` does not fan the shard query out with `canUseOffsetParallelReplicas` either.
    /// A `sampling_key` follower is the exception: it must keep the setting, so that the shard reads only the slice
    /// that `parallel_replicas_count` / `parallel_replica_offset` assign to it, otherwise the result is multiplied
    /// by the number of replicas. Its new fan-out is prevented by `disableOffsetParallelReplicas` below instead.
    const bool keep_sampling_key_slice = context->isSQLSecurityOverriddenBody() && context->isSamplingKeyParallelReplicasFollower();
    if (context->isSQLSecurityOverriddenBody() && !keep_sampling_key_slice)
        new_settings[Setting::allow_experimental_parallel_reading_from_replicas] = 0;

    /// Parallel replicas are not disabled here for a cluster whose every shard has one replica:
    /// `new_settings` is what the shard receives, and its own table may be a `Distributed` table over a
    /// cluster that can use them. Whether this hop uses them is decided per shard below, and a shard
    /// that cannot declines on its own, see `canUseParallelReplicasOnInitiator`.

    if (settings[Setting::max_execution_time_leaf].totalMicroseconds() > 0)
    {
        /// Replace 'max_execution_time' of this sub-query with 'max_execution_time_leaf' and 'timeout_overflow_mode'
        /// with 'timeout_overflow_mode_leaf'
        new_settings[Setting::max_execution_time] = settings[Setting::max_execution_time_leaf];
        new_settings[Setting::timeout_overflow_mode] = settings[Setting::timeout_overflow_mode_leaf];
    }

    /// in case of parallel replicas custom key use round robing load balancing
    /// so custom key partitions will be spread over nodes in round-robin fashion
    if (context->canUseParallelReplicasCustomKeyForCluster(cluster) && !settings[Setting::load_balancing].changed)
    {
        new_settings[Setting::load_balancing] = LoadBalancing::ROUND_ROBIN;
    }

    /// disable plan serialization for sample and custom key modes
    /// until filter generation for these modes are done on query plan level
    if (context->canUseOffsetParallelReplicas())
        new_settings[Setting::serialize_query_plan] = false;

    auto new_context = Context::createCopy(context);
    new_context->setSettings(new_settings);
    new_context->setClientInfo(new_client_info);

    if (context->canUseParallelReplicasCustomKeyForCluster(cluster) || keep_sampling_key_slice)
        new_context->disableOffsetParallelReplicas();

    return new_context;
}

ContextMutablePtr updateSettingsForCluster(const Cluster & cluster, ContextPtr context, const Settings & settings, const StorageID & main_table)
{
    return updateSettingsAndClientInfoForCluster(cluster,
        /* is_remote_function= */ false,
        context,
        settings,
        main_table,
        /* additional_filter_ast= */ {},
        /* log= */ {},
        /* distributed_settings= */ {});
}


AdditionalShardFilterGenerator
getShardFilterGeneratorForCustomKey(const Cluster & cluster, ContextPtr context, const ColumnsDescription & columns)
{
    if (!context->canUseParallelReplicasCustomKeyForCluster(cluster))
        return {};

    const auto & settings = context->getSettingsRef();
    auto custom_key_ast = parseCustomKeyForTable(settings[Setting::parallel_replicas_custom_key], *context);
    if (custom_key_ast == nullptr)
        return {};

    return [my_custom_key_ast = std::move(custom_key_ast),
            column_description = columns,
            custom_key_type = settings[Setting::parallel_replicas_mode].value,
            custom_key_range_lower = settings[Setting::parallel_replicas_custom_key_range_lower].value,
            custom_key_range_upper = settings[Setting::parallel_replicas_custom_key_range_upper].value,
            query_context = context,
            replica_count = cluster.getShardsInfo().front().per_replica_pools.size()](uint64_t replica_num) -> ASTPtr
    {
        return getCustomKeyFilterForParallelReplica(
            replica_count,
            replica_num - 1,
            my_custom_key_ast,
            {custom_key_type, custom_key_range_lower, custom_key_range_upper},
            column_description,
            query_context);
    };
}


void executeQuery(
    QueryPlan & query_plan,
    SharedHeader header,
    QueryProcessingStage::Enum processed_stage,
    const StorageID & main_table,
    const ASTPtr & table_func_ptr,
    SelectStreamFactory & stream_factory,
    LoggerPtr log,
    ContextPtr context,
    const SelectQueryInfo & query_info,
    const ExpressionActionsPtr & sharding_key_expr,
    const std::string & sharding_key_column_name,
    const DistributedSettings & distributed_settings,
    AdditionalShardFilterGenerator shard_filter_generator,
    bool is_remote_function)
{
    const Settings & settings = context->getSettingsRef();

    if (settings[Setting::max_distributed_depth] && context->getClientInfo().distributed_depth >= settings[Setting::max_distributed_depth])
        throw Exception(ErrorCodes::TOO_LARGE_DISTRIBUTED_DEPTH, "Maximum distributed depth exceeded");

    const ClusterPtr & not_optimized_cluster = query_info.cluster;

    QueryPlanPtrs plans;
    SelectStreamFactory::Shards remote_shards;

    auto cluster = query_info.getCluster();
    auto new_context = updateSettingsAndClientInfoForCluster(*cluster, is_remote_function, context,
        settings, main_table, query_info.additional_filter_ast, log, &distributed_settings);
    if (context->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas].value
        && context->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas].value
           != new_context->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas].value)
    {
        LOG_TRACE(
            log,
            "Parallel reading from replicas is disabled for cluster. There are no shards with more than 1 replica: cluster={}",
            cluster->getName());
    }

    new_context->increaseDistributedDepth();

    const size_t shards = cluster->getShardCount();
    ProfileEvents::increment(ProfileEvents::Shards, shards);

    /// Tracker is shared between local-missing-table skip path in SelectStreamFactory and
    /// remote unavailable-shard skip path in ReadFromRemote so max_skip_unavailable_shards_num
    /// and max_skip_unavailable_shards_ratio are enforced uniformly across both paths.
    /// Needed even with no limit set: it is also what notices that every shard was skipped.
    UnavailableShardTrackerPtr unavailable_shard_tracker;
    {
        const auto & new_settings_ref = new_context->getSettingsRef();
        if (new_settings_ref[Setting::skip_unavailable_shards])
        {
            size_t max_num = new_settings_ref[Setting::max_skip_unavailable_shards_num];
            Float64 max_ratio = static_cast<double>(new_settings_ref[Setting::max_skip_unavailable_shards_ratio]);
            unavailable_shard_tracker = std::make_shared<UnavailableShardTracker>(shards, max_num, max_ratio);
        }
    }

    /// All shards share the query tree, so that the query is planned once, unless it is rewritten for the shard.
    const auto query_for_all_shards = query_info.query_tree->clone();

    for (size_t i = 0, s = cluster->getShardsInfo().size(); i < s; ++i)
    {
        const auto & shard_info = cluster->getShardsInfo()[i];

        auto query_for_shard = query_for_all_shards;
        if (sharding_key_expr && query_info.optimized_cluster && settings[Setting::optimize_skip_unused_shards_rewrite_in] && shards > 1 &&
            /// TODO: support composite sharding key
            sharding_key_expr->getRequiredColumns().size() == 1)
        {
            query_for_shard = query_for_shard->clone();

            OptimizeShardingKeyRewriteInVisitor::Data visitor_data{
                sharding_key_expr,
                sharding_key_column_name,
                shard_info,
                not_optimized_cluster->getSlotToShard(),
            };
            optimizeShardingKeyRewriteIn(query_for_shard, std::move(visitor_data), query_info.table_expression->getAlias(), new_context);
        }

        // decide for each shard if parallel reading from replicas should be enabled
        // according to settings and number of replicas declared per shard
        const auto & addresses = cluster->getShardsAddresses().at(i);
        const bool parallel_replicas_enabled = addresses.size() > 1 && new_context->canUseTaskBasedParallelReplicas();

        stream_factory.createForShard(
            shard_info,
            query_for_shard,
            main_table,
            table_func_ptr,
            new_context,
            plans,
            remote_shards,
            static_cast<UInt32>(shards),
            parallel_replicas_enabled,
            shard_filter_generator,
            unavailable_shard_tracker);
    }

    if (!remote_shards.empty())
    {
        Scalars scalars = context->hasQueryContext() ? context->getQueryContext()->getScalars() : Scalars{};
        /// Assign, not emplace: a stale `_shard_count` of an enclosing distributed query must not leak into this one.
        scalars["_shard_count"] = Block{{DataTypeUInt32().createColumnConst(1, shards), make_intrusive<DataTypeUInt32>(), "_shard_count"}};
        auto external_tables = context->getExternalTables();

        auto plan = std::make_unique<QueryPlan>();
        auto read_from_remote = std::make_unique<ReadFromRemote>(
            std::move(remote_shards),
            header,
            processed_stage,
            main_table,
            table_func_ptr,
            new_context,
            getThrottler(context),
            std::move(scalars),
            std::move(external_tables),
            log,
            shards,
            query_info.storage_limits,
            not_optimized_cluster->getName(),
            not_optimized_cluster->getShardScopeIdentity(),
            std::move(unavailable_shard_tracker));

        read_from_remote->setStepDescription("Read from remote replica");
        plan->addStep(std::move(read_from_remote));
        plan->addInterpreterContext(new_context);
        plans.emplace_back(std::move(plan));
    }

    if (plans.empty())
        return;

    if (plans.size() == 1)
    {
        query_plan = std::move(*plans.front());
        return;
    }

    SharedHeaders input_headers;
    input_headers.reserve(plans.size());
    for (auto & plan : plans)
        input_headers.emplace_back(plan->getCurrentHeader());

    auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
    query_plan.unitePlans(std::move(union_step), std::move(plans));
}

/// Second column of the `_shard_num` scalar block: which shard numbering the shard number belongs to.
static constexpr auto SHARD_NUM_CLUSTER_COLUMN = "_cluster_for_parallel_replicas";

Block makeShardNumScalar(UInt32 shard_num, const String & shard_scope_identity)
{
    return Block{
        {DataTypeUInt32().createColumnConst(1, shard_num), make_intrusive<DataTypeUInt32>(), "_shard_num"},
        {DataTypeString().createColumnConst(1, shard_scope_identity), make_intrusive<DataTypeString>(), SHARD_NUM_CLUSTER_COLUMN}};
}

/// The `_shard_num` scalar shipped by the initiator of a distributed query, or `nullopt` when this query is
/// not running inside one.
static std::optional<Block> getShardNumScalar(const ContextPtr & context)
{
    if (!context->hasQueryContext() || !context->getQueryContext()->hasScalar("_shard_num"))
        return {};

    return context->getQueryContext()->getScalar("_shard_num");
}

/// The shard number the initiator shipped, or 0 when none was. Says nothing about which numbering it
/// indexes, so it resolves no cluster and cannot fail.
static UInt64 getShippedShardNum(const ContextPtr & context)
{
    const auto block = getShardNumScalar(context);
    if (!block)
        return 0;

    return block->safeGetByPosition(0).column->getUInt(0);
}

/// The shipped `_shard_num` and the `cluster_for_parallel_replicas` setting are not necessarily about the
/// same cluster, and a shard number from one cluster indexes an unrelated shard of another. Honour the
/// shard scope only when the scalar demonstrably belongs to `cluster`.
ShardScope getShardScopeForCluster(const ContextPtr & context, const Cluster & cluster)
{
    const auto block = getShardNumScalar(context);
    if (!block)
        return {};

    ShardScope scope{ShardScopeKind::Scoped, block->safeGetByPosition(0).column->getUInt(0)};
    if (scope.shard_num == 0)
        return {};

    /// An older initiator ships a single-column block; absent provenance means "trust the scalar".
    if (!block->has(SHARD_NUM_CLUSTER_COLUMN))
        return scope;

    const std::string_view provenance = block->getByName(SHARD_NUM_CLUSTER_COLUMN).column->getDataAt(0);
    /// Compare the numbering, not the name: a derived cluster keeps the name and may renumber the shards.
    /// An empty identity authenticates nothing, so it must never compare equal.
    if (provenance.empty() || provenance != cluster.getShardScopeIdentity())
        scope.kind = ShardScopeKind::Foreign;

    return scope;
}

bool hasForeignShardScope(const ContextPtr & context)
{
    const String cluster_name = context->getSettingsRef()[Setting::cluster_for_parallel_replicas];
    if (cluster_name.empty())
        return false;

    /// Not `getClusterForParallelReplicas`: it throws for an unknown cluster, and callers of this predicate
    /// do not otherwise resolve one.
    const ClusterPtr cluster = context->tryGetCluster(cluster_name);
    if (!cluster)
        return false;

    const auto scope = getShardScopeForCluster(context, *cluster);
    if (scope.kind != ShardScopeKind::Foreign)
        return false;

    LOG_DEBUG(
        getLogger("ParallelReplicas"),
        "Disabling parallel replicas: shard scope shard_num={} was produced for another cluster, not for cluster={}",
        scope.shard_num,
        cluster_name);
    return true;
}

static ContextMutablePtr updateContextForParallelReplicas(const LoggerPtr & logger, const ContextPtr & context, const UInt64 & shard_num)
{
    const auto & settings = context->getSettingsRef();
    auto context_mutable = Context::createCopy(context);
    context_mutable->increaseDistributedDepth();

    /// check hedged connections setting
    if (settings[Setting::use_hedged_requests].value)
    {
        LOG_INFO(
            logger,
            "Disabling 'use_hedged_requests' in favor of 'enable_parallel_replicas'. "
            "Hedged connections are not used for parallel reading from replicas");

        /// disable hedged connections -> parallel replicas uses own logic to choose replicas
        context_mutable->setSetting("use_hedged_requests", Field{false});
    }

    /// If parallel replicas executed over distributed table i.e. in scope of a shard,
    /// currently, local plan for parallel replicas is not created.
    /// Having local plan is prerequisite to use projection with parallel replicas.
    /// So, currently, we disable projection support with parallel replicas when reading over distributed table with parallel replicas
    /// Otherwise, it can lead to incorrect results, in particular with use of implicit projection min_max_count
    if (shard_num > 0 && settings[Setting::parallel_replicas_support_projection].value)
    {
        LOG_TRACE(
            logger,
            "Disabling 'parallel_replicas_support_projection'. Currently, it's not supported for queries with parallel replicas over distributed tables");
        context_mutable->setSetting("parallel_replicas_support_projection", Field{false});
    }

    if (settings[Setting::max_execution_time_leaf].totalMicroseconds() > 0)
    {
        /// Replace 'max_execution_time' of this sub-query with 'max_execution_time_leaf' and 'timeout_overflow_mode'
        /// with 'timeout_overflow_mode_leaf'
        context_mutable->setSetting("max_execution_time", static_cast<Field>(settings[Setting::max_execution_time_leaf]));
        context_mutable->setSetting("timeout_overflow_mode", static_cast<Field>(settings[Setting::timeout_overflow_mode_leaf]));

        /// The substitution above only affects remote replicas: each of them builds its own 'QueryStatus'
        /// from the settings shipped with the sub-query, so 'max_execution_time_leaf' is enforced there.
        /// The local replica, however, executes inside the initiator's pipeline and shares the initiator's
        /// 'QueryStatus', whose limits come from the original (outer) query and are not bounded by the leaf
        /// timeout. As a result, with a local plan the leaf reading would not use the leaf timeout contract.
        /// Disable the local plan when that contract is stricter than, or differs from, the initiator's timeout
        /// contract so that all leaf reading happens on remote replicas where it is honored (see
        /// 'leafTimeoutRequiresRemoteOnlyLeafReading').
        if (settings[Setting::parallel_replicas_local_plan] && leafTimeoutRequiresRemoteOnlyLeafReading(settings))
        {
            LOG_TRACE(
                logger,
                "Disabling 'parallel_replicas_local_plan' because the leaf timeout contract differs from the "
                "initiator's: the local replica shares the initiator's query status and cannot use the leaf "
                "timeout separately");
            context_mutable->setSetting("parallel_replicas_local_plan", Field{false});
        }
    }

    /// Strip the initiator-only settings (the query-shaping and result-serialisation settings, and
    /// `database`) before sending the query to the secondary replicas: they are materialized on the
    /// initiator and must not be re-applied per replica (which would re-shape the already-shaped
    /// per-replica query or break it, e.g. `format = 'Null'`). This mirrors the `Distributed`
    /// fan-out and the `*Cluster` table functions; see `stripInitiatorOnlySettings`.
    {
        Settings new_settings = context_mutable->getSettingsCopy();
        stripInitiatorOnlySettings(new_settings);
        context_mutable->setSettings(new_settings);
    }

    return context_mutable;
}

static std::pair<ClusterPtr, size_t> prepareClusterForParallelReplicas(const LoggerPtr & logger, const ContextPtr & context)
{
    /// check cluster for parallel replicas
    auto not_optimized_cluster = context->getClusterForParallelReplicas();

    const auto scope = getShardScopeForCluster(context, *not_optimized_cluster);
    const UInt64 shard_num = scope.kind == ShardScopeKind::Scoped ? scope.shard_num : 0;

    /// Admission declines a foreign scalar, so reaching this point with one is an admission gap.
    if (scope.kind == ShardScopeKind::Foreign)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Parallel replicas shard scope shard_num={} was produced for another cluster, cannot be applied to cluster={}",
            scope.shard_num,
            not_optimized_cluster->getName());

    ClusterPtr new_cluster = not_optimized_cluster;
    /// if got valid shard_num from query initiator, then parallel replicas scope is the specified shard
    /// shards are numbered in order of appearance in the cluster config
    if (shard_num > 0)
    {
        const auto shard_count = not_optimized_cluster->getShardCount();
        if (shard_num > shard_count)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Shard number is greater than shard count: shard_num={} shard_count={} cluster={}",
                shard_num,
                shard_count,
                not_optimized_cluster->getName());

        chassert(shard_count == not_optimized_cluster->getShardsAddresses().size());

        LOG_DEBUG(logger, "Parallel replicas query in shard scope: shard_num={} cluster={}", shard_num, not_optimized_cluster->getName());

        // get cluster for shard specified by shard_num
        // shard_num is 1-based, but getClusterWithSingleShard expects 0-based index
        new_cluster = not_optimized_cluster->getClusterWithSingleShard(shard_num - 1);
    }
    else
    {
        if (not_optimized_cluster->getShardCount() > 1)
            throw DB::Exception(
                ErrorCodes::UNEXPECTED_CLUSTER,
                "`cluster_for_parallel_replicas` setting refers to cluster with several shards. Expected a cluster with one shard");
    }

    return {new_cluster, shard_num};
}

std::vector<bool> getReplicasLiveness(const String & cluster_name, const ClusterPtr & cluster)
{
    ReplicasInfo replicas_info;
#if CLICKHOUSE_CLOUD
    /// The shared catalog cluster is exposed in `system.clusters` both under its plain name and under the
    /// `all_groups.` prefix, and both report the same `is_active` data - accept either spelling here.
    if (SharedDatabaseCatalog::initialized())
    {
        const String & catalog_cluster_name = SharedDatabaseCatalog::instance().getClusterName();
        if (cluster_name == catalog_cluster_name
            || cluster_name == SharedDatabaseCatalog::ALL_GROUPS_CLUSTER_PREFIX + catalog_cluster_name)
            replicas_info = SharedDatabaseCatalog::instance().getClusterWithReplicasInfo(cluster_name).second;
    }
#endif
    if (replicas_info.replicas.empty())
    {
        /// A `Replicated` database is exposed in `system.clusters` both as `<db>` and as `all_groups.<db>`;
        /// the latter resolves to the same database after stripping the prefix (see `tryGetReplicatedDatabaseCluster`).
        /// Strip it here too, otherwise an `all_groups.<db>` cluster gets no liveness data and we fall back to
        /// counting inactive replicas again.
        String database_name = cluster_name;
        bool all_groups = false;
        static constexpr std::string_view all_groups_prefix = DatabaseReplicated::ALL_GROUPS_CLUSTER_PREFIX;
        if (database_name.starts_with(all_groups_prefix))
        {
            database_name = database_name.substr(all_groups_prefix.size());
            all_groups = true;
        }

        if (auto database = DatabaseCatalog::instance().tryGetDatabase(database_name))
            if (const auto * replicated = typeid_cast<const DatabaseReplicated *>(database.get()))
            {
                /// The cluster name is resolved by `Context::getCluster`, which prefers a
                /// configured or discovered cluster over a `Replicated` database of the same name. When such a
                /// cluster shadows the database, the resolved `cluster` is not the database's own cluster: its
                /// replica names do not match the database's ZooKeeper nodes, so `tryGetReplicasInfo` would
                /// report every replica inactive and the caller would collapse onto the local replica.
                /// Only trust the database liveness when the resolved cluster really is this database's own
                /// cluster (`system.clusters` likewise reports such configured clusters with unknown `is_active`).
                const ClusterPtr database_cluster = all_groups ? replicated->tryGetAllGroupsCluster() : replicated->tryGetCluster();
                if (database_cluster == cluster)
                    replicas_info = replicated->tryGetReplicasInfo(cluster);
            }
    }

    std::vector<bool> is_active;
    is_active.reserve(replicas_info.replicas.size());
    for (const auto & replica : replicas_info.replicas)
        is_active.push_back(replica.is_active);
    return is_active;
}

/// Liveness of the replicas in cluster order, local replica forced active; empty when unknown.
static std::vector<bool>
getParallelReplicasLiveness(const ContextPtr & context, const ClusterPtr & cluster, std::optional<size_t> & local_replica_index)
{
    const auto & settings = context->getSettingsRef();

    const auto & shard = cluster->getShardsInfo().at(0);

    /// Exclude replicas that are known to be inactive (e.g. stale registrations left over after autoscaling).
    /// The reading coordinator distributes mark segments by hashing over the number of replicas, so counting
    /// replicas that never participate leaves "phantom" segments that only the source replica picks up, which
    /// produces a severe work-distribution skew. See `is_active` in `system.clusters`.
    std::vector<bool> is_active = getReplicasLiveness(settings[Setting::cluster_for_parallel_replicas], cluster);
    if (!is_active.empty() && is_active.size() != shard.getAllNodeCount())
        is_active.clear(); /// Liveness does not match the cluster definition; fall back to using all replicas.

    if (!is_active.empty())
    {
        /// Identify the local replica the same way `findLocalReplicaIndexAndUpdatePools` does (host name + port).
        const auto & addresses = cluster->getShardsAddresses().at(0);
        for (size_t i = 0; i < is_active.size() && i < addresses.size(); ++i)
        {
            const auto & address = addresses[i];
            const bool is_local_replica = std::any_of(
                shard.local_addresses.begin(),
                shard.local_addresses.end(),
                [&](const Cluster::Address & local_addr)
                { return local_addr.host_name == address.host_name && local_addr.port == address.port; });
            if (is_local_replica)
            {
                local_replica_index = i;
                break;
            }
        }

        /// Test-only: simulate a transient window where the initiator's own `active` znode is momentarily
        /// missing, so liveness reports the local replica as inactive. The forcing below must still keep it;
        /// otherwise the local replica is filtered out and `findLocalReplicaIndexAndUpdatePools` throws
        /// INCONSISTENT_CLUSTER_DEFINITION, turning a query that used to run into an error.
        fiu_do_on(FailPoints::parallel_replicas_force_local_replica_inactive,
        {
            if (local_replica_index)
                is_active[*local_replica_index] = false;
        });

        /// The local replica is running this query, so it is online by definition even
        /// if its `active` znode is transiently missing. Force it active so liveness never filters it out.
        if (local_replica_index)
            is_active[*local_replica_index] = true;
    }

    return is_active;
}

static std::pair<VectorWithMemoryTracking<ConnectionPoolPtr>, size_t> prepareConnectionPoolsForParallelReplicas(const LoggerPtr & logger, const ContextPtr & context, const ClusterPtr & cluster)
{
    const auto & settings = context->getSettingsRef();

    const auto & shard = cluster->getShardsInfo().at(0);

    std::optional<size_t> local_replica_index;
    std::vector<bool> is_active = getParallelReplicasLiveness(context, cluster, local_replica_index);
    if (!is_active.empty())
    {
        /// Test-only: simulate liveness drifting between the two passes of an INSERT SELECT - drop one active
        /// non-local replica from this (first) snapshot so the coordinator is sized smaller than the cluster's
        /// current active set. The remote-pool pass must reuse this snapshot's pools; if it recomputed liveness
        /// instead, it would see the dropped replica active again and assign it a replica number that is out of
        /// range for the already-sized coordinator. ONCE, so only the first (coordinator-building) call is hit.
        /// Skip the discarded suitability-probe plan (see `in_insert_select_suitability_probe`), otherwise it
        /// would consume the ONCE failpoint before the executed coordinator is built.
        if (!in_insert_select_suitability_probe)
        {
            fiu_do_on(FailPoints::parallel_replicas_insert_select_drop_active_replica,
            {
                for (size_t i = 0; i < is_active.size(); ++i)
                {
                    if (is_active[i] && (!local_replica_index || i != *local_replica_index))
                    {
                        is_active[i] = false;
                        break;
                    }
                }
            });
        }
    }

    size_t available_replicas = shard.getAllNodeCount();
    if (!is_active.empty())
    {
        available_replicas = std::count(is_active.begin(), is_active.end(), true);
        /// Safety net: if liveness reports no active replicas (it should not, since this query is running),
        /// ignore it rather than ending up with an empty replica set.
        if (available_replicas == 0)
        {
            is_active.clear();
            available_replicas = shard.getAllNodeCount();
        }
    }

    size_t max_replicas_to_use = settings[Setting::max_parallel_replicas];
    if (max_replicas_to_use > available_replicas)
    {
        LOG_TRACE(
            logger,
            "The number of replicas requested ({}) is bigger than the real number available in the cluster ({}). "
            "Will use the latter number to execute the query.",
            settings[Setting::max_parallel_replicas].value,
            available_replicas);
        max_replicas_to_use = available_replicas;
    }

    std::vector<ConnectionPoolWithFailover::Base::ShuffledPool> shuffled_pool;
    if (max_replicas_to_use < available_replicas)
    {
        // will be shuffled according to `load_balancing` setting
        shuffled_pool = shard.pool->getShuffledPools(settings);
    }
    else
    {
        /// If all (active) replicas in cluster are used for query execution,
        /// try to preserve replicas order as in cluster definition.
        /// It's important for data locality during query execution
        /// independently of the query initiator
        auto priority_func = [](size_t i) { return Priority{static_cast<Int64>(i)}; };
        shuffled_pool = shard.pool->getShuffledPools(settings, priority_func);
    }

    VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use;
    pools_to_use.reserve(shuffled_pool.size());
    for (auto & pool : shuffled_pool)
    {
        /// Skip inactive replicas so they do not occupy a slot in the reading coordinator.
        if (!is_active.empty() && !is_active[pool.index])
            continue;
        pools_to_use.emplace_back(std::move(pool.pool));
    }

    return {pools_to_use, max_replicas_to_use};
}

size_t getReplicasCountForParallelReplicas(const ContextPtr & context, const ClusterPtr & cluster)
{
    std::optional<size_t> local_replica_index;
    const std::vector<bool> is_active = getParallelReplicasLiveness(context, cluster, local_replica_index);
    size_t available_replicas = std::count(is_active.begin(), is_active.end(), true);
    if (available_replicas == 0)
        available_replicas = cluster->getShardsInfo().at(0).getAllNodeCount();
    return std::min<size_t>(available_replicas, context->getSettingsRef()[Setting::max_parallel_replicas]);
}

static size_t findLocalReplicaIndexAndUpdatePools(VectorWithMemoryTracking<ConnectionPoolPtr> & pools, size_t max_replicas_to_use, const ClusterPtr & cluster)
{
    const auto & shard = cluster->getShardsInfo().at(0);

    /// find local replica index in pool
    std::optional<size_t> local_replica_index;
    for (size_t i = 0, s = pools.size(); i < s; ++i)
    {
        const auto & hostname = pools[i]->getHost();
        const auto & port = pools[i]->getPort();
        const auto found = std::find_if(
            begin(shard.local_addresses),
            end(shard.local_addresses),
            [&hostname, &port](const Cluster::Address & local_addr)
            {
                return hostname == local_addr.host_name && port == local_addr.port;
            });
        if (found != shard.local_addresses.end())
        {
            local_replica_index = i;
            break;
        }
    }
    if (!local_replica_index)
        throw Exception(
            ErrorCodes::INCONSISTENT_CLUSTER_DEFINITION,
            "Local replica is not found in '{}' cluster definition, see 'cluster_for_parallel_replicas' setting",
            cluster->getName());

    // resize the pool but keep local replicas in it (and update its index)
    chassert(max_replicas_to_use <= pools.size());
    if (local_replica_index >= max_replicas_to_use)
    {
        std::swap(pools[max_replicas_to_use - 1], pools[local_replica_index.value()]);
        local_replica_index = max_replicas_to_use - 1;
    }
    pools.resize(max_replicas_to_use);
    return *local_replica_index;
}

void executeQueryWithParallelReplicas(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    SharedHeader header,
    QueryProcessingStage::Enum processed_stage,
    const ASTPtr & query_ast,
    QueryTreeNodePtr query_tree,
    PlannerContextPtr planner_context,
    ContextPtr context,
    std::shared_ptr<const StorageLimitsList> storage_limits,
    QueryPlanStepPtr analyzed_read_from_merge_tree)
{
    auto logger = getLogger("executeQueryWithParallelReplicas");
    LOG_DEBUG(logger, "Executing read from {}, header {}, query ({}), stage {} with parallel replicas",
        storage_id.getNameForLogs(), header->dumpStructure(), query_ast->formatForLogging(), processed_stage);

    /// Strip initiator-only settings from the query text forwarded to the replicas (same contract as the
    /// `Distributed` fan-out): the AST carries them from a nested `SETTINGS` clause and, on the analyzer
    /// path, from `QueryNode::settings_changes` materialized by `queryNodeToDistributedSelectQuery`
    /// (`QueryNode::toAST`). The per-replica context packet is stripped in `updateContextForParallelReplicas`.
    auto forwarded_query_ast = query_ast->clone();
    stripInitiatorOnlySettingsFromQuery(forwarded_query_ast);

    auto [cluster, shard_num] = prepareClusterForParallelReplicas(logger, context);
    auto new_context = updateContextForParallelReplicas(logger, context, shard_num);
    auto [connection_pools, max_replicas_to_use] = prepareConnectionPoolsForParallelReplicas(logger, new_context, cluster);

    auto external_tables = new_context->getExternalTables();
    auto coordinator = std::make_shared<ParallelReplicasReadingCoordinator>(max_replicas_to_use);
    auto scalars = new_context->hasQueryContext() ? new_context->getQueryContext()->getScalars() : Scalars{};
    const auto & shard = cluster->getShardsInfo().at(0);

    /// do not build local plan for distributed queries for now (address it later);
    /// when `parallel_replicas_prefer_local_replica` is false, skip local plan to allow the
    /// load balancer to pick any replica.
    if (canUseLocalPlanForParallelReplicas(new_context))
    {
        auto local_replica_index = findLocalReplicaIndexAndUpdatePools(connection_pools, max_replicas_to_use, cluster);

        auto [local_plan, with_parallel_replicas] = createLocalPlanForParallelReplicas(
            query_tree,
            *header,
            new_context,
            processed_stage,
            coordinator,
            std::move(analyzed_read_from_merge_tree),
            local_replica_index);

        if (!with_parallel_replicas || connection_pools.size() == 1)
        {
            query_plan = std::move(*local_plan);
            return;
        }

        /// The replicas read these CTEs by name, so their writer must be gated above both branches.
        removeDelayedMaterializingCTEsStepFor(*local_plan, collectMaterializedCTEsFromQueryTree(query_tree));

        std::shared_ptr<const QueryPlan> remote_query_plan;
        if (new_context->getSettingsRef()[Setting::serialize_query_plan])
        {
            remote_query_plan = createRemotePlanForParallelReplicas(query_tree, *header, new_context, processed_stage);
            /// A null plan means the coordinated read could not be marked in it; fall back to sending the
            /// query text, which every replica plans for itself (see `createRemotePlanForParallelReplicas`).
            if (remote_query_plan)
                remote_query_plan->ensureSerialized();
        }

        /// The subquery carries its own SETTINGS (shipped to remote replicas via the AST). Pass its
        /// context down so the local plan is optimized with the same read-in-order settings as the
        /// replicas, and the initiator does not end up with a different coordination mode.
        ContextPtr local_context = new_context;
        if (const auto * query_node = query_tree->as<QueryNode>())
            local_context = query_node->getContext();
        else if (const auto * union_node = query_tree->as<UnionNode>())
            local_context = union_node->getContext();

        /// What of a condition pushed into the local copy of the fragment the replicas get as well is
        /// decided by the splice into the query they are sent, on the context it answers to. A plan
        /// sent instead carries nothing pushed into this copy.
        ReadFromLocalParallelReplicaStep::LeftOutConjuncts left_out_conjuncts;
        if (!remote_query_plan)
            left_out_conjuncts = [forwarded_query_ast, query_tree, planner_context, local_context](const ActionsDAG::Node & condition)
            {
                return conjunctsLeftOutOfRemoteQuery(condition, forwarded_query_ast, query_tree, planner_context, local_context);
            };

        auto read_from_local = std::make_unique<ReadFromLocalParallelReplicaStep>(
            std::move(local_plan), local_context, std::move(left_out_conjuncts));
        auto stub_local_plan = std::make_unique<QueryPlan>();
        stub_local_plan->addStep(std::move(read_from_local));

        LOG_DEBUG(logger, "Local replica got replica number {}", local_replica_index);

        auto read_from_remote = std::make_unique<ReadFromParallelRemoteReplicasStep>(
            forwarded_query_ast,
            query_tree,
            planner_context,
            cluster,
            storage_id,
            coordinator,
            header,
            processed_stage,
            new_context,
            std::move(local_context),
            getThrottler(new_context),
            std::move(scalars),
            std::move(external_tables),
            getLogger("ReadFromParallelRemoteReplicasStep"),
            std::move(storage_limits),
            std::move(connection_pools),
            local_replica_index,
            shard.pool,
            std::move(remote_query_plan));

        auto remote_plan = std::make_unique<QueryPlan>();
        remote_plan->addStep(std::move(read_from_remote));

        SharedHeaders input_headers;
        input_headers.reserve(2);
        input_headers.emplace_back(stub_local_plan->getCurrentHeader());
        input_headers.emplace_back(remote_plan->getCurrentHeader());

        QueryPlanPtrs plans;
        plans.emplace_back(std::move(stub_local_plan));
        plans.emplace_back(std::move(remote_plan));

        auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
        query_plan.unitePlans(std::move(union_step), std::move(plans));
    }
    else
    {
        chassert(max_replicas_to_use <= connection_pools.size());
        connection_pools.resize(max_replicas_to_use);

        auto read_from_remote = std::make_unique<ReadFromParallelRemoteReplicasStep>(
            forwarded_query_ast,
            query_tree,
            planner_context,
            cluster,
            storage_id,
            std::move(coordinator),
            header,
            processed_stage,
            new_context,
            /// No local copy of the fragment to agree with.
            new_context,
            getThrottler(new_context),
            std::move(scalars),
            std::move(external_tables),
            getLogger("ReadFromParallelRemoteReplicasStep"),
            std::move(storage_limits),
            std::move(connection_pools),
            std::nullopt,
            shard.pool);

        query_plan.addStep(std::move(read_from_remote));
    }
}

QueryPlanPtr createParallelReplicasPlan(
    QueryPlanPtr plan_fragment, ContextPtr context, const std::function<QueryPlanPtr()> & make_local_plan_fragment)
{
    if (!plan_fragment->isInitialized())
        return nullptr;

    if (!canUseParallelReplicasOnInitiator(context))
        return nullptr;

    auto logger = getLogger("executeParallelReplicasPlanFragment");

    auto [cluster, shard_num] = prepareClusterForParallelReplicas(logger, context);
    auto new_context = updateContextForParallelReplicas(logger, context, shard_num);
    auto [connection_pools, max_replicas_to_use] = prepareConnectionPoolsForParallelReplicas(logger, new_context, cluster);
    if (connection_pools.size() == 1)
        return nullptr;

    auto coordinator = std::make_shared<ParallelReplicasReadingCoordinator>(max_replicas_to_use);

    if (canUseLocalPlanForParallelReplicas(new_context))
    {
        auto local_replica_index = findLocalReplicaIndexAndUpdatePools(connection_pools, max_replicas_to_use, cluster);

        /// Pin the snapshot replica to the initiator-local replica_num BEFORE any announcement
        /// is sent (either locally from here or from remote replicas over the network).
        coordinator->setSnapshotReplicaNum(local_replica_index);

        auto local_plan
            = createLocalPlanFragmentForParallelReplicas(new_context, make_local_plan_fragment(), coordinator, local_replica_index);

        auto remote_plan = createRemotePlanFragmentForParallelReplicas(
            new_context, std::move(plan_fragment), coordinator, cluster, connection_pools, local_replica_index);

        SharedHeaders input_headers;
        input_headers.reserve(2);
        input_headers.emplace_back(local_plan->getCurrentHeader());
        input_headers.emplace_back(remote_plan->getCurrentHeader());

        QueryPlanPtrs plans;
        plans.emplace_back(std::move(local_plan));
        plans.emplace_back(std::move(remote_plan));

        auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
        auto query_plan = std::make_unique<QueryPlan>();
        query_plan->unitePlans(std::move(union_step), std::move(plans));
        return query_plan;
    }
    else
    {
        chassert(max_replicas_to_use <= connection_pools.size());
        connection_pools.resize(max_replicas_to_use);
        return createRemotePlanFragmentForParallelReplicas(
            new_context, std::move(plan_fragment), coordinator, cluster, connection_pools, std::nullopt);
    }
}

void executeQueryWithParallelReplicas(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    QueryProcessingStage::Enum processed_stage,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    ContextPtr context,
    std::shared_ptr<const StorageLimitsList> storage_limits,
    QueryPlanStepPtr analyzed_read_from_merge_tree)
{
    QueryTreeNodePtr modified_query_tree = query_tree->clone();
    /// Inline ALIAS columns before shipping the query, mirroring the Distributed/remote() path.
    /// buildQueryTreeForShard below rebuilds a shipped table expression from names and types only, which
    /// would drop an ALIAS column's expression and make the replica read it as physical.
    inlineAliasColumns(modified_query_tree);
    rewriteJoinToGlobalJoin(modified_query_tree, context);
    modified_query_tree = buildQueryTreeForShard(planner_context, modified_query_tree, /*allow_global_join_for_right_table*/ true);

    auto [header, new_planner_context]
        = InterpreterSelectQueryAnalyzer::getSampleBlockAndPlannerContext(modified_query_tree, context, SelectQueryOptions(processed_stage).analyze());
    auto modified_query_tree_for_ast = modified_query_tree->clone();
    removeGroupingFunctionSpecializations(modified_query_tree_for_ast);
    auto modified_query_ast = queryNodeToDistributedSelectQuery(modified_query_tree_for_ast);

    executeQueryWithParallelReplicas(
        query_plan,
        storage_id,
        header,
        processed_stage,
        modified_query_ast,
        modified_query_tree,
        new_planner_context,
        context,
        storage_limits,
        std::move(analyzed_read_from_merge_tree));
}

void executeQueryWithParallelReplicasCustomKey(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    const SelectQueryInfo & query_info,
    const ColumnsDescription & columns,
    const StorageSnapshotPtr & snapshot,
    QueryProcessingStage::Enum processed_stage,
    SharedHeader header,
    ContextPtr context)
{
    /// Return directly (with correct header) if no shard to query.
    if (query_info.getCluster()->getShardsInfo().empty())
        return;

    ClusterProxy::SelectStreamFactory select_stream_factory
        = ClusterProxy::SelectStreamFactory(header, snapshot, processed_stage);

    auto shard_filter_generator = getShardFilterGeneratorForCustomKey(*query_info.getCluster(), context, columns);
    if (shard_filter_generator && context->getSettingsRef()[Setting::serialize_query_plan])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Parallel replicas with custom key are not supported with serialize_query_plan enabled");

    ClusterProxy::executeQuery(
        query_plan,
        header,
        processed_stage,
        storage_id,
        /*table_func_ptr=*/nullptr,
        select_stream_factory,
        getLogger("executeQueryWithParallelReplicasCustomKey"),
        context,
        query_info,
        /*sharding_key_expr=*/nullptr,
        /*sharding_key_column_name=*/{},
        /*distributed_settings=*/{},
        shard_filter_generator,
        /*is_remote_function=*/false);
}

void executeQueryWithParallelReplicasCustomKey(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    const SelectQueryInfo & query_info,
    const ColumnsDescription & columns,
    const StorageSnapshotPtr & snapshot,
    QueryProcessingStage::Enum processed_stage,
    const QueryTreeNodePtr & query_tree,
    ContextPtr context)
{
    /// The query tree carries `__tableN` table aliases numbered by the whole outer query's analysis.
    /// When this read is nested inside a subquery the target table is `__tableK` (K > 1), but a replica
    /// re-analyzes the query sent to it from scratch and `createUniqueAliasesIfNecessary` restarts the
    /// numbering at 1, so its result columns (`__table1.*`) would not match an initiator header computed
    /// from the original tree (NOT_FOUND_COLUMN_IN_BLOCK). Renumber the tree the same way here so the
    /// header and the query sent to replicas agree (this mirrors `buildQueryTreeForShard`, which the
    /// task-based parallel-replicas path runs for the same reason).
    auto modified_query_tree = query_tree->clone();
    createUniqueAliasesIfNecessary(modified_query_tree, context);

    auto header
        = InterpreterSelectQueryAnalyzer::getSampleBlock(modified_query_tree, context, SelectQueryOptions(processed_stage).analyze());

    auto modified_query_info = query_info;
    modified_query_info.query_tree = std::move(modified_query_tree);

    executeQueryWithParallelReplicasCustomKey(
        query_plan, storage_id, modified_query_info, columns, snapshot, processed_stage, header, context);
}

bool leafTimeoutRequiresRemoteOnlyLeafReading(const Settings & settings)
{
    const auto leaf_timeout = settings[Setting::max_execution_time_leaf].totalMicroseconds();
    if (leaf_timeout == 0)
        return false;

    /// The initiator's own 'max_execution_time' bounds the shared 'QueryStatus' and with it the local reading.
    /// Only a leaf timeout stricter than that needs the local reading to be moved to remote replicas. When the
    /// timeouts are equal, the overflow modes must also be equal: the shared query status uses the initiator's
    /// `timeout_overflow_mode`, while remote replicas use `timeout_overflow_mode_leaf`.
    const auto initiator_timeout = settings[Setting::max_execution_time].totalMicroseconds();
    return initiator_timeout == 0 || leaf_timeout < initiator_timeout
        || (leaf_timeout == initiator_timeout
            && settings[Setting::timeout_overflow_mode] != settings[Setting::timeout_overflow_mode_leaf]);
}

bool queryUsesTimeSeriesTags(const ContextPtr & context)
{
    return context->hasQueryContext() && context->getQueryContext()->hasTimeSeriesTagsCollector();
}

bool canUseParallelReplicasOnInitiator(const ContextPtr & context)
{
    if (!context->canUseParallelReplicasOnInitiator())
        return false;

    if (queryUsesTimeSeriesTags(context))
        return false;

    auto cluster = context->getClusterForParallelReplicas();
    const auto scope = getShardScopeForCluster(context, *cluster);

    /// A shard number produced for another cluster cannot scope this read, so decline parallel replicas:
    /// the caller then builds the plain local plan.
    if (scope.kind == ShardScopeKind::Foreign)
    {
        LOG_DEBUG(
            getLogger("canUseParallelReplicasOnInitiator"),
            "Disabling parallel replicas: shard scope shard_num={} was produced for another cluster, not for cluster={}",
            scope.shard_num,
            cluster->getName());
        return false;
    }

    if (cluster->getShardCount() == 1)
        return cluster->getShardsInfo()[0].getAllNodeCount() > 1;

    /// parallel replicas with distributed table
    const UInt64 shard_num = scope.shard_num;
    if (shard_num > 0)
    {
        const auto shard_count = cluster->getShardCount();
        if (shard_num > shard_count)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Shard number is greater than shard count: shard_num={} shard_count={} cluster={}",
                shard_num,
                shard_count,
                cluster->getName());

        return cluster->getShardsInfo().at(shard_num - 1).getAllNodeCount() > 1;
    }

    if (cluster->getShardCount() > 1)
        throw DB::Exception(
            ErrorCodes::UNEXPECTED_CLUSTER,
            "`cluster_for_parallel_replicas` setting refers to cluster with {} shards. Expected a cluster with one shard",
            cluster->getShardCount());

    return false;
}

bool canUseLocalPlanForParallelReplicas(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::parallel_replicas_local_plan] || !settings[Setting::parallel_replicas_prefer_local_replica])
        return false;

    /// Inside a Distributed sub-query the initiator can't use local plan (see comment in
    /// `executeQueryWithParallelReplicas`). Only whether a shard number was shipped matters here, which does
    /// not depend on the numbering it indexes, so no cluster is resolved: this predicate is reached from
    /// projection analysis on a follower (`ReadFromMergeTree::isParallelReplicasLocalPlanForFollower`), where
    /// `getClusterForParallelReplicas` would turn an unset or unresolvable cluster name into an exception.
    return getShippedShardNum(context) == 0;
}

bool isSuitableForInsertSelectWithParallelReplicas(const ASTPtr & select, const ContextPtr & context)
{
    auto select_query_options = SelectQueryOptions(QueryProcessingStage::Complete, 1);

    /// This plan is built only to detect whether the SELECT reads with parallel replicas; it is discarded
    /// afterwards. Mark the building so the test failpoint that simulates inter-pass liveness drift is not
    /// consumed here but on the real coordinator-building pass (see `in_insert_select_suitability_probe`).
    in_insert_select_suitability_probe = true;
    SCOPE_EXIT({ in_insert_select_suitability_probe = false; });

    InterpreterSelectQueryAnalyzer interpreter(select, context, select_query_options);

    /// A replica executing the shipped INSERT does not read a view in coordination with the others, so each would insert
    /// all the rows of the view: https://github.com/ClickHouse/ClickHouse/issues/121735. The plan does not show it, the
    /// read under the view looks like any other read with parallel replicas. A shipped plan would let the replicas read a
    /// view in coordination: https://github.com/ClickHouse/ClickHouse/issues/141050. A view can also be read through a
    /// wrapper, e.g. an `Alias` or a table created `AS view(...)`, so only `MergeTree` tables are accepted (an `Alias`
    /// reports the engine of its target table). A materialized view is read from its target table.
    if (const auto * query_node = interpreter.getQueryTree()->as<QueryNode>())
    {
        for (const auto & table_expression : extractTableExpressions(query_node->getJoinTreeNodeTyped()))
        {
            StoragePtr storage;
            if (const auto * table_node = table_expression->as<TableNode>())
                storage = table_node->getStorage();
            else if (const auto * table_function_node = table_expression->as<TableFunctionNode>())
                storage = table_function_node->getStorage();

            if (const auto * materialized_view = typeid_cast<const StorageMaterializedView *>(storage.get()))
                storage = materialized_view->tryGetTargetTable();

            if (!storage || !storage->isMergeTree())
                return false;
        }
    }

    auto & plan = interpreter.getQueryPlan();

    /// Only the query-based step is looked for. The caller pins `parallel_replicas_plan_based` off
    /// (`InterpreterInsertQuery::buildInsertSelectPipelineParallelReplicas`), and what is decided here is
    /// whether the followers - which never run the plan-based implementation - can read this SELECT in a
    /// coordinated way, so `ReadFromParallelReplicasStep` is not the right thing to look for either.
    /// Every replica runs the whole INSERT SELECT on its share of the data, so the result of the SELECT must be the union of
    /// the results for the shares: every path from the root must end in a read with parallel replicas (from the other
    /// replicas, or the initiator's own share with the local plan) and may only compute expressions, filter rows, and unite
    /// streams. A step that combines rows read by different replicas, e.g. the merge of an aggregation in a view, even in
    /// one branch of a `UNION ALL`, would be executed on each replica separately, and each would insert its own result.
    /// Only one read can be coordinated: with two, e.g. the branches of a `UNION ALL` in a view, every replica would read
    /// all the data of both.
    size_t remote_reads = 0;
    std::vector<const QueryPlan::Node *> stack{plan.getRootNode()};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        const auto * step = node->step.get();
        if (node->children.empty())
        {
            if (typeid_cast<const ReadFromParallelRemoteReplicasStep *>(step))
            {
                ++remote_reads;
                continue;
            }

            const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(step);
            const bool reads_local_share = typeid_cast<const ReadFromLocalParallelReplicaStep *>(step)
                || (read_from_merge_tree && read_from_merge_tree->isParallelReadingFromReplicas());
            if (!reads_local_share)
                return false;
            continue;
        }

        if (!typeid_cast<const ExpressionStep *>(step) && !typeid_cast<const FilterStep *>(step) && !typeid_cast<const UnionStep *>(step))
            return false;

        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }

    return remote_reads == 1;
}

/// find and remove ReadFromParallelRemoteReplicasStep in query plan,
/// also returns the parallel replicas coordinator, connection pools and local replica index
/// stored in ReadFromParallelRemoteReplicasStep, so the remote-pool pass can reuse them.
std::optional<LocalPlanParallelReplicasInfo> dropReadFromRemoteInPlan(QueryPlan & query_plan)
{
    struct Frame
    {
        QueryPlan::Node * node = nullptr;
        QueryPlan::Node * parent = nullptr;
        size_t next_child = 0;
    };

    using Stack = std::vector<Frame>;

    Stack stack;
    stack.push_back(Frame{.node = query_plan.getRootNode()});

    while (!stack.empty())
    {
        auto & frame = stack.back();

        if (frame.node->children.empty())
        {
            const auto * step = frame.node->step.get();
            if (const auto * read_from_remote = typeid_cast<const ReadFromParallelRemoteReplicasStep *>(step))
            {
                /// Without a local replica this step is the plan's only reading step.
                if (!read_from_remote->getExcludePoolIndex())
                    return {};

                auto & children = frame.parent->children;
                for (auto it = begin(children); it != end(children); ++it)
                {
                    if ((*it)->step.get() == step)
                    {
                        /// Capture the coordinator together with the exact connection pools and local replica
                        /// numbering it was built with, before the step (and its pools) are destroyed.
                        LocalPlanParallelReplicasInfo info{
                            .coordinator = read_from_remote->getCoordinator(),
                            .connection_pools = read_from_remote->getPools(),
                            .local_replica_index = read_from_remote->getExcludePoolIndex(),
                        };
                        children.erase(it);
                        return info;
                    }
                }
            }
        }

        /// Traverse all children first.
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child], .parent = frame.node};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }

        stack.pop_back();
    }

    return {};
}

/// Remove only 'max_execution_time' and 'timeout_overflow_mode' from the top-level query-text SETTINGS clauses of
/// a query that is about to be sent to a remote replica. 'updateContextForParallelReplicas' substitutes
/// 'max_execution_time_leaf' / 'timeout_overflow_mode_leaf' into 'max_execution_time' / 'timeout_overflow_mode' in
/// the context that travels with the sub-query; a query text carrying the original (outer) values in its top-level
/// SETTINGS would re-apply them on top of the context on the remote replica and defeat the leaf timeout. Every
/// other query-level setting is intentionally left in the query text: the remote replica relies on them
/// (e.g. 'max_block_size'), and - unlike the SELECT path, which strips the whole clause - the
/// INSERT SELECT sub-query does not re-ship every setting via the context, so stripping the whole clause would
/// drop such settings on the remote replica.
/// Only the top-level carriers are stripped ('removeSettingsFromQueryTopLevel'): a SETTINGS clause the user wrote
/// inside a nested subquery (the documented leaf-node pattern 'view(SELECT ... SETTINGS max_execution_time = 10)')
/// does not override the shipped context and must keep its user-authored timeout on the remote replica.
/// Every occurrence is removed (not just the first), and a SETTINGS clause that becomes empty is detached, so the
/// query text never re-serializes to a bare 'SETTINGS' keyword that fails to re-parse.
/// The caller gates this on 'max_execution_time_leaf > 0' - without a leaf timeout the context carries the
/// original values and the query text must stay untouched.
static void removeLeafOverriddenTimeoutSettings(const ASTPtr & ast)
{
    static constexpr std::string_view leaf_timeout_settings[] = {"max_execution_time", "timeout_overflow_mode"};
    removeSettingsFromQueryTopLevel(ast, leaf_timeout_settings);
}

std::optional<QueryPipeline> executeInsertSelectWithParallelReplicas(
    const ASTInsertQuery & query_ast,
    const ContextPtr & context,
    std::optional<QueryPipeline> local_pipeline,
    std::optional<ParallelReplicasReadingCoordinatorPtr> coordinator,
    VectorWithMemoryTracking<ConnectionPoolPtr> reused_connection_pools,
    std::optional<size_t> reused_local_replica_index)
{
    auto logger = getLogger("executeInsertSelectWithParallelReplicas");
    LOG_DEBUG(logger, "Executing query with parallel replicas: {}", query_ast.formatForLogging());

    const auto & settings = context->getSettingsRef();

    auto [cluster, shard_num] = prepareClusterForParallelReplicas(logger, context);
    auto new_context = updateContextForParallelReplicas(logger, context, shard_num);

    VectorWithMemoryTracking<ConnectionPoolPtr> connection_pools;
    size_t max_replicas_to_use = 0;
    std::optional<size_t> local_replica_index;

    if (coordinator)
    {
        chassert(local_pipeline);

        /// While building the local pipeline:
        /// - the coordinator was created, sized for the active replicas of an earlier liveness snapshot;
        /// - the coordinator got the announcement from the local replica and assigned it a replica number;
        ///   (since the coordinator got the first announcement from the local replica, its snapshot is used
        ///    for query execution).
        /// Reuse the exact connection pools and replica numbering captured then, instead of recomputing the
        /// active replica set here. A second liveness read could observe a different set (a registered replica
        /// becoming active, or an active one becoming inactive in between): a larger set would assign a replica
        /// number that is out of range for the already-sized coordinator, and a smaller one would silently drop
        /// a replica without marking it unavailable on the coordinator - both desynchronize the coordinator.
        connection_pools = std::move(reused_connection_pools);
        local_replica_index = reused_local_replica_index;
        max_replicas_to_use = connection_pools.size();

        chassert(local_replica_index.has_value());
        chassert(max_replicas_to_use == (*coordinator)->getReplicasCount());
        chassert(local_replica_index == (*coordinator)->getSnapshotReplicaNum());

        LOG_DEBUG(logger, "Local replica got replica number {}", local_replica_index.value());
    }
    else
    {
        std::tie(connection_pools, max_replicas_to_use) = prepareConnectionPoolsForParallelReplicas(logger, new_context, cluster);
        connection_pools.resize(max_replicas_to_use);
    }

    String formatted_query;
    {
        InterpreterSelectQueryAnalyzer analyzer(query_ast.select, new_context, {});
        auto query_tree = analyzer.getQueryTree()->clone();
        removeGroupingFunctionSpecializations(query_tree, /*keep_ordinary=*/ true);
        auto select_ast = query_tree->toAST();

        auto new_query_ast = query_ast.clone();
        auto * insert_ast = new_query_ast->as<ASTInsertQuery>();
        const auto old_select = insert_ast->select;
        insert_ast->select = std::move(select_ast);
        for (auto & child : insert_ast->children)
        {
            if (child == old_select)
            {
                child = insert_ast->select;
                break;
            }
        }
        /// The per-shard context packet is stripped in `updateContextForParallelReplicas`, but the
        /// forwarded query text still carries the INSERT's own `SETTINGS` — strip the initiator-only names
        /// (both `changes` and `default_settings`) from it too.
        stripInitiatorOnlySettingsFromQuery(new_query_ast);

        /// `InterpreterInsertQuery::buildInsertSelectPipelineParallelReplicas` pins these on the context shipped
        /// to the replicas, so the query text must not re-apply the user's values over it. The parser copies the
        /// SELECT's trailing `SETTINGS` into the INSERT's own clause, so both carriers are stripped. A replica that
        /// re-applies a non-zero `automatic_parallel_replicas_mode` and does not ignore it as a follower reads the
        /// whole source table instead of its share, and the insert writes every row once per replica.
        static constexpr std::array settings_pinned_by_initiator{
            std::string_view{"parallel_replicas_plan_based"}, std::string_view{"automatic_parallel_replicas_mode"}};
        removeSettingsFromQueryTopLevel(new_query_ast, settings_pinned_by_initiator);

        /// When a leaf timeout is set, drop 'max_execution_time' / 'timeout_overflow_mode' from the top-level
        /// SETTINGS of the query text (both on the INSERT itself and on the top-level SELECT) so that the leaf
        /// values shipped with 'new_context' are authoritative on the remote replica; otherwise the original outer
        /// values in the query text would override them. Other settings, SETTINGS clauses in nested subqueries,
        /// and the whole query text when no leaf timeout is set are left intact so the remote replica still
        /// receives them (see 'removeLeafOverriddenTimeoutSettings').
        if (settings[Setting::max_execution_time_leaf].totalMicroseconds() > 0)
            removeLeafOverriddenTimeoutSettings(new_query_ast);

        WriteBufferFromOwnString buf;
        IAST::FormatSettings ast_format_settings(
            /*one_line=*/true, /*identifier_quoting_rule=*/IdentifierQuotingRule::Always);
        insert_ast->IAST::format(buf, ast_format_settings);
        formatted_query = buf.str();
    }

    QueryPipeline pipeline;
    if (local_pipeline)
    {
        chassert(coordinator.has_value());
        pipeline.addCompletedPipeline(std::move(*local_pipeline));
    }

    if (!coordinator)
        coordinator = std::make_shared<ParallelReplicasReadingCoordinator>(max_replicas_to_use);

    for (size_t i = 0; i < connection_pools.size(); ++i)
    {
        if (local_replica_index && i == *local_replica_index)
            continue;

        IConnections::ReplicaInfo replica_info{
            /// we should use this number specifically because efficiency of data distribution by consistent hash depends on it.
            .number_of_current_replica = i,
        };

        const ThrottlerPtr null_throttler; /// so no need for throttler since no table data will transferred between replicas
        auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
            connection_pools[i],
            formatted_query,
            std::make_shared<const Block>(Block{}),
            new_context,
            null_throttler,
            Scalars{},
            Tables{},
            QueryProcessingStage::Complete,
            /// A replica without the source or the target table fails analyzing the `INSERT`, before it is given ranges to
            /// read: it is excluded, and the other replicas insert its share.
            RemoteQueryExecutor::Extension{
                .parallel_reading_coordinator = *coordinator, .replica_info = replica_info, .skip_replica_that_cannot_read_table = true});
        remote_query_executor->setLogger(logger);

        QueryPipeline remote_pipeline(std::make_shared<RemoteSource>(
            remote_query_executor, false, settings[Setting::async_socket_for_remote], settings[Setting::async_query_sending_for_remote]));
        remote_pipeline.complete(std::make_shared<EmptySink>(remote_query_executor->getSharedHeader()));

        pipeline.addCompletedPipeline(std::move(remote_pipeline));
    }

    /// Otherwise CompletedPipelineExecutor uses 1 thread by default
    pipeline.setNumThreads(settings[Setting::max_threads]);

    return pipeline;
}

}

}
