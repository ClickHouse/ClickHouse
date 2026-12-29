#include <Interpreters/SystemLog.h>
#include <Interpreters/SystemLogSettingsFromConfig.h>
#include <Common/AllocationTrace.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Daemon/BaseDaemon.h>

#include <base/scope_guard.h>
#include <base/sleep.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorToString.h>
#include <Common/Logger.h>
#include <Common/SystemLogBase.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/StringUtils.h>
#include <Core/ServerSettings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/AsynchronousInsertLog.h>
#include <Interpreters/AsynchronousMetricLog.h>
#include <Interpreters/BackupLog.h>
#include <Interpreters/BlobStorageLog.h>
#include <Interpreters/Context.h>
#include <Interpreters/CrashLog.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ErrorLog.h>
#include <Interpreters/FilesystemCacheLog.h>
#include <Interpreters/FilesystemReadPrefetchesLog.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/ZooKeeperConnectionLog.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/MetricLog.h>
#include <Interpreters/TransposedMetricLog.h>
#include <Interpreters/BucketedMetricLog.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/BackgroundSchedulePoolLog.h>
#include <Interpreters/PredicateStatisticsLog.h>
#include <Interpreters/ProcessorsProfileLog.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/QueryMetricLog.h>
#include <Interpreters/QueryThreadLog.h>
#include <Interpreters/IcebergMetadataLog.h>
#include <Interpreters/DeltaMetadataLog.h>
#include <Interpreters/QueryViewsLog.h>
#include <Interpreters/ObjectStorageQueueLog.h>
#include <Interpreters/DeadLetterQueue.h>
#include <Interpreters/SessionLog.h>
#include <Interpreters/TextLog.h>
#include <Interpreters/TraceCollector.h>
#include <Interpreters/TraceLog.h>
#include <Interpreters/TransactionsInfoLog.h>
#include <Interpreters/ZooKeeperLog.h>
#include <Interpreters/AggregatedZooKeeperLog.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageFactory.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Interpreters/SystemLogDefaultFlushPolicy.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/DistributedCacheLog.h>
#include <Interpreters/DistributedCacheServerLog.h>
#endif

#include <fmt/core.h>
#include <fmt/ranges.h>
#include <Databases/IDatabase.h>


namespace ProfileEvents
{
    extern const Event SystemLogErrorOnFlush;
}

namespace DB
{

namespace FailPoints
{
    extern const char sleep_in_logs_flush[];
    extern const char system_log_flush_throw[];
}

namespace ServerSetting
{
    extern const ServerSettingsBool prepare_system_log_tables_on_startup;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
}

namespace
{

/// Flush buffered text-log entries from the application's async logger, if any.
///
/// `BaseDaemon::flushTextLogs` is what `clickhouse-server` uses to drain its async log
/// channels into `system.text_log`. `clickhouse-local`/`clickhouse-client` derive from
/// `ClientApplicationBase` rather than `BaseDaemon`, so `BaseDaemon::instance()` would
/// throw `std::bad_cast`; that exception used to escape `SystemLogs::flushAndShutdown`,
/// leaving the saving threads alive while `~SystemLogQueue` ran `pthread_cond_destroy`,
/// which hangs while there are waiters.
void flushAsyncTextLogsIfPossible()
{
    if (auto base_daemon = BaseDaemon::tryGetInstance())
        base_daemon->get().flushTextLogs();
}

/// The default schema of `system.metric_log`; see `docs/reference/system-tables/metric_log.mdx`.
/// `bucketed` keeps every metric in a single `Map` column with the bucketed serialization,
/// which is why the table has a few columns instead of thousands, while the per-metric
/// `ALIAS` columns keep it query-compatible with the older `wide` schema.
constexpr auto DEFAULT_METRIC_LOG_SCHEMA_TYPE = "bucketed";

bool getSystemTableSkipAliasColumnsOption(const Poco::Util::AbstractConfiguration & config)
{
    if (config.has("system_tables.skip_alias_columns"))
        return config.getBool("system_tables.skip_alias_columns");
    if (config.has("default_system_log_flush_policy.skip_alias_columns"))
    {
        LOG_WARNING(getLogger("SystemLog"), "Using deprecated default_system_log_flush_policy.skip_alias_columns, please use system_tables.skip_alias_columns instead");
        return config.getBool("default_system_log_flush_policy.skip_alias_columns");
    }
    return false;
}

/// The schema of `system.metric_log` configured in `config_prefix`.
///
/// The `bucketed` schema is the default, but it needs two things that the configuration can take
/// away, and in both cases the previous `wide` schema remains the default, so that an existing
/// configuration keeps working as before and `bucketed` has to be requested explicitly:
/// - every metric is an `ALIAS` column over the `metrics` `Map`, so the table has no per-metric
///   interface at all when alias columns are skipped (`skip_alias_columns`, which is how
///   system logs are configured on top of object storage);
/// - the bucketed `Map` serialization comes from the default table definition, and an explicit
///   `engine` in the configuration replaces it, which would give a table with the shape of the
///   `bucketed` schema but without the bucketed reads that motivate it.

String getMetricLogSchemaType(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    if (config.has(config_prefix + ".schema_type"))
        return config.getString(config_prefix + ".schema_type");

    if (getSystemTableSkipAliasColumnsOption(config))
        return "wide";

    if (config.has(config_prefix + ".engine"))
        return "wide";

    return DEFAULT_METRIC_LOG_SCHEMA_TYPE;
}

/// What the configuration of a system log takes from the class of the log.
struct SystemLogDefaults
{
    const char * partition_by = "";
    const char * ttl = "";
    const char * order_by = "";
    const char * engine_settings = "";
    SystemLogQueueDefaults queue;
    bool turn_off_logger = false;

    template <typename TSystemLog>
    static SystemLogDefaults of()
    {
        return
        {
            .partition_by = TSystemLog::getDefaultPartitionBy(),
            .ttl = TSystemLog::getDefaultTTL(),
            .order_by = TSystemLog::getDefaultOrderBy(),
            .engine_settings = TSystemLog::getDefaultEngineSettings(),
            .queue = SystemLogQueueDefaults::of<TSystemLog>(),
            .turn_off_logger = TSystemLog::shouldTurnOffLogger(),
        };
    }
};

constexpr size_t DEFAULT_METRIC_LOG_COLLECT_INTERVAL_MILLISECONDS = 1000;
constexpr size_t DEFAULT_ERROR_LOG_COLLECT_INTERVAL_MILLISECONDS = 1000;
constexpr size_t DEFAULT_AGGREGATED_ZOOKEEPER_LOG_COLLECT_INTERVAL_MILLISECONDS = 1000;

/// Creates a system log with MergeTree engine using parameters from config
/// This function reads the parameters, and `createSystemLog` below creates the log. It is not a template, so that it is
/// compiled once and not for every system log. Returns nothing if the log is not in the configuration.
/// `engine_settings_mismatches` are the differences of the engine from `SystemLogDefaults::engine_settings`.
std::optional<SystemLogSettings> readSystemLogSettings(
    const ContextPtr & context,
    const String & default_database_name,
    const String & default_table_name,
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    const String & comment,
    const char * documentation_source,
    const SystemLogDefaults & defaults,
    Strings & engine_settings_mismatches)
{
    if (!config.has(config_prefix))
    {
        LOG_DEBUG(getLogger("SystemLog"),
                "Not creating {}.{} since corresponding section '{}' is missing from config",
                default_database_name, default_table_name, config_prefix);

        return {};
    }
    LOG_DEBUG(getLogger("SystemLog"),
              "Creating {}.{} from {}", default_database_name, default_table_name, config_prefix);

    SystemLogSettings log_settings;

    log_settings.queue_settings.database = config.getString(config_prefix + ".database", default_database_name);
    log_settings.queue_settings.table = config.getString(config_prefix + ".table", default_table_name);

    if (log_settings.queue_settings.database != default_database_name)
    {
        /// System tables must be loaded before other tables, but loading order is undefined for all databases except `system`
        LOG_ERROR(
            getLogger("SystemLog"),
            "Custom database name for a system table specified in config."
            " Table `{}` will be created in `system` database instead of `{}`",
            log_settings.queue_settings.table,
            log_settings.queue_settings.database);

        log_settings.queue_settings.database = default_database_name;
    }

    registerSystemTableDocumentationSource(log_settings.queue_settings.table, documentation_source, comment);

    if (config.has(config_prefix + ".engine"))
    {
        if (config.has(config_prefix + ".partition_by"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "If 'engine' is specified for system table, PARTITION BY parameters should "
                            "be specified directly inside 'engine' and 'partition_by' setting doesn't make sense");
        if (config.has(config_prefix + ".ttl"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "If 'engine' is specified for system table, TTL parameters should "
                            "be specified directly inside 'engine' and 'ttl' setting doesn't make sense");
        if (config.has(config_prefix + ".order_by"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "If 'engine' is specified for system table, ORDER BY parameters should "
                            "be specified directly inside 'engine' and 'order_by' setting doesn't make sense");
        if (config.has(config_prefix + ".storage_policy"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "If 'engine' is specified for system table, SETTINGS storage_policy = '...' should "
                            "be specified directly inside 'engine' and 'storage_policy' setting doesn't make sense");
        if (config.has(config_prefix + ".settings"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "If 'engine' is specified for system table, SETTINGS parameters should "
                            "be specified directly inside 'engine' and 'settings' setting doesn't make sense");

        log_settings.engine = config.getString(config_prefix + ".engine");
    }
    else
    {
        /// ENGINE expr is necessary.
        log_settings.engine = "ENGINE = MergeTree";

        /// PARTITION expr is not necessary.
        String partition_by = getSystemTableOption<std::string>("partition_by", config, config_prefix).value_or(defaults.partition_by);
        if (!partition_by.empty())
            log_settings.engine += " PARTITION BY (" + partition_by + ")";

        /// TTL expr is not necessary.
        String ttl = getSystemTableOption<std::string>("ttl", config, config_prefix).value_or(defaults.ttl);
        if (!ttl.empty())
            log_settings.engine += " TTL " + ttl;

        /// ORDER BY expr is necessary.
        String order_by = getSystemTableOption<std::string>("order_by", config, config_prefix).value_or(defaults.order_by);
        log_settings.engine += " ORDER BY (" + order_by + ")";

        /// STORAGE POLICY expr is retained for backward compatible.
        String storage_policy = getSystemTableOption<std::string>("storage_policy", config, config_prefix).value_or("");
        /// Optional SETTINGS expr.
        String settings = getSystemTableOption<std::string>("settings", config, config_prefix).value_or("");

        /// Some logs add engine settings to the default table definition
        /// (e.g. the bucketed Map serialization for the 'bucketed' schema of metric_log).
        String merged_settings = defaults.engine_settings;
        /// System log tables (especially `metric_log`) have many numeric columns,
        /// and the implicit min-max index per column noticeably slows ingestion
        /// without helping typical log queries (which scan by `event_time`/`event_date`).
        /// Disable the implicit index by default; user-supplied `settings` may still re-enable it.
        merged_settings = "add_minmax_index_for_numeric_columns = 0" + String(merged_settings.empty() ? "" : ", ") + merged_settings;
        if (!storage_policy.empty())
            merged_settings += String(merged_settings.empty() ? "" : ", ") + "storage_policy = " + quoteString(storage_policy);
        /// If 'storage_policy' is repeated, the 'settings' configuration is preferred.
        if (!settings.empty())
            merged_settings += String(merged_settings.empty() ? "" : ", ") + settings;
        if (!merged_settings.empty())
            log_settings.engine += " SETTINGS " + merged_settings;
    }

    /// Validate engine definition syntax to prevent some configuration errors.
    ParserStorageWithComment storage_parser;
    auto storage_ast = parseQuery(storage_parser, log_settings.engine.data(), log_settings.engine.data() + log_settings.engine.size(),
            "Storage to create table for " + config_prefix, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    auto & storage_with_comment = storage_ast->as<StorageWithComment &>();

    /// The engine settings that are required by the log (e.g. the bucketed `Map` serialization of
    /// the `bucketed` schema of `metric_log`) but are missing or have a different value in the
    /// parsed engine. Compare the parsed settings rather than the text of the engine, because a
    /// substring search would also match `map_serialization_version_for_zero_level_parts`.
    if (const String default_engine_settings = defaults.engine_settings; !default_engine_settings.empty())
    {
        ParserSetQuery default_settings_parser(/* parse_only_internals_ = */ true, /* shorthand_syntax_ = */ false);
        auto default_settings_ast = parseQuery(default_settings_parser, default_engine_settings,
            "Default engine settings for " + config_prefix, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

        const auto * engine_storage = storage_with_comment.storage ? storage_with_comment.storage->as<ASTStorage>() : nullptr;
        const auto * engine_settings = engine_storage ? engine_storage->settings : nullptr;
        /// A setting omitted from the engine takes the effective `MergeTree` default, which may already be the required value.
        const bool is_replicated = engine_storage && engine_storage->engine && engine_storage->engine->name.starts_with("Replicated");
        const MergeTreeSettings & effective_defaults = is_replicated ? context->getReplicatedMergeTreeSettings() : context->getMergeTreeSettings();
        for (const auto & required : default_settings_ast->as<ASTSetQuery &>().changes)
        {
            /// It only controls how zero-level parts are written before merges, not the bucket layout of merged parts.
            if (required.name == "map_serialization_version_for_zero_level_parts")
                continue;

            /// The last occurrence wins, e.g. when `settings` from the configuration override the defaults.
            const Field * actual = nullptr;
            if (engine_settings)
                for (const auto & change : engine_settings->changes)
                    if (change.name == required.name)
                        actual = &change.value;
            if (!actual)
            {
                if (effective_defaults.get(required.name) != required.value)
                    engine_settings_mismatches.push_back(fmt::format("{} is not set", required.name));
            }
            else if (*actual != required.value)
                engine_settings_mismatches.push_back(fmt::format("{} = {} instead of {}",
                    required.name, applyVisitor(FieldVisitorToString(), *actual), applyVisitor(FieldVisitorToString(), required.value)));
        }
    }

    /// Add comment to AST. So it will be saved when the table will be renamed.
    constexpr std::string_view comment_addendum = "It is safe to truncate or drop this table at any time.";
    String merged_comment = comment;
    if (storage_with_comment.comment)
    {
        const String configured_comment = storage_with_comment.comment->as<ASTLiteral &>().value.safeGet<String>();
        if (!configured_comment.empty())
            merged_comment += "\n\n.description\n" + configured_comment;

        /// Replace the configured comment instead of appending a second `COMMENT` clause.
        log_settings.engine = storage_with_comment.storage->formatWithSecretsOneLine();
    }
    if (!merged_comment.contains(comment_addendum))
    {
        merged_comment += "\n\n.description\n";
        merged_comment += comment_addendum;
    }
    log_settings.engine += fmt::format(" COMMENT {} ", quoteString(merged_comment));

    /// The optional `create_union_system_log_tables` section requests the creation of `all_...`
    /// tables querying the set of rotated tables (`query_log`, `query_log_0`, `query_log_1`, ...)
    /// and/or the corresponding tables across all replicas of a cluster. It applies to all
    /// system log tables and does not allow a different configuration for different logs.
    if (config.has("create_union_system_log_tables"))
    {
        log_settings.union_table_merge_rotated_tables = config.getBool("create_union_system_log_tables.merge_rotated_tables", false);
        log_settings.union_table_cluster = config.getString("create_union_system_log_tables.cluster", "");

        if (!log_settings.union_table_merge_rotated_tables && log_settings.union_table_cluster.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "If the 'create_union_system_log_tables' section is present in the server configuration,"
                            " at least one of 'merge_rotated_tables' and 'cluster' has to be specified");
    }

    readSystemLogQueueSettingsFromConfig(log_settings.queue_settings, config, config_prefix, defaults.queue);

    log_settings.flush_overcommit_wait_time_microseconds
        = getSystemTableOption<size_t>("flush_overcommit_wait_time_microseconds", config, config_prefix).value_or(5'000'000);

    log_settings.queue_settings.turn_off_logger = defaults.turn_off_logger;

    return log_settings;
}

template <typename TSystemLog>
std::shared_ptr<TSystemLog> createSystemLog(
    ContextPtr context,
    const String & default_database_name,
    const String & default_table_name,
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    const String & comment,
    const char * documentation_source = SYSTEM_LOG_DOCUMENTATION_SOURCE)
{
    Strings engine_settings_mismatches;
    auto settings = readSystemLogSettings(
        context, default_database_name, default_table_name, config, config_prefix, comment, documentation_source,
        SystemLogDefaults::of<TSystemLog>(), engine_settings_mismatches);
    if (!settings)
        return {};
    SystemLogSettings & log_settings = *settings;

    if constexpr (std::is_same_v<TSystemLog, TraceLog>)
        log_settings.symbolize_traces = config.getBool(config_prefix + ".symbolize", true);

    if constexpr (std::is_same_v<TSystemLog, MetricLog>)
    {
        auto schema = getMetricLogSchemaType(config, config_prefix);
        if (schema == "wide")
            return std::make_shared<TSystemLog>(context, log_settings);

        if (schema != "transposed" && schema != "transposed_with_wide_view" /* compatibility */ && schema != "bucketed")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown schema type {} for metric_log table, only 'wide', 'transposed' and 'bucketed' are supported", schema);

        return {};
    }
    else if constexpr (std::is_same_v<TSystemLog, TransposedMetricLog>)
    {
        auto schema = getMetricLogSchemaType(config, config_prefix);
        if (schema == "transposed" || schema == "transposed_with_wide_view" /* compatibility */)
            return std::make_shared<TSystemLog>(context, log_settings);

        return {};
    }
    else if constexpr (std::is_same_v<TSystemLog, BucketedMetricLog>)
    {
        auto schema = getMetricLogSchemaType(config, config_prefix);
        if (schema != "bucketed")
            return {};

        /// The bucketed `Map` serialization with 128 constant buckets is a part of the default table
        /// definition, which an explicit `engine` replaces, so say it out loud instead of quietly
        /// creating a table that has the shape of the `bucketed` schema without the bucketed reads
        /// that motivate it.
        if (!engine_settings_mismatches.empty())
            LOG_WARNING(getLogger("SystemLog"),
                "The '{}' schema of {} is requested together with an explicit 'engine' whose settings differ from "
                "the ones of the bucketed Map serialization ({}), so the 'metrics' column will not be stored in "
                "128 constant buckets. Add the following to the SETTINGS of the engine: {}",
                schema, config_prefix, fmt::join(engine_settings_mismatches, ", "), BucketedMetricLog::getDefaultEngineSettings());

        return std::make_shared<TSystemLog>(context, log_settings);
    }
    else
        return std::make_shared<TSystemLog>(context, log_settings);
}


/// returns CREATE TABLE query, but with removed UUID
/// That way it can be used to compare with the SystemLog::getCreateTableQuery()
ASTPtr getCreateTableQueryClean(const StorageID & table_id, ContextPtr context)
{
    DatabasePtr database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    ASTPtr old_ast = database->getCreateTableQuery(table_id.table_name, context);
    auto & old_create_query_ast = old_ast->as<ASTCreateQuery &>();
    /// Reset UUID
    old_create_query_ast.uuid = UUIDHelpers::Nil;
    return old_ast;
}

/// The last sentence of the comment of every union table generated by this feature (since its
/// introduction). It is stored in the table definition and serves as the ownership marker:
/// a table without it in the comment was created by a user and is never replaced.
constexpr auto union_table_ownership_marker = "It is safe to drop this table at any time: it will be recreated automatically.";

/// Whether the definition of an existing table is one that this feature generated (possibly by an
/// older version of the server, with an obsolete structure): a stateless proxy over the `merge` or
/// `clusterAllReplicas` table function that carries the ownership marker in its comment. Such a
/// table holds no data of its own and can be replaced; a table of any other shape - a `MergeTree`
/// table or a hand-written proxy that a user happened to put on one of the `all_...` names - must
/// never be dropped automatically.
bool isGeneratedUnionTableDefinition(const ASTCreateQuery & create)
{
    if (!create.as_table_function)
        return false;

    const auto * function = create.as_table_function->as<ASTFunction>();
    if (!function || (function->name != "merge" && function->name != "clusterAllReplicas"))
        return false;

    if (!create.comment)
        return false;

    const auto * comment = create.comment->as<ASTLiteral>();
    return comment && comment->value.getType() == Field::Types::String
        && comment->value.safeGet<String>().contains(union_table_ownership_marker);
}

/// Escapes a table name for use inside a regular expression
/// (the argument of the `merge` table function).
String escapeStringForRegexp(const String & s)
{
    String result;
    result.reserve(s.size());
    for (char c : s)
    {
        if (!isWordCharASCII(c))
            result += '\\';
        result += c;
    }
    return result;
}

}


SystemLogs::SystemLogs(ContextPtr global_context, const Poco::Util::AbstractConfiguration & config)
{
/// Register default names even for disabled logs whose old tables may still be attached.
#define REGISTER_DOCUMENTATION_SOURCE(log_type, member, descr) \
    registerSystemTableDocumentationSource(#member, SYSTEM_LOG_DOCUMENTATION_SOURCE, descr); \

    LIST_OF_ALL_SYSTEM_LOGS(REGISTER_DOCUMENTATION_SOURCE)
    #if CLICKHOUSE_CLOUD
        LIST_OF_CLOUD_SYSTEM_LOGS(REGISTER_DOCUMENTATION_SOURCE)
    #endif
#undef REGISTER_DOCUMENTATION_SOURCE

    /// These schema variants are configured under the canonical `metric_log` name, so register their complete
    /// comments even when another schema is active. This lets rotated tables retain the source of the schema they
    /// actually contain instead of inheriting the source of the new live schema.
    registerSystemTableDocumentationSource(
        "transposed_metric_log", TransposedMetricLog::DOCUMENTATION_SOURCE, TransposedMetricLog::DOCUMENTATION);
    registerSystemTableDocumentationSource(
        "bucketed_metric_log", BucketedMetricLog::DOCUMENTATION_SOURCE, BucketedMetricLog::DOCUMENTATION);

/// NOLINTBEGIN(bugprone-macro-parentheses)
#define CREATE_PUBLIC_MEMBERS(log_type, member, descr) \
    member = createSystemLog<log_type>(global_context, "system", #member, config, #member, descr); \

    LIST_OF_ALL_SYSTEM_LOGS(CREATE_PUBLIC_MEMBERS)
    #if CLICKHOUSE_CLOUD
        LIST_OF_CLOUD_SYSTEM_LOGS(CREATE_PUBLIC_MEMBERS)
    #endif
#undef CREATE_PUBLIC_MEMBERS

/// NOLINTEND(bugprone-macro-parentheses)

    if (metric_log == nullptr && config.has("metric_log"))
    {
        auto schema = getMetricLogSchemaType(config, "metric_log");
        if (schema == "transposed" || schema == "transposed_with_wide_view" /* compatibility */)
            transposed_metric_log = createSystemLog<TransposedMetricLog>(
                global_context,
                "system",
                "metric_log",
                config,
                "metric_log",
                TransposedMetricLog::DOCUMENTATION,
                TransposedMetricLog::DOCUMENTATION_SOURCE);
        else if (schema == "bucketed")
            bucketed_metric_log = createSystemLog<BucketedMetricLog>(
                global_context,
                "system",
                "metric_log",
                config,
                "metric_log",
                BucketedMetricLog::DOCUMENTATION,
                BucketedMetricLog::DOCUMENTATION_SOURCE);
    }

    bool should_prepare = global_context->getServerSettings()[ServerSetting::prepare_system_log_tables_on_startup];
    try
    {
        for (auto & log : getAllLogs())
        {
            log->startup();
            if (should_prepare || log->mustBePreparedAtStartup())
                log->prepareTable();
        }
    }
    catch (...)
    {
        /// join threads
        shutdown();
        throw;
    }

    if (metric_log)
    {
        size_t collect_interval_milliseconds = config.getUInt64("metric_log.collect_interval_milliseconds",
                                                                DEFAULT_METRIC_LOG_COLLECT_INTERVAL_MILLISECONDS);
        metric_log->startCollect(ThreadName::METRIC_LOG, collect_interval_milliseconds);
    }

    if (transposed_metric_log)
    {
        size_t collect_interval_milliseconds = config.getUInt64("metric_log.collect_interval_milliseconds",
                                                                DEFAULT_METRIC_LOG_COLLECT_INTERVAL_MILLISECONDS);
        transposed_metric_log->startCollect(ThreadName::TRANSPOSED_METRIC_LOG, collect_interval_milliseconds);
    }

    if (bucketed_metric_log)
    {
        size_t collect_interval_milliseconds = config.getUInt64("metric_log.collect_interval_milliseconds",
                                                                DEFAULT_METRIC_LOG_COLLECT_INTERVAL_MILLISECONDS);
        bucketed_metric_log->startCollect(ThreadName::BUCKETED_METRIC_LOG, collect_interval_milliseconds);
    }

    if (error_log)
    {
        size_t collect_interval_milliseconds = config.getUInt64("error_log.collect_interval_milliseconds",
                                                                DEFAULT_ERROR_LOG_COLLECT_INTERVAL_MILLISECONDS);
        error_log->startCollect(ThreadName::ERROR_LOG, collect_interval_milliseconds);
    }

    if (crash_log)
    {
        CrashLog::initialize(crash_log);
    }

    if (aggregated_zookeeper_log)
    {
        size_t collect_interval_milliseconds = config.getUInt64("aggregated_zookeeper_log.collect_interval_milliseconds",
                                                                DEFAULT_AGGREGATED_ZOOKEEPER_LOG_COLLECT_INTERVAL_MILLISECONDS);
        aggregated_zookeeper_log->startCollect(ThreadName::AGGREGATED_ZOOKEEPER_LOG, collect_interval_milliseconds);
    }

    if (query_metric_log)
        query_metric_log->setCollectIntervalMilliseconds(QueryMetricLog::parseCollectIntervalMilliseconds(config));

    if (background_schedule_pool_log)
    {
        size_t duration_threshold_milliseconds = config.getUInt64("background_schedule_pool_log.duration_threshold_milliseconds", 30);
        background_schedule_pool_log->setDurationMillisecondsThreshold(duration_threshold_milliseconds);
    }

    if (zookeeper_log)
    {
        size_t duration_threshold_microseconds = config.getUInt64("zookeeper_log.duration_threshold_microseconds", 0);
        zookeeper_log->setDurationMicrosecondsThreshold(duration_threshold_microseconds);
    }
}

std::vector<ISystemLog *> SystemLogs::getAllLogs() const
{
#define GET_RAW_POINTERS(log_type, member, descr) \
    (member).get(), \

    std::vector<ISystemLog *> result = {
        LIST_OF_ALL_SYSTEM_LOGS(GET_RAW_POINTERS)
        #if CLICKHOUSE_CLOUD
            LIST_OF_CLOUD_SYSTEM_LOGS(GET_RAW_POINTERS)
        #endif
    };
#undef GET_RAW_POINTERS

    auto last_it = std::remove(result.begin(), result.end(), nullptr);
    result.erase(last_it, result.end());

    return result;
}

bool hasAnySystemLogConfigured(const Poco::Util::AbstractConfiguration & config)
{
#define CHECK_HAS_SYSTEM_LOG(log_type, member, descr) \
    if (config.has(#member)) \
        return true;

    LIST_OF_ALL_SYSTEM_LOGS(CHECK_HAS_SYSTEM_LOG)
    #if CLICKHOUSE_CLOUD
        LIST_OF_CLOUD_SYSTEM_LOGS(CHECK_HAS_SYSTEM_LOG)
    #endif
#undef CHECK_HAS_SYSTEM_LOG

    return false;
}

namespace
{
constexpr String getLowerCaseAndRemoveUnderscores(const String & name)
{
    String result;
    for (const auto & c : name)
    {
        /// Ignore underscores and dots to match things better
        if ((c == '_') || (c == '.'))
            continue;

        if (isAlphaASCII(c))
            result += toLowerIfAlphaASCII(c);
        else
            result += c;
    }

    return result;
}
}

void SystemLogs::flushImpl(const VectorWithMemoryTracking<std::pair<String, String>> & names, bool should_prepare_tables_anyway, bool ignore_errors)
{
    std::vector<std::pair<ISystemLog *, ISystemLog::Index>> logs_to_wait;

    if (names.empty())
    {
        if (text_log)
            flushAsyncTextLogsIfPossible();

        /// Not at shutdown (`ignore_errors`), which a stuck collector would delay.
        if (trace_log && !ignore_errors)
            TraceCollector::flush();

        for (auto * log : getAllLogs())
        {
            log->flushBufferToLog(std::chrono::system_clock::now());

            auto last_log_index = log->getLastLogIndex();
            logs_to_wait.push_back({log, last_log_index});
            if (should_prepare_tables_anyway)
                log->setManualFlushTargetIndex(last_log_index);
            log->notifyFlush(last_log_index, should_prepare_tables_anyway);
        }
    }
    else
    {
        std::unordered_map<String, ISystemLog *> logs_map;

        /// Several logs can be exposed under the same public table name: `system.metric_log` is
        /// backed by `metric_log`, `transposed_metric_log` or `bucketed_metric_log` depending on
        /// the configured `schema_type`, and only one of them is instantiated. The name must
        /// resolve to the instantiated log, so an empty slot never replaces a live one.
        auto add_log_name = [&](const String & name, ISystemLog * log)
        {
            auto [it, inserted] = logs_map.emplace(name, log);
            if (!inserted && it->second == nullptr)
                it->second = log;
        };

        /// A live log is registered under the name of the table it writes to as well, so that
        /// `SYSTEM FLUSH LOGS metric_log` finds the log serving `system.metric_log` regardless
        /// of which of the alternative implementations is instantiated.
        #define GET_MAP_VALUES(log_type, member, descr) \
            add_log_name(getLowerCaseAndRemoveUnderscores(#member), (member).get()); \
            if ((member)) \
            { \
                add_log_name(getLowerCaseAndRemoveUnderscores((member)->getTableID().getFullTableName()), (member).get()); \
                add_log_name(getLowerCaseAndRemoveUnderscores((member)->getTableID().table_name), (member).get()); \
            } \
            else \
                add_log_name(getLowerCaseAndRemoveUnderscores("system."#member), nullptr);

        LIST_OF_ALL_SYSTEM_LOGS(GET_MAP_VALUES)
        #if CLICKHOUSE_CLOUD
            LIST_OF_CLOUD_SYSTEM_LOGS(GET_MAP_VALUES)
        #endif
        #undef GET_MAP_VALUES

        for (const auto & name : names)
        {
            if (!name.first.empty() && name.first != "system")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Log name '{}.{}' does not exist", name.first, name.second);

            String log_name = getLowerCaseAndRemoveUnderscores(name.second);

            auto it = logs_map.find(log_name);
            if (it == logs_map.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Log name '{}' does not exist", name);

            if (it->second == nullptr)
                /// The log exists but it's not initialized. Nothing to do
                continue;

            auto * log = it->second;

            if (log == text_log.get())
                flushAsyncTextLogsIfPossible();
            else if (log == trace_log.get())
                TraceCollector::flush();

            log->flushBufferToLog(std::chrono::system_clock::now());

            const auto last_log_index = log->getLastLogIndex();
            logs_to_wait.push_back({log, last_log_index});
            if (should_prepare_tables_anyway)
                log->setManualFlushTargetIndex(last_log_index);
            log->notifyFlush(last_log_index, should_prepare_tables_anyway);
        }
    }

    /// We must wait for the async flushes to finish
    for (const auto & [log, index] : logs_to_wait)
    {
        if (!ignore_errors)
            log->flush(index, should_prepare_tables_anyway);
        else
        {
            try
            {
                log->flush(index, should_prepare_tables_anyway);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }
}

void SystemLogs::flush(const VectorWithMemoryTracking<std::pair<String, String>> & names)
{
    flushImpl(names, /*should_prepare_tables_anyway=*/ true, /*ignore_errors=*/ false);
}

void SystemLogs::flushAndShutdown()
{
    flushImpl(/*names=*/ {}, /*should_prepare_tables_anyway=*/ false, /*ignore_errors=*/ true);
    shutdown();
}

void SystemLogs::shutdown()
{
    /// Shut down every log even if one of them throws: otherwise the saving threads of the remaining logs are not
    /// joined. Also, the constructor calls this in its `catch` block, where an exception from here would replace the
    /// original error.
    auto logs = getAllLogs();
    for (auto & log : logs)
    {
        try
        {
            log->shutdown();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
}

void SystemLogs::handleCrash()
{
    /// Flush crash_log first since it's the most important log during a crash.
    /// Other logs with flush_on_crash (e.g. query_log) can consume significant
    /// time budget from the signal handler's 303-second timeout, potentially
    /// preventing crash_log from being flushed if stack symbolization was slow.
    /// Use try/catch so that a timeout in one log does not prevent flushing others.
    if (crash_log)
    {
        try
        {
            crash_log->handleCrash();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    auto logs = getAllLogs();
    for (auto & log : logs)
    {
        try
        {
            if (log != crash_log.get())
                log->handleCrash();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
}

SystemLogImpl::SystemLogImpl(
    ContextPtr context_,
    const SystemLogSettings & settings_,
    std::shared_ptr<SystemLogQueueBase> queue_,
    const SystemLogElementInfo & log_element_)
    : Base(std::move(queue_))
    , WithContext(context_)
    , log(getLogger("SystemLog (" + settings_.queue_settings.database + "." + settings_.queue_settings.table + ")"))
    , log_element(log_element_)
    , table_id(settings_.queue_settings.database, settings_.queue_settings.table)
    , union_table_id(settings_.queue_settings.database, "all_" + settings_.queue_settings.table)
    , storage_def(settings_.engine)
    , union_table_merge_rotated_tables(settings_.union_table_merge_rotated_tables)
    , union_table_cluster(settings_.union_table_cluster)
    , flush_overcommit_wait_time_microseconds(settings_.flush_overcommit_wait_time_microseconds)
    , flush_memory_tracker_description("System log flush of " + table_id.getFullTableName())
    , flush_policy(std::make_unique<DefaultSystemLogFlushPolicy>(getSystemTableSkipAliasColumnsOption(context_->getConfigRefSlow())))
{
    /// The columns are taken once, not in every iteration of the loop: with `-fstrict-vtable-pointers`, clang deletes
    /// the second iteration of a loop that creates an object with a vtable in every iteration,
    /// see https://github.com/llvm/llvm-project/issues/247718
    const ColumnsDescription columns = log_element.getColumnsDescription();
    for (const auto * column : {"clickhouse_version", "system_processor"})
        if (!columns.has(column))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "System log {} does not declare the common column {}", table_id.getNameForLogs(), column);

    create_query = getCreateTableQuery()->formatWithSecretsOneLine();
    if (union_table_merge_rotated_tables || !union_table_cluster.empty())
        union_create_query = getCreateUnionTableQuery()->formatWithSecretsOneLine();
    chassert(settings_.queue_settings.database == DatabaseCatalog::SYSTEM_DATABASE);

    SystemLogMetrics::createFlushCounters(table_id.getDatabaseName(), table_id.getTableName());
}

SystemLogImpl::~SystemLogImpl()
{
    Base::stopFlushThread();
}

void SystemLogImpl::shutdown()
{
    Base::stopFlushThread();

    auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext());
    if (table)
        table->flushAndShutdown();
}


void SystemLogImpl::savingThreadFunction()
{
    MemorySamplingBlockerInThread block_memory_samples(log_element.is_trace_log);

    DB::setThreadName(ThreadName::SYSTEM_LOG_FLUSH);

    while (true)
    {
        try
        {
            auto result = queue->pop();

            if (result.is_shutdown)
            {
                LOG_TRACE(log, "Terminating");
                return;
            }

            if (result.logs)
            {
                flushImpl(*result.logs, result.last_log_index);
            }
            else if (result.create_table_force)
            {
                prepareTable();
                queue->confirm(result.last_log_index);
            }
        }
        catch (...)
        {
            /// The logger has the name of the table.
            tryLogCurrentException(log);
        }
    }
}


void SystemLogImpl::flushImpl(SystemLogQueueBase::Batch & to_flush, uint64_t to_flush_end)
{
    auto component_guard = Coordination::setCurrentComponent("SystemLog::flushImpl");
    Stopwatch stopwatch;
    UInt64 prepare_table_time = 0;
    UInt64 prepare_insert_data_to_block = 0;
    UInt64 execute_insert_time = 0;
    UInt64 confirm_time = 0;
    size_t flush_size = to_flush.size();
    bool is_manual_flush = flush_policy->isManualFlush(to_flush_end);

    try
    {
        LOG_TRACE(log, "Flushing system log, {} entries to flush up to offset {}",
            to_flush.size(), to_flush_end);

        fiu_do_on(FailPoints::sleep_in_logs_flush,
        {
            sleepForSeconds(30);
        });

        fiu_do_on(FailPoints::system_log_flush_throw,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failed to flush system log {}", table_id.getNameForLogs());
        });

        /// We check for existence of the table and create it as needed at every
        /// flush. This is done to allow user to drop the table at any moment
        /// (new empty table will be created automatically). BTW, flush method
        /// is called from single thread.
        prepareTable();
        prepare_table_time = stopwatch.elapsedMilliseconds();
        stopwatch.restart();

        /// With its own thread group, the flush (also in pool threads that inherit the group) asks the overcommit tracker
        /// to stop another query when the server memory limit is reached, instead of failing. It is not in `ProcessList`,
        /// so it is never stopped itself.
        ThreadGroupPtr flush_thread_group;
        if (flush_overcommit_wait_time_microseconds != 0)
        {
            flush_thread_group = ThreadGroup::createWithoutQueryContext(getContext());
            flush_thread_group->memory_tracker.setDescription(flush_memory_tracker_description.c_str());
            flush_thread_group->memory_tracker.setOvercommitWaitingTime(flush_overcommit_wait_time_microseconds);
        }
        ThreadGroupSwitcher thread_group_switcher(flush_thread_group, ThreadName::SYSTEM_LOG_FLUSH);

        ColumnsWithTypeAndName log_element_columns;
        auto log_element_names_and_types = log_element.getColumnsDescription();

        for (const auto & name_and_type : log_element_names_and_types.getAll())
            log_element_columns.emplace_back(name_and_type.type, name_and_type.name);

        Block block(std::move(log_element_columns));

        MutableColumns columns = block.mutateColumns();

        for (auto & column : columns)
            column->reserve(flush_size);

        to_flush.moveToBlock(columns);

        block.setColumns(std::move(columns));
        prepare_insert_data_to_block = stopwatch.elapsedMilliseconds();
        stopwatch.restart();

        /// We write to table indirectly, using InterpreterInsertQuery.
        /// This is needed to support DEFAULT-columns in table.

        auto insert = make_intrusive<ASTInsertQuery>();
        insert->table_id = table_id;

        /// Explicitly specify column names to avoid mismatch when the table
        /// has been altered (e.g. columns added) between prepareTable() and this INSERT.
        auto columns_ast = make_intrusive<ASTExpressionList>();
        for (const auto & name : block.getNames())
            columns_ast->children.emplace_back(make_intrusive<ASTIdentifier>(name));
        insert->columns = std::move(columns_ast);

        ASTPtr query_ptr = std::move(insert);

        // we need query context to do inserts to target table with MV containing subqueries or joins
        auto insert_context = Context::createCopy(context);
        insert_context->makeQueryContext();
        addSettingsForQuery(insert_context, IAST::QueryKind::Insert);

        InterpreterInsertQuery interpreter(
            query_ptr,
            insert_context,
            /* allow_materialized */ false,
            /* no_squash */ false,
            /* no_destination */ false,
            /* async_isnert */ false);
        BlockIO io = interpreter.execute();

        PushingPipelineExecutor executor(io.pipeline);

        executor.start();
        executor.push(block);
        executor.finish();

        flush_policy->afterFlush(io, is_manual_flush, flush_size);
        execute_insert_time = stopwatch.elapsedMilliseconds();
        stopwatch.restart();

        /// This must stay the last statement of the `try` block: if a later statement throws,
        /// the same flush is counted both as a success and as a failure.
        SystemLogMetrics::onFlushSuccess(table_id.getDatabaseName(), table_id.getTableName(), flush_size);
    }
    catch (...)
    {
        if (is_manual_flush)
            flush_policy->cancelManualFlush();
        ProfileEvents::increment(ProfileEvents::SystemLogErrorOnFlush);
        SystemLogMetrics::onFlushFailure(table_id.getDatabaseName(), table_id.getTableName(), flush_size);
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Failed to flush system log {} with {} entries up to offset {}",
            table_id.getNameForLogs(), flush_size, to_flush_end));
    }

    queue->confirm(to_flush_end);
    confirm_time = stopwatch.elapsedMilliseconds();

    UInt64 total_time = prepare_table_time + prepare_insert_data_to_block + execute_insert_time + confirm_time;
    if (total_time > 100)
        LOG_TRACE(
            log,
            "Flushed system log up to offset {}. Entries {}. Timings: Prepare={}ms, Block={}ms, Insert={}ms, Confirm={}ms",
            to_flush_end,
            flush_size,
            prepare_table_time,
            prepare_insert_data_to_block,
            execute_insert_time,
            confirm_time);
    else
        LOG_TRACE(log, "Flushed system log up to offset {}. Entries {}. ({} ms)", to_flush_end, flush_size, total_time);
}

StoragePtr SystemLogImpl::getStorage() const
{
    return DatabaseCatalog::instance().tryGetTable(table_id, getContext());
}

void SystemLogImpl::prepareTable()
{
    auto component_guard = Coordination::setCurrentComponent("SystemLog::prepareTable");
    String description = table_id.getNameForLogs();

    auto table = getStorage();
    if (table)
    {
        if (old_create_query.empty())
        {
            old_create_query = getCreateTableQueryClean(table_id, getContext())->formatWithSecretsOneLine();
            if (old_create_query.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty CREATE QUERY for {}", backQuoteIfNeed(table_id.table_name));
        }

        if (old_create_query != create_query)
        {
            auto old_create_query_ast = getCreateTableQueryClean(table_id, getContext());
            auto expected_create_query_ast = getCreateTableQuery();

            auto & expected_create = expected_create_query_ast->as<ASTCreateQuery &>();
            const String expected_comment = expected_create.comment
                ? expected_create.comment->as<ASTLiteral &>().value.safeGet<String>()
                : String{};

            auto format_without_comment = [](ASTPtr query_ast)
            {
                auto & create = query_ast->as<ASTCreateQuery &>();
                create.reset(create.comment);
                return query_ast->formatWithSecretsOneLine();
            };

            if (format_without_comment(old_create_query_ast) == format_without_comment(expected_create_query_ast))
            {
                LOG_DEBUG(log, "Updating the comment of existing system log table {}", description);

                auto alter_context = Context::createCopy(context);
                alter_context->makeQueryContext();
                addSettingsForQuery(alter_context, IAST::QueryKind::Alter);

                auto alter_command = make_intrusive<ASTAlterCommand>();
                alter_command->type = ASTAlterCommand::MODIFY_COMMENT;
                alter_command->set(alter_command->comment, make_intrusive<ASTLiteral>(expected_comment));

                auto alter_commands = make_intrusive<ASTExpressionList>();
                alter_commands->children.push_back(alter_command);

                auto alter_query = make_intrusive<ASTAlterQuery>();
                alter_query->alter_object = ASTAlterQuery::AlterObjectType::TABLE;
                alter_query->setDatabase(table_id.database_name);
                alter_query->setTable(table_id.table_name);
                alter_query->command_list = alter_commands.get();
                alter_query->children.push_back(alter_commands);

                InterpreterAlterQuery(alter_query, alter_context).execute();
                old_create_query = create_query;
            }
        }

        if (old_create_query != create_query)
        {
            /// Rename the existing table.
            int suffix = 0;
            while (DatabaseCatalog::instance().isTableExist(
                {table_id.database_name, table_id.table_name + "_" + toString(suffix)}, getContext()))
                ++suffix;

            const String rotated_table_name = table_id.table_name + "_" + toString(suffix);
            const auto old_metadata_snapshot = table->getInMemoryMetadataPtr(getContext(), false);
            const char * rotated_documentation_source
                = getSystemTableDocumentationSourceFromComment(old_metadata_snapshot->comment);

            ASTRenameQuery::Element elem
            {
                ASTRenameQuery::Table
                {
                    table_id.database_name.empty() ? nullptr : make_intrusive<ASTIdentifier>(table_id.database_name),
                    make_intrusive<ASTIdentifier>(table_id.table_name)
                },
                ASTRenameQuery::Table
                {
                    table_id.database_name.empty() ? nullptr : make_intrusive<ASTIdentifier>(table_id.database_name),
                    make_intrusive<ASTIdentifier>(rotated_table_name)
                }
            };

            LOG_DEBUG(
                log,
                "Existing table {} for system log has obsolete or different structure. Renaming it to {}.\nOld: {}\nNew: {}\n.",
                description,
                backQuoteIfNeed(elem.to.getTable()),
                old_create_query,
                create_query);

            auto rename = make_intrusive<ASTRenameQuery>(ASTRenameQuery::Elements{std::move(elem)});

            ActionLock merges_lock;
            if (DatabaseCatalog::instance().getDatabase(table_id.database_name)->getUUID() == UUIDHelpers::Nil)
                merges_lock = table->getActionLock(ActionLocks::PartsMerge);

            auto query_context = Context::createCopy(context);
            query_context->makeQueryContext();
            addSettingsForQuery(query_context, IAST::QueryKind::Rename);

            InterpreterRenameQuery interpreter_rename(rename, query_context);
            /// Views over the log read it by name, so they stay with the name, not with the archived table.
            interpreter_rename.setKeepSourceViewDependencies(true);
            interpreter_rename.execute();

            if (rotated_documentation_source)
                registerSystemTableDocumentationSource(rotated_table_name, rotated_documentation_source);

            /// Mark the old (renamed) table as readonly if it's a non-replicated MergeTree without a TTL.
            /// This prevents the old table from wasting CPU on background operations.
            ///
            /// `table_readonly` is only supported for `StorageMergeTree`: `StorageReplicatedMergeTree`
            /// rejects `ALTER TABLE ... MODIFY SETTING table_readonly` with `NOT_IMPLEMENTED`, so issuing
            /// it for a replicated system log table (configured via a custom `<engine>`) would throw and
            /// abort the flush, losing the current batch of log entries. Skip the marking in that case.
            ///
            /// A `table_readonly` table performs no modifications on disk at all, including TTL drop/delete
            /// merges. So if a system log table is configured with a TTL (e.g. `event_date + INTERVAL 30 DAY
            /// DELETE`), marking it readonly would prevent its expired data from ever being reclaimed. Keep
            /// such tables writable so background TTL still runs. In the default open-source configuration
            /// most system logs (including `query_log`) have no TTL, so their rotated tables are frozen as
            /// readonly; only the few logs configured with a TTL stay writable.
            ///
            /// Marking the old table read-only is purely an optimization and must never break log rotation.
            /// The rename has already succeeded above, so if applying the setting throws (for example, a
            /// transient error, or the table being dropped concurrently), swallow it, log it, and continue
            /// to create the new table. Letting the exception propagate would abort `flushImpl` and discard
            /// the current batch of log entries.
            try
            {
                StorageID old_table_id(table_id.database_name, rotated_table_name);
                auto old_table = DatabaseCatalog::instance().tryGetTable(old_table_id, getContext());

                bool old_table_has_ttl = false;
                if (old_table)
                {
                    auto old_metadata = old_table->getInMemoryMetadataPtr(getContext(), false);
                    old_table_has_ttl = old_metadata->hasAnyTTL();
                }

                if (old_table && old_table->isMergeTree() && !old_table->supportsReplication() && !old_table_has_ttl)
                {
                    auto alter_context = Context::createCopy(context);
                    alter_context->makeQueryContext();
                    addSettingsForQuery(alter_context, IAST::QueryKind::Alter);

                    auto alter_command = make_intrusive<ASTAlterCommand>();
                    alter_command->type = ASTAlterCommand::MODIFY_SETTING;

                    auto settings_changes = make_intrusive<ASTSetQuery>();
                    settings_changes->is_standalone = false;
                    settings_changes->changes.push_back({"table_readonly", Field(true)});
                    alter_command->settings_changes = settings_changes.get();
                    alter_command->children.push_back(settings_changes);

                    auto alter_commands = make_intrusive<ASTExpressionList>();
                    alter_commands->children.push_back(alter_command);

                    auto alter_query = make_intrusive<ASTAlterQuery>();
                    alter_query->alter_object = ASTAlterQuery::AlterObjectType::TABLE;
                    alter_query->setDatabase(old_table_id.database_name);
                    alter_query->setTable(old_table_id.table_name);
                    alter_query->command_list = alter_commands.get();
                    alter_query->children.push_back(alter_commands);

                    InterpreterAlterQuery(alter_query, alter_context).execute();
                }
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to mark the rotated system log table as readonly; continuing with rotation");
            }

            /// The required table will be created.
            table = nullptr;

            /// The union table (if configured) pins the structure of the current table,
            /// so it has to be re-checked after the rotation.
            union_table_check_pending = true;
            union_table_broken = false;
        }
        else if (!is_prepared)
            LOG_DEBUG(log, "Will use existing table {} for {}", description, log_element.name());
    }

    if (!table)
    {
        /// Create the table.
        LOG_DEBUG(log, "Creating new table {} for {}", description, log_element.name());

        auto query_context = Context::createCopy(context);
        query_context->makeQueryContext();

        addSettingsForQuery(query_context, IAST::QueryKind::Create);

        auto create_query_ast = getCreateTableQuery();
        InterpreterCreateQuery interpreter(create_query_ast, query_context);
        interpreter.setInternal(true);
        interpreter.setIsSystemLogTable(true);
        interpreter.execute();

        table = DatabaseCatalog::instance().getTable(table_id, getContext());

        old_create_query.clear();
    }

    is_prepared = true;

    prepareUnionTable();
}

void SystemLogImpl::prepareUnionTable()
{
    if (union_create_query.empty() || union_table_broken)
        return;

    try
    {
        auto union_table = DatabaseCatalog::instance().tryGetTable(union_table_id, getContext());

        /// The definition is verified at the first flush and after each rotation of the log
        /// table; on other flushes only recreate the union table if it was dropped by a user.
        if (!union_table_check_pending && union_table)
            return;

        const auto & database_engine = DatabaseCatalog::instance().getDatabase(union_table_id.database_name)->getEngineName();
        if (database_engine != "Atomic" && database_engine != "Replicated" && database_engine != "Shared")
        {
            LOG_INFO(
                log,
                "Not creating {}: it is only supported for the Atomic, Replicated and Shared database engines,"
                " while the database {} has the engine {}",
                union_table_id.getNameForLogs(),
                backQuoteIfNeed(union_table_id.database_name),
                database_engine);
            union_table_broken = true;
            return;
        }

        if (union_table)
        {
            ASTPtr existing_create_query_ast = getCreateTableQueryClean(union_table_id, getContext());
            String existing_create_query = existing_create_query_ast->formatWithSecretsOneLine();
            if (existing_create_query == union_create_query)
            {
                union_table_check_pending = false;
                return;
            }

            /// Replacing the table drops the old one together with all of its data, which is only
            /// acceptable for a stateless proxy over a table function - the shape this feature
            /// generates. A user table that happens to occupy the name (the `all_...` names are not
            /// reserved, and a hand-rolled union table is exactly what users created before this
            /// feature existed) is left untouched instead.
            const auto * existing_create = existing_create_query_ast->as<ASTCreateQuery>();
            if (!existing_create || !isGeneratedUnionTableDefinition(*existing_create))
            {
                LOG_WARNING(
                    log,
                    "Not creating {}: a table with this name already exists and it was not created by the"
                    " `create_union_system_log_tables` feature, so it may contain data. Drop or rename it"
                    " to let the union table be created at the next flush of the log.\nExisting definition: {}",
                    union_table_id.getNameForLogs(),
                    /// The table is user-owned and may use a secret-bearing engine or table function.
                    existing_create_query_ast->formatForLogging());
                /// This is a recoverable state, unlike `union_table_broken`: the check is not repeated
                /// (and the warning is not written again) while the user table is in place, but as soon
                /// as the name becomes free, the union table is created at the next flush.
                union_table_check_pending = false;
                return;
            }

            LOG_DEBUG(
                log,
                "Existing table {} has an obsolete or different definition. Recreating it.\nOld: {}\nNew: {}\n.",
                union_table_id.getNameForLogs(),
                existing_create_query_ast->formatForLogging(),
                union_create_query);
        }
        else
        {
            LOG_DEBUG(log, "Creating new table {} for {}", union_table_id.getNameForLogs(), log_element.name());
        }

        /// Replacing the table may wait for the previous one to be dropped, which cannot
        /// happen while it is still referenced here.
        union_table.reset();

        auto query_context = Context::createCopy(context);
        query_context->makeQueryContext();
        addSettingsForQuery(query_context, IAST::QueryKind::Create);
        /// Replacing the union table drops the previous one, and users may have created
        /// dependencies on it; as with the rotation of the log tables, this automatic
        /// operation must not fail because of them.
        query_context->setSetting("check_table_dependencies", Field{false});
        query_context->setSetting("check_referential_table_dependencies", Field{false});

        ASTPtr create_query_ast = getCreateUnionTableQuery();
        auto & create = create_query_ast->as<ASTCreateQuery &>();
        /// The union table has no state, so it is always possible to recreate it.
        /// CREATE OR REPLACE swaps the old and the new table with an atomic exchange
        /// and also works when the table does not exist.
        create.create_or_replace = true;
        create.replace_table = true;

        InterpreterCreateQuery interpreter(create_query_ast, query_context);
        interpreter.setInternal(true);
        interpreter.execute();

        union_table_check_pending = false;
    }
    catch (...)
    {
        /// The log table must keep flushing even if the union table cannot be created
        /// (for example, the configured cluster does not exist).
        union_table_broken = true;
        tryLogCurrentException(
            log,
            fmt::format(
                "Failed to prepare {}. The creation will not be retried until a restart of the server"
                " or a rotation of the log table",
                union_table_id.getNameForLogs()));
    }
}

void SystemLogImpl::addSettingsForQuery(ContextMutablePtr & mutable_context, IAST::QueryKind query_kind) const
{
    if (query_kind == IAST::QueryKind::Insert)
    {
        /// We always want to deliver the data to the original table regardless of the MVs
        mutable_context->setSetting("materialized_views_ignore_errors", true);
        flush_policy->addInsertSettings(mutable_context);
    }
    else if (query_kind == IAST::QueryKind::Rename)
    {
        /// As this operation is performed automatically we don't want it to fail because of user dependencies on log tables
        mutable_context->setSetting("check_table_dependencies", Field{false});
        mutable_context->setSetting("check_referential_table_dependencies", Field{false});
    }
    else if (query_kind == IAST::QueryKind::Alter)
    {
        /// The metadata of the widest system log tables (e.g. `metric_log`, whose columns follow
        /// the ever-growing set of profile events and metrics) can exceed the default
        /// `max_query_size`, and `ALTER` validates the size of the resulting metadata against it
        /// to keep tables loadable by user queries. Loading the metadata at startup parses it
        /// with an unlimited query size, so the limit must not fail this internal `ALTER`
        /// (e.g. marking a rotated table as readonly).
        mutable_context->setSetting("max_query_size", Field{UInt64{0}});
    }
    else if (query_kind == IAST::QueryKind::Create)
    {
        /// Ensure system tables keep a stable schema.
        /// Disable user-configurable type-related settings to avoid implicit data type changes.
        /// This applies to the log table as well as to its union table: both are created from
        /// the same explicit column list, so a session that flips one of these settings would
        /// otherwise be able to give them different structures, which makes the union table
        /// mismatch its definition on every check and be recreated on every flush.
        /// Note: `data_type_default_nullable` is the live half of this pin (several log tables
        /// declare plain types that it would wrap into `Nullable`), while `flatten_nested` is
        /// defensive: no system log element currently declares a `Nested` column, so it only
        /// protects future schema additions and cannot be exercised by a regression test today.
        mutable_context->setSetting("flatten_nested", false);
        mutable_context->setSetting("data_type_default_nullable", false);
    }
}

/// Replace references to ALIAS columns with their expressions.
static void replaceAliasColumns(ASTPtr & ast, const std::unordered_map<String, ASTPtr> & alias_expressions)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (auto it = alias_expressions.find(identifier->name()); it != alias_expressions.end())
            ast = it->second->clone();
        return;
    }

    /// The assigned column is a name, not an expression, so only an alias to a renamed column can be mapped.
    if (auto * assignment = ast->as<ASTAssignment>())
    {
        if (auto it = alias_expressions.find(assignment->column_name); it != alias_expressions.end())
            if (const auto * target = it->second->as<ASTIdentifier>())
                assignment->column_name = target->name();
    }

    for (auto & child : ast->children)
    {
        const IAST * old_ptr = child.get();
        replaceAliasColumns(child, alias_expressions);

        /// Some AST classes have pointers to children elements as members (e.g. the keys of `TTL ... GROUP BY`).
        if (child.get() != old_ptr)
            ast->updatePointerToChild(old_ptr, child);
    }
}

ASTPtr SystemLogImpl::getCreateTableQuery()
{
    auto create = make_intrusive<ASTCreateQuery>();

    create->setDatabase(table_id.database_name);
    create->setTable(table_id.table_name);

    auto new_columns_list = make_intrusive<ASTColumns>();
    auto ordinary_columns = log_element.getColumnsDescription();
    auto alias_columns = log_element.getNamesAndAliases();
    /// S3-backed engines do not support alias columns; `shouldSkipAliasColumns` returns
    /// `true` for `SharedSystemLogFlushPolicy` and for `DefaultSystemLogFlushPolicy` when
    /// `system_tables.skip_alias_columns` is set to `true` in config.
    if (flush_policy->shouldSkipAliasColumns())
    {
        /// Some logs keep their user-facing interface only in the alias columns
        /// (the `bucketed` schema of `system.metric_log` stores everything in a single Map
        /// column and exposes every metric as an alias). Silently dropping the aliases would
        /// silently break every query against such a table, so reject the combination instead.
        if (log_element.alias_columns_are_required)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The table {} cannot be created without alias columns, but they are disabled "
                "(the storage does not support them, or "
                "`system_tables.skip_alias_columns` is set in the configuration). "
                "Use another schema of this table",
                table_id.getFullTableName());
    }
    else
        ordinary_columns.setAliases(alias_columns);

    ParserStorageWithComment storage_parser;

    ASTPtr storage_with_comment_ast = parseQuery(
        storage_parser, storage_def.data(), storage_def.data() + storage_def.size(),
        "Storage to create table for " + log_element.name(), 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    StorageWithComment & storage_with_comment = storage_with_comment_ast->as<StorageWithComment &>();

    /// The default engine string wraps `PARTITION BY` / `ORDER BY` / `PRIMARY KEY` /
    /// `SAMPLE BY` arguments in artificial parentheses so the parser accepts both
    /// single-expression and tuple forms. Clear the `parenthesized` flag so the formatter
    /// does not emit those artificial wrapping parens in `system.tables.engine_full`.
    if (auto * storage = storage_with_comment.storage->as<ASTStorage>())
    {
        /// Key and TTL expressions cannot use ALIAS columns, while the configuration may
        /// still reference renamed columns that are kept as aliases for compatibility
        /// (e.g. `finish_date` in `system.opentelemetry_span_log`), so replace them with
        /// the aliased expressions.
        if (!alias_columns.empty())
        {
            std::unordered_map<String, ASTPtr> alias_expressions;
            ParserExpression expression_parser;
            for (const auto & alias : alias_columns)
                alias_expressions[alias.name] = parseQuery(expression_parser, alias.expression,
                    "expression for alias column " + backQuote(alias.name),
                    0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

            auto replace_aliases = [&](IAST *& key)
            {
                if (!key)
                    return;
                ASTPtr new_key = key->ptr();
                replaceAliasColumns(new_key, alias_expressions);
                if (new_key.get() != key)
                    storage->replace(key, new_key);
            };
            replace_aliases(storage->partition_by);
            replace_aliases(storage->order_by);
            replace_aliases(storage->primary_key);
            replace_aliases(storage->sample_by);
            replace_aliases(storage->ttl_table);
        }

        if (storage->partition_by)
            storage->partition_by->setParenthesized(false);
        if (storage->order_by)
            storage->order_by->setParenthesized(false);
        if (storage->primary_key)
            storage->primary_key->setParenthesized(false);
        if (storage->sample_by)
            storage->sample_by->setParenthesized(false);
    }

    create->set(create->storage, storage_with_comment.storage);
    create->set(create->comment, storage_with_comment.comment);

    const auto & engine = create->storage->engine->as<ASTFunction &>();

    /// System log tables (especially `metric_log`) are wide and high-ingest; an implicit
    /// min-max index per numeric column noticeably slows ingestion without helping typical
    /// log queries (which scan by `event_time` / `event_date`). `readSystemLogSettings` disables
    /// the implicit index for the auto-generated engine string, but a config-supplied explicit
    /// `<engine>` is taken verbatim and would otherwise bypass that opt-out. Ensure the opt-out
    /// here for every MergeTree-family system log, unless the configured engine explicitly sets
    /// the value (in which case the user's choice is preserved).
    if (endsWith(engine.name, "MergeTree"))
    {
        if (!create->storage->settings)
        {
            auto settings_ast = make_intrusive<ASTSetQuery>();
            settings_ast->is_standalone = false;
            create->storage->set(create->storage->settings, settings_ast);
        }
        create->storage->settings->changes.insertSetting("add_minmax_index_for_numeric_columns", Field(UInt64(0)));
    }

    /// The column codecs of system logs are built in, they do not come from the configuration.
    if (StorageFactory::instance().refusesColumnCodecs(engine.name))
        for (const auto & name : ordinary_columns.getNamesOfPhysical())
            ordinary_columns.modify(name, [](ColumnDescription & column)
            {
                column.codec.reset();
                column.subcolumn_codecs.clear();
            });

    new_columns_list->set(new_columns_list->columns, InterpreterCreateQuery::formatColumns(ordinary_columns));

    /// Add secondary indexes (minmax on time columns) for MergeTree engines only,
    /// since other engines (e.g. Null) do not support skipping indices.
    if (endsWith(engine.name, "MergeTree"))
    {
        auto indices = make_intrusive<ASTExpressionList>();

        auto add_index = [&](const char * definition)
        {
            ParserIndexDeclaration parser;
            ASTPtr ast = parseQuery(parser, definition, definition + strlen(definition),
                "index declaration for " + log_element.name(), 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            indices->children.push_back(ast);
        };

        if (ordinary_columns.has("event_time"))
            add_index("event_time_index event_time TYPE minmax GRANULARITY 1");
        if (ordinary_columns.has("event_time_microseconds"))
            add_index("event_time_microseconds_index event_time_microseconds TYPE minmax GRANULARITY 1");

        if (ordinary_columns.has("query_id"))
            add_index("query_id_index query_id TYPE bloom_filter(0.001) GRANULARITY 1");
        if (ordinary_columns.has("initial_query_id"))
            add_index("initial_query_id_index initial_query_id TYPE bloom_filter(0.001) GRANULARITY 1");

        if (!indices->children.empty())
            new_columns_list->set(new_columns_list->indices, indices);
    }

    create->set(create->columns_list, new_columns_list);

    /// Write additional (default) settings for MergeTree engine to make it make it possible to compare ASTs
    /// and recreate tables on settings changes.
    if (endsWith(engine.name, "MergeTree"))
    {
        auto storage_settings = std::make_unique<MergeTreeSettings>(getContext()->getMergeTreeSettings());
        storage_settings->loadFromQuery(*create->storage, getContext(), false);
    }

    return create;
}

ASTPtr SystemLogImpl::getCreateUnionTableQuery()
{
    auto create = make_intrusive<ASTCreateQuery>();

    create->setDatabase(union_table_id.database_name);
    create->setTable(union_table_id.table_name);

    /// The columns are specified explicitly (instead of being derived from the table function),
    /// so that the union table always pins the up-to-date structure of the log table: the
    /// dynamically derived structure could include obsolete columns of the rotated tables.
    /// Note: unlike the log table itself, no skipping indices - they are not supported for
    /// tables created over a table function.
    auto new_columns_list = make_intrusive<ASTColumns>();
    auto ordinary_columns = log_element.getColumnsDescription();
    auto alias_columns = log_element.getNamesAndAliases();
    if (log_element.is_bucketed_metric_log)
    {
        /// The `Enum16` keys of `metrics` are numbered by the position of a metric, which changes between versions,
        /// and a cast between two such enums fails or relabels the keys. A `String` key is cast by name.
        ordinary_columns.modify("metrics", [](ColumnDescription & column)
        {
            const auto & map_type = typeid_cast<const DataTypeMap &>(*column.type);
            column.type = make_intrusive<DataTypeMap>(
                make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), map_type.getValueType());
        });

        /// The per-metric columns of the `bucketed` schema are `ALIAS metrics['...']`, while the rotated
        /// tables of the `wide` schema (which was the default before) have them as ordinary columns and
        /// have no `metrics` column at all. An `ALIAS` in the union table would be expanded before reading
        /// and give the default values for the rotated `wide` tables, so declare these columns as physical
        /// ones: then every underlying table provides them on its own, either physically or as its `ALIAS`.
        /// They are `MATERIALIZED` rather than ordinary, so that, like the `ALIAS` columns of the log table,
        /// they are not expanded by an asterisk: `SELECT *` would otherwise compute a thousand of them.
        if (!flush_policy->shouldSkipAliasColumns())
        {
            ColumnsDescription materialized_columns;
            materialized_columns.setAliases(std::move(alias_columns));
            for (auto column : materialized_columns)
            {
                column.default_desc.kind = ColumnDefaultKind::Materialized;
                ordinary_columns.add(std::move(column));
            }
        }
    }
    else if (!flush_policy->shouldSkipAliasColumns())
        ordinary_columns.setAliases(alias_columns);
    new_columns_list->set(new_columns_list->columns, InterpreterCreateQuery::formatColumns(ordinary_columns));
    create->set(create->columns_list, new_columns_list);

    /// The `merge` table function selects the log table itself along with its rotated
    /// versions (`query_log`, `query_log_0`, `query_log_1`, ...), but not the union table.
    ASTPtr merge_table_function;
    if (union_table_merge_rotated_tables)
        merge_table_function = makeASTFunction(
            "merge",
            make_intrusive<ASTLiteral>(table_id.database_name),
            make_intrusive<ASTLiteral>(fmt::format("^{}(_[0-9]+)?$", escapeStringForRegexp(table_id.table_name))));

    String comment;
    ASTPtr table_function;
    if (!union_table_cluster.empty())
    {
        /// Reading from the union table should not fail because some of the replicas
        /// are unavailable. The setting stored in the table definition is overridable:
        /// it takes effect only when `skip_unavailable_shards` is not set for the query.
        auto settings = make_intrusive<ASTSetQuery>();
        settings->is_standalone = false;
        settings->changes.emplace_back("skip_unavailable_shards", true);

        if (merge_table_function)
        {
            table_function = makeASTFunction(
                "clusterAllReplicas", make_intrusive<ASTLiteral>(union_table_cluster), merge_table_function, settings);
            comment = fmt::format(
                "Union of the {} tables (including the rotated versions) across all replicas of the cluster {}.",
                backQuote(table_id.table_name),
                backQuote(union_table_cluster));
        }
        else
        {
            table_function = makeASTFunction(
                "clusterAllReplicas",
                make_intrusive<ASTLiteral>(union_table_cluster),
                make_intrusive<ASTLiteral>(table_id.database_name),
                make_intrusive<ASTLiteral>(table_id.table_name),
                settings);
            comment = fmt::format(
                "Union of the {} tables across all replicas of the cluster {}.",
                backQuote(table_id.table_name),
                backQuote(union_table_cluster));
        }
    }
    else
    {
        table_function = merge_table_function;
        comment = fmt::format(
            "Union of the {} table and its rotated versions.", backQuote(table_id.table_name));
    }

    create->set(create->as_table_function, table_function);

    /// The marker is checked by `isGeneratedUnionTableDefinition`.
    comment += fmt::format("\n\n{}", union_table_ownership_marker);
    create->set(create->comment, make_intrusive<ASTLiteral>(comment));

    return create;
}

/// What remains of a system log for every type of the log element: a constructor, and `add` in the header.
template <typename LogElement>
static SystemLogElementInfo getSystemLogElementInfo()
{
    SystemLogElementInfo info;
    info.name = []() -> String { return LogElement::name(); };
    info.getColumnsDescription = []() -> ColumnsDescription { return LogElement::getColumnsDescription(); };
    info.getNamesAndAliases = []() -> NamesAndAliases { return LogElement::getNamesAndAliases(); };
    if constexpr (requires { LogElement::alias_columns_are_required; })
        info.alias_columns_are_required = LogElement::alias_columns_are_required;
    info.is_bucketed_metric_log = std::is_same_v<LogElement, BucketedMetricLogElement>;
    info.is_trace_log = std::is_same_v<LogElement, TraceLogElement>;
    return info;
}

template <typename LogElement>
SystemLog<LogElement>::SystemLog(
    ContextPtr context_,
    const SystemLogSettings & settings_,
    std::shared_ptr<SystemLogQueue<LogElement>> queue_)
    : SystemLogImpl(
        context_,
        settings_,
        queue_ ? std::move(queue_) : std::make_shared<SystemLogQueue<LogElement>>(settings_.queue_settings),
        getSystemLogElementInfo<LogElement>())
{
}

#define INSTANTIATE_SYSTEM_LOG(ELEMENT) template class SystemLog<ELEMENT>;
SYSTEM_LOG_ELEMENTS(INSTANTIATE_SYSTEM_LOG)
#if CLICKHOUSE_CLOUD
SYSTEM_LOG_ELEMENTS_CLOUD(INSTANTIATE_SYSTEM_LOG)
#endif

}
