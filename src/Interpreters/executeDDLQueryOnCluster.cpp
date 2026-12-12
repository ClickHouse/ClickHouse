#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/ContextAccess.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseReplicated.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLOnClusterQueryStatusSource.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DDLWorker.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTHelpers.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Processors/Sinks/EmptySink.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/PartitionCommands.h>
#include <Storages/StorageProxy.h>
#include <base/sort.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_distributed_ddl;
    extern const SettingsDistributedDDLOutputMode distributed_ddl_output_mode;
    extern const SettingsInt64 distributed_ddl_task_timeout;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
    extern const SettingsBool ignore_on_cluster_for_replicated_database;
}

namespace ServerSetting
{
    extern const ServerSettingsBool distributed_ddl_use_initial_user_and_roles;
}

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int QUERY_IS_PROHIBITED;
extern const int LOGICAL_ERROR;
}


bool isSupportedAlterTypeForOnClusterDDLQuery(int type)
{
    chassert(type != ASTAlterCommand::NO_TYPE);
    static const std::unordered_set<int> unsupported_alter_types{
        /// It's dangerous, because it may duplicate data if executed on multiple replicas. We can allow it after #18978
        ASTAlterCommand::ATTACH_PARTITION,
        /// Usually followed by ATTACH PARTITION
        ASTAlterCommand::FETCH_PARTITION,
        /// Logical error
        ASTAlterCommand::NO_TYPE,
    };

    return !unsupported_alter_types.contains(type);
}


/// A literal, or a tuple, an array or a `CAST` of literals, which needs no privilege to evaluate.
static bool isLiteralPartitionValue(const IAST & ast)
{
    if (ast.as<ASTLiteral>())
    {
        return true;
    }

    /// Only the arguments: the parameters of a function, e.g. `array(...)(...)`, are evaluated before the function is checked.
    const auto * function = ast.as<ASTFunction>();
    if (!function || function->parameters || function->children.size() != (function->arguments ? 1 : 0))
    {
        return false;
    }

    const auto * arguments = function->arguments ? function->arguments->as<ASTExpressionList>() : nullptr;
    if (function->name == "tuple" || function->name == "array")
    {
        return !arguments
            || std::ranges::all_of(arguments->children, [](const ASTPtr & argument) { return isLiteralPartitionValue(*argument); });
    }

    /// The conversions that a typed literal such as `DATE '2020-01-01'` is parsed into.
    if (function->name == "toDate" || function->name == "toDate32" || function->name == "toDateTime" || function->name == "toDateTime64")
    {
        return arguments && std::ranges::all_of(arguments->children, [](const ASTPtr & argument) { return argument->as<ASTLiteral>(); });
    }

    if (isFunctionCast(function) && arguments && arguments->children.size() == 2)
    {
        return isLiteralPartitionValue(*arguments->children[0]) && arguments->children[1]->as<ASTLiteral>();
    }

    return false;
}

void rejectPartitionValuesWithoutInitiatorUser(const IAST & ast)
{
    if (const auto * partition = ast.as<ASTPartition>())
    {
        if (partition->value && !isLiteralPartitionValue(*partition->value))
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The partition value {} is not a literal. The hosts of a query with ON CLUSTER evaluate it without the "
                "initiating user, so it can only be a literal, or a tuple, an array or a CAST of literals. To use an "
                "expression, let every host "
                "run the query as the initiating user: enable the server setting distributed_ddl_use_initial_user_and_roles "
                "on every host, and set distributed_ddl_entry_format_version to at least {}",
                partition->value->formatForErrorMessage(),
                DDLLogEntry::INITIATOR_USER_VERSION);
        }
        return;
    }

    /// `BACKUP` and `RESTORE` keep the partitions of their elements outside of the children.
    if (const auto * backup = ast.as<ASTBackupQuery>())
    {
        for (const auto & element : backup->elements)
        {
            if (!element.partitions)
            {
                continue;
            }
            for (const auto & partition : *element.partitions)
            {
                rejectPartitionValuesWithoutInitiatorUser(*partition);
            }
        }
    }

    for (const auto & child : ast.children)
    {
        rejectPartitionValuesWithoutInitiatorUser(*child);
    }
}

namespace
{

/// `partition_table` is the table whose partition key a partition value is of; null if `table` has no partition IDs.
void replacePartitionValuesWithIDsImpl(
    IAST & ast, const StoragePtr & table, const MergeTreeData * partition_table, const ContextPtr & context)
{
    if (auto * partition = ast.as<ASTPartition>())
    {
        if (!partition->value || isLiteralPartitionValue(*partition->value))
        {
            return;
        }

        if (!partition_table)
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The partition value {} is not a literal. The other replicas of a Replicated database evaluate it without the "
                "user, so for table {} it can only be a literal, or a tuple, an array or a CAST of literals",
                partition->value->formatForErrorMessage(),
                table->getStorageID().getNameForLogs());
        }

        const String partition_id = partition_table->getPartitionIDFromQuery(partition->ptr(), context);
        partition->children.clear();
        partition->value = nullptr;
        partition->fields_count.reset();
        partition->setPartitionID(make_intrusive<ASTLiteral>(partition_id));
        return;
    }

    /// The partition of `ATTACH PARTITION ... FROM` is a partition of the source table if its partition key is another one.
    if (const auto * command = ast.as<ASTAlterCommand>(); command && partition_table && command->type == ASTAlterCommand::REPLACE_PARTITION)
    {
        if (const auto partition_command = PartitionCommand::parse(command))
        {
            if (const auto source_table = partition_table->tryGetSourceTableWithDifferentPartitionKey(*partition_command, context))
            {
                for (const auto & child : ast.children)
                {
                    replacePartitionValuesWithIDsImpl(*child, table, source_table.get(), context);
                }
                return;
            }
        }
    }

    for (const auto & child : ast.children)
    {
        replacePartitionValuesWithIDsImpl(*child, table, partition_table, context);
    }
}

}

void replacePartitionValuesWithIDs(IAST & ast, const StoragePtr & table, const ContextPtr & context)
{
    const auto merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load);
    replacePartitionValuesWithIDsImpl(ast, table, merge_tree.get(), context);
}

static bool needsDefaultDatabaseForBareDictionaryOnCluster(const ASTPtr & query_ptr)
{
    const auto * system_query = query_ptr->as<ASTSystemQuery>();
    if (!system_query)
        return false;

    if (system_query->type != ASTSystemQuery::Type::RELOAD_DICTIONARY
        && system_query->type != ASTSystemQuery::Type::UNLOAD_DICTIONARY)
        return false;

    if (!system_query->table || system_query->database)
        return false;

    return true;
}


BlockIO executeDDLQueryOnCluster(const ASTPtr & query_ptr_, ContextPtr context, const DDLQueryOnClusterParams & params)
{
    OpenTelemetry::SpanHolder span(__FUNCTION__, OpenTelemetry::SpanKind::PRODUCER);

    if (context->getCurrentTransaction() && context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ON CLUSTER queries inside transactions are not supported");

    /// Remove FORMAT <fmt> and INTO OUTFILE <file> if exists
    ASTPtr query_ptr = query_ptr_->clone();
    ASTQueryWithOutput::resetOutputASTIfExist(*query_ptr);

    // XXX: serious design flaw since `ASTQueryWithOnCluster` is not inherited from `IAST`!
    auto * query = dynamic_cast<ASTQueryWithOnCluster *>(query_ptr.get());
    if (!query)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Distributed execution is not supported for such DDL queries");
    }

    if (!context->getSettingsRef()[Setting::allow_distributed_ddl])
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Distributed DDL queries are prohibited for the user");

    bool is_system_query = dynamic_cast<ASTSystemQuery *>(query_ptr.get()) != nullptr;
    bool replicated_ddl_queries_enabled = DatabaseCatalog::instance().canPerformReplicatedDDLQueries();

    if (!is_system_query && !replicated_ddl_queries_enabled)
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Replicated DDL queries are disabled");

    if (const auto * query_alter = query_ptr->as<ASTAlterQuery>())
    {
        for (const auto & command : query_alter->command_list->children)
        {
            if (!isSupportedAlterTypeForOnClusterDDLQuery(command->as<ASTAlterCommand&>().type))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported type of ALTER query");
        }
    }

    ClusterPtr cluster = params.cluster;
    if (!cluster)
    {
        query->cluster = context->getMacros()->expand(query->cluster);
        cluster = context->getCluster(query->cluster);
    }

    span.addAttribute("clickhouse.cluster", query->cluster);

    if (!cluster->areDistributedDDLQueriesAllowed())
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Distributed DDL queries are prohibited for the cluster");

    /// TODO: support per-cluster grant
    context->checkAccess(AccessType::CLUSTER);

    /// NOTE: if `async_load_databases = true`, then it block until ddl_worker is started, which includes startup of all related tables.
    DDLWorker & ddl_worker = context->getDDLWorker();

    /// Enumerate hosts which will be used to send query.
    auto addresses = cluster->filterAddressesByShardOrReplica(params.only_shard_num, params.only_replica_num);
    if (addresses.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No hosts defined to execute distributed DDL query");

    std::vector<HostID> hosts;
    hosts.reserve(addresses.size());
    for (const auto * address : addresses)
        hosts.emplace_back(*address);

    /// The current database in a distributed query need to be replaced with either
    /// the local current database or a shard's default database.
    AccessRightsElements access_to_check = params.access_to_check;
    bool need_replace_current_database = std::any_of(
        access_to_check.begin(),
        access_to_check.end(),
        [](const AccessRightsElement & elem) { return elem.isEmptyDatabase(); })
        || needsDefaultDatabaseForBareDictionaryOnCluster(query_ptr);

    bool use_local_default_database = false;
    const String & current_database = context->getCurrentDatabase();
    Strings access_check_default_databases{current_database};

    if (need_replace_current_database)
    {
        Strings host_default_databases;
        for (const auto * address : addresses)
        {
            if (!address->default_database.empty())
                host_default_databases.push_back(address->default_database);
            else
                use_local_default_database = true;
        }
        ::sort(host_default_databases.begin(), host_default_databases.end());
        host_default_databases.erase(std::unique(host_default_databases.begin(), host_default_databases.end()), host_default_databases.end());
        chassert(use_local_default_database || !host_default_databases.empty());

        if (use_local_default_database && !host_default_databases.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mixed local default DB and shard default DB in DDL query");

        if (use_local_default_database)
        {
            access_to_check.replaceEmptyDatabase(current_database);
        }
        else
        {
            access_check_default_databases = host_default_databases;
            for (size_t i = 0; i != access_to_check.size();)
            {
                auto & element = access_to_check[i];
                if (element.isEmptyDatabase())
                {
                    access_to_check.insert(access_to_check.begin() + i + 1, host_default_databases.size() - 1, element);
                    for (size_t j = 0; j != host_default_databases.size(); ++j)
                        access_to_check[i + j].replaceEmptyDatabase(host_default_databases[j]);
                    i += host_default_databases.size();
                }
                else
                    ++i;
            }
        }
    }

    AddDefaultDatabaseVisitor visitor(context, current_database, !use_local_default_database);
    visitor.visitDDL(query_ptr);

    /// The hosts have only these rights on named collections, see `DDLWorker::processTask`.
    access_to_check.append_range(getNamedCollectionsOfQuery(query_ptr).getRights());

    /// Check access rights, assume that all servers have the same users config
    context->checkAccess(access_to_check);

    DDLLogEntry entry;
    entry.hosts = std::move(hosts);
    /// Strip the initiator-only settings from the queued DDL query text too — the `DDLLogEntry` settings
    /// packet is stripped separately (in `setSettingsIfRequired`), but a worker parses `entry.query` before
    /// applying that packet, so an initiator-only setting written in the statement itself would otherwise
    /// reach an older worker as `UNKNOWN_SETTING` or be re-applied on a newer worker.
    ClusterProxy::stripInitiatorOnlySettingsFromDDLQuery(query_ptr);
    entry.query = query_ptr->formatWithSecretsOneLine();
    entry.initiator = ddl_worker.getCommonHostID();
    entry.setSettingsIfRequired(context);
    entry.tracing_context = OpenTelemetry::CurrentContext();
    entry.initial_query_id = context->getClientInfo().initial_query_id;
    if (context->getServerSettings()[ServerSetting::distributed_ddl_use_initial_user_and_roles])
    {
        entry.initiator_user = context->getUserName();
        entry.initiator_user_roles = context->getAccessControl().tryReadNames(context->getCurrentRoles());
    }

    /// The workers run the query as the initiator's user and roles only if the entry carries them.
    const bool workers_use_initiator_user = !entry.initiator_user.empty() && entry.version >= DDLLogEntry::INITIATOR_USER_VERSION;
    if (!workers_use_initiator_user)
    {
        rejectPartitionValuesWithoutInitiatorUser(*query_ptr);
    }
    if (params.additional_access_check)
        for (const auto & default_database : access_check_default_databases)
            params.additional_access_check(default_database, /* throw_if_unresolved = */ !workers_use_initiator_user);

    ddl_worker.updateHostIDs(entry.hosts);
    String node_path = ddl_worker.enqueueQuery(entry, params.retries_info);

    return getDDLOnClusterStatus(node_path, ddl_worker.getReplicasDir(), entry, context);
}

BlockIO getDDLOnClusterStatus(const String & node_path, const String & replicas_path, const DDLLogEntry & entry, ContextPtr context)
{
    BlockIO io;
    if (context->getSettingsRef()[Setting::distributed_ddl_task_timeout] == 0)
        return io;
    Strings hosts_to_wait;
    for (const HostID & host : entry.hosts)
        hosts_to_wait.push_back(host.toString());

    auto source = std::make_shared<DDLOnClusterQueryStatusSource>(node_path, replicas_path, context, hosts_to_wait);
    io.pipeline = QueryPipeline(std::move(source));

    if (context->getSettingsRef()[Setting::distributed_ddl_output_mode] == DistributedDDLOutputMode::NONE
        || context->getSettingsRef()[Setting::distributed_ddl_output_mode] == DistributedDDLOutputMode::NONE_ONLY_ACTIVE)
        io.pipeline.complete(std::make_shared<EmptySink>(io.pipeline.getSharedHeader()));

    return io;
}

bool maybeRemoveOnCluster(const ASTPtr & query_ptr, ContextPtr context)
{
    auto * query_on_cluster = dynamic_cast<ASTQueryWithOnCluster *>(query_ptr.get());
    if (!query_on_cluster || query_on_cluster->cluster.empty())
        return false;

    /// Extract the target database(s). For multi-element queries (RENAME / EXCHANGE TABLES)
    /// all elements must reference the same database, otherwise we can't safely pass through.
    String database_name;
    const String & current_database = context->getCurrentDatabase();

    if (const auto * with_table = dynamic_cast<const ASTQueryWithTableAndOutput *>(query_ptr.get()))
    {
        if (!with_table->table)
            return false;
        database_name = with_table->getDatabase();
        if (database_name.empty())
            database_name = current_database;
    }
    else if (const auto * rename = dynamic_cast<const ASTRenameQuery *>(query_ptr.get()))
    {
        if (rename->database)
            return false;  /// RENAME DATABASE: target DB does not yet have a Replicated catalog
        for (const auto & elem : rename->getElements())
        {
            String from = elem.from.getDatabase();
            String to = elem.to.getDatabase();
            if (from.empty())
                from = current_database;
            if (to.empty())
                to = current_database;
            if (from != to)
                return false;
            if (database_name.empty())
                database_name = from;
            else if (database_name != from)
                return false;
        }
        if (database_name.empty())
            return false;
    }
    else
    {
        return false;
    }

    auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
    if (!database || !database->shouldReplicateQuery(context, query_ptr))
        return false;

    if (!context->getSettingsRef()[Setting::ignore_on_cluster_for_replicated_database]
        && database_name != query_on_cluster->cluster)
        return false;

    /// It's a Replicated database and the query is replicated at the database level,
    /// so the ON CLUSTER clause is redundant when the cluster name matches the database name
    /// (the database's automatic cluster) or when `ignore_on_cluster_for_replicated_database` is set.
    query_on_cluster->cluster.clear();
    return true;
}

}
