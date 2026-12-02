#include <Storages/IStorageCluster.h>

#include <Common/Exception.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Core/QueryProcessingStage.h>
#include <IO/ConnectionTimeouts.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Planner/Utils.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/narrowPipe.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/IStorage.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageSnapshot.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Interpreters/SetSerialization.h>
#include <IO/WriteBufferFromString.h>
#include <Common/Base64.h>

#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <cctype>
#include <memory>
#include <unordered_map>


namespace ProfileEvents
{
    extern const Event Shards;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsBool skip_unavailable_shards;
    extern const SettingsString cluster_table_function_pushed_down_filter;
    extern const SettingsBool parallel_replicas_local_plan;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
}

namespace ErrorCodes
{
    extern const int ALL_CONNECTION_TRIES_FAILED;
}

namespace
{

/// Analyzer / wrap headers use `__tableN.col`; Iceberg min/max and hive partition
/// listing match DAG inputs against storage column names. Only used for inputs
/// that are neither physical columns nor known identifiers of this table
/// expression (wrap subquery planning restarts `N`).
std::string_view stripTableQualifier(std::string_view name)
{
    static constexpr std::string_view prefix = "__table";
    if (!name.starts_with(prefix))
        return name;

    size_t pos = prefix.size();
    while (pos < name.size() && std::isdigit(static_cast<unsigned char>(name[pos])))
        ++pos;

    if (pos > prefix.size() && pos < name.size() && name[pos] == '.')
        return name.substr(pos + 1);

    return name;
}

/// Inputs that are already physical storage columns are kept as is: a physical
/// column may itself be named `__table1.bid`, and stripping its prefix would
/// make the listing read a different column. Other inputs are resolved through
/// the planner's identifier-to-column mapping of this table expression.
std::optional<ActionsDAG> remapListingFilterInputsToStorageColumns(
    const ActionsDAG & filter,
    const StorageSnapshotPtr & storage_snapshot,
    const SelectQueryInfo & query_info)
{
    if (!storage_snapshot)
        return {};

    const auto options = GetColumnsOptions(GetColumnsOptions::All)
        .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader)
        .withSubcolumns();

    const auto identifier_to_column = query_info.buildNodeNameToInputNodeColumn();

    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> replacements;
    for (const auto * input : filter.getInputs())
    {
        if (input->type != ActionsDAG::ActionType::INPUT)
            continue;

        if (storage_snapshot->tryGetColumn(options, input->result_name))
            continue;

        String physical;
        if (auto it = identifier_to_column.find(input->result_name); it != identifier_to_column.end())
            physical = it->second.name;
        else
            physical = String{stripTableQualifier(input->result_name)};

        if (!storage_snapshot->tryGetColumn(options, physical))
            continue;

        replacements.emplace(input->result_name, ColumnWithTypeAndName(nullptr, input->result_type, physical));
    }

    if (replacements.empty())
        return {};

    return ActionsDAG::buildFilterActionsDAG({filter.getOutputs().at(0)}, replacements);
}

/// Independent filter DAGs (wrap `WHERE`, then a later pushed FilterStep) cannot
/// be `merge`d: that wires the second DAG through the first's boolean output.
/// `mergeNodes` keeps both predicates, then `and` is the listing condition.
ActionsDAG andListingFilterDAGs(ActionsDAG first, ActionsDAG second)
{
    if (first.getOutputs().empty())
        return second;
    if (second.getOutputs().empty())
        return first;

    const auto * first_filter = first.getOutputs().front();
    ActionsDAG::NodeRawConstPtrs second_outputs;
    first.mergeNodes(std::move(second), &second_outputs);
    if (second_outputs.empty())
        return first;

    const auto * second_filter = second_outputs.front();
    if (first_filter == second_filter)
        return first;

    FunctionOverloadResolverPtr func_and
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
    const auto & and_node = first.addFunction(func_and, {first_filter, second_filter}, {});
    first.getOutputs() = {&and_node};
    first.removeUnusedActions();
    return first;
}

}

IStorageCluster::IStorageCluster(
    const String & cluster_name_,
    const StorageID & table_id_,
    LoggerPtr log_)
    : IStorage(table_id_)
    , log(log_)
    , cluster_name(cluster_name_)
{
}

namespace
{

bool isSerializableFilterNode(const ActionsDAG::Node & node, const UnorderedMapWithMemoryTracking<String, ColumnWithTypeAndName> & replica_columns)
{
    /// A lambda's body is built, and JIT-compiled in place, while the initiator plans the query, so a replica cannot always rebuild it.
    if (WhichDataType(node.result_type).isFunction())
        return false;
    if (!node.isDeterministic() || node.is_runtime_filter_id)
        return false;
    if (node.type == ActionsDAG::ActionType::INPUT)
        return replica_columns.contains(node.result_name);
    if (node.type == ActionsDAG::ActionType::COLUMN)
    {
        const auto * column_set = node.column ? checkAndGetColumn<ColumnSet>(&node.column->getDataColumn()) : nullptr;
        if (!column_set)
            return true;
        const auto & future_set = column_set->getData();
        if (typeid_cast<const FutureSetFromTuple *>(future_set.get()))
            return true;
        if (typeid_cast<const FutureSetFromSubquery *>(future_set.get()))
        {
            auto set = future_set->get();
            return set && set->hasExplicitSetElements() && !set->isTruncated();
        }
        return false;
    }
    for (const auto * child : node.children)
        if (!isSerializableFilterNode(*child, replica_columns))
            return false;
    return node.type == ActionsDAG::ActionType::FUNCTION || node.type == ActionsDAG::ActionType::ALIAS;
}

String serializeFilterForReplicas(const ActionsDAG::Node & predicate, const UnorderedMapWithMemoryTracking<String, ColumnWithTypeAndName> & replica_columns)
{
    ActionsDAG::NodeRawConstPtrs serializable;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(&predicate))
        if (isSerializableFilterNode(*atom, replica_columns))
            serializable.push_back(atom);

    auto filter = ActionsDAG::buildFilterActionsDAG(serializable, replica_columns);
    if (!filter)
        return {};

    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    filter->serialize(out, registry);
    QueryPlan::serializeReadySets(registry, out);
    return base64Encode(out.str());
}

}

void ReadFromCluster::applyFilters(ActionDAGNodes added_filter_nodes)
{
    /// See `ignorePushedDownFilters`. `filter_actions_dag` stays empty, so the listing of files
    /// uses only the filter of the query itself (`query_info.filter_actions_dag`).
    if (ignore_pushed_down_filters)
        return;

    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    pushed_down_filter.clear();
    const auto * select = query_to_send->as<ASTSelectQuery>();
    /// Only then is the header the select list: otherwise it holds the aggregation keys and states,
    /// the arguments of the window functions, or the columns read.
    const bool header_is_select_list = processed_stage == QueryProcessingStage::WithMergeableState
        && !query_info.need_aggregate && !query_info.has_window;
    if (storage->isObjectStorage() && header_is_select_list && filter_actions_dag && !filter_actions_dag->getOutputs().empty()
        && select && select->select())
    {
        const auto & header_columns = getOutputHeader()->getColumnsWithTypeAndName();
        const auto & select_expressions = select->select()->children;
        UnorderedMapWithMemoryTracking<String, ColumnWithTypeAndName> replica_columns;
        for (size_t i = 0; i < select_expressions.size() && select_expressions.size() == header_columns.size(); ++i)
        {
            if (const auto * identifier = select_expressions[i]->as<ASTIdentifier>())
            {
                ColumnWithTypeAndName replica_column(nullptr, header_columns[i].type, identifier->shortName());
                replica_columns.emplace(header_columns[i].name, replica_column);
                replica_columns.emplace(identifier->shortName(), replica_column);
            }
        }

        if (!replica_columns.empty())
            pushed_down_filter = serializeFilterForReplicas(*filter_actions_dag->getOutputs().at(0), replica_columns);
    }

    /// The task iterator extension is created once in `initializePipeline`,
    /// after all filters are applied (see `createExtension`).
}

void ReadFromCluster::createExtension(const ActionsDAG::Node * predicate)
{
    if (extension)
        return;

    /// Wrap `WHERE` is in `query_info.filter_actions_dag`. A later optimizer
    /// `applyFilters` replaces `filter_actions_dag` and must not drop the wrap
    /// predicate; AND both when they differ. Empty later `applyFilters` leaves
    /// `filter_actions_dag` null, so wrap `WHERE` is used alone.
    const ActionsDAG * optimizer_filter = filter_actions_dag.get();
    const ActionsDAG * wrap_filter = query_info.filter_actions_dag.get();

    std::optional<ActionsDAG> combined;
    const ActionsDAG * filter = nullptr;
    if (optimizer_filter && wrap_filter && optimizer_filter->getHash() != wrap_filter->getHash())
    {
        combined = andListingFilterDAGs(wrap_filter->clone(), optimizer_filter->clone());
        filter = &*combined;
    }
    else if (optimizer_filter)
        filter = optimizer_filter;
    else
        filter = wrap_filter;

    listing_filter_dag.reset();
    if (filter)
    {
        if (auto remapped = remapListingFilterInputsToStorageColumns(*filter, storage_snapshot, query_info))
        {
            listing_filter_dag = std::move(*remapped);
            filter = &*listing_filter_dag;
        }
        else if (combined)
        {
            listing_filter_dag = std::move(*combined);
            filter = &*listing_filter_dag;
        }
        if (!predicate)
            predicate = filter->getOutputs().at(0);
    }

    extension = storage->getTaskIteratorExtension(
        predicate,
        filter,
        context,
        cluster,
        getStorageSnapshot()->metadata);
}

/// The code executes on initiator
void IStorageCluster::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    updateConfigurationIfNeeded(context);

    storage_snapshot->check(column_names);

    updateBeforeRead(context);
    auto cluster = getCluster(context);

    /// Calculate the header. This is significant, because some columns could be thrown away in some cases like query with count(*)

    SharedHeader sample_block;
    /// The replicas re-analyze this query, so it must not name CTEs or `grouping` specializations of the initiator's query tree.
    auto query_tree_to_send = query_info.query_tree->clone();
    removeGroupingFunctionSpecializations(query_tree_to_send);
    ASTPtr query_to_send = queryNodeToDistributedSelectQuery(query_tree_to_send);

    /// The query is printed from the resolved query tree: read its table names as written.
    sample_block = InterpreterSelectQueryAnalyzer::getSampleBlock(
        query_to_send,
        context,
        SelectQueryOptions(processed_stage).positionalArgumentsAlreadyResolved().allowCompoundTableIdentifierQualification(false));

    /// The nodes that will run the query are the nodes of this storage's own cluster.
    updateQueryToSendIfNeeded(query_to_send, storage_snapshot, context, getClusterName(), /*add_structure_and_format=*/true);

    RestoreQualifiedNamesVisitor::Data data;
    data.distributed_table = DatabaseAndTableWithAlias(*getTableExpression(query_info.query->as<ASTSelectQuery &>(), 0));
    data.remote_table.database = context->getCurrentDatabase();
    data.remote_table.table = getName();
    RestoreQualifiedNamesVisitor(data).visit(query_to_send);
    AddDefaultDatabaseVisitor visitor(context, context->getCurrentDatabase(),
                                      /* only_replace_current_database_function_= */false,
                                      /* only_replace_in_join_= */true);
    visitor.visit(query_to_send);

    /// Strip initiator-only settings from the forwarded query text as well: the inter-server settings
    /// packet is stripped in `ReadFromCluster::updateSettings`, but `query_to_send` is also serialized via
    /// `formatWithSecretsOneLine()` with its `SETTINGS` clause intact, which would otherwise leak those
    /// names to shards (and trip `UNKNOWN_SETTING` on an older shard in a rolling upgrade).
    ClusterProxy::stripInitiatorOnlySettingsFromQuery(query_to_send);

    auto this_ptr = std::static_pointer_cast<IStorageCluster>(shared_from_this());

    auto reading = std::make_unique<ReadFromCluster>(
        column_names,
        query_info,
        storage_snapshot,
        context,
        sample_block,
        std::move(this_ptr),
        std::move(query_to_send),
        processed_stage,
        cluster,
        log);

    query_plan.addStep(std::move(reading));
}

void ReadFromCluster::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const Scalars & scalars = context->hasQueryContext() ? context->getQueryContext()->getScalars() : Scalars{};
    const bool add_agg_info = processed_stage == QueryProcessingStage::WithMergeableState;

    Pipes pipes;
    auto new_context = updateSettings(context->getSettingsRef());
    const auto & current_settings = new_context->getSettingsRef();
    auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(current_settings);

    size_t replica_index = 0;
    auto max_replicas_to_use = static_cast<UInt64>(cluster->getShardsInfo().size());
    if (current_settings[Setting::max_parallel_replicas] > 1)
        max_replicas_to_use = std::min(max_replicas_to_use, current_settings[Setting::max_parallel_replicas].value);

    createExtension(nullptr);

    ProfileEvents::increment(ProfileEvents::Shards, max_replicas_to_use);

    const auto table_read_on_replicas = storage->getTableReadOnReplicas();

    for (const auto & shard_info : cluster->getShardsInfo())
    {
        if (pipes.size() >= max_replicas_to_use)
            break;

        /// We're taking all replicas as shards,
        /// so each shard will have only one address to connect to.
        IConnectionPool::Entry connection;
        if (table_read_on_replicas)
        {
            /// A replica without the table is not used, and neither is an older one, which would read all of its files.
            auto try_results = shard_info.pool->getManyChecked(
                timeouts,
                current_settings,
                PoolMode::GET_ONE,
                *table_read_on_replicas,
                /*async_callback=*/ {},
                /*skip_unavailable_endpoints=*/ true);

            if (try_results.empty()
                || try_results.front().entry->getWorkerClusterFunctionProtocolVersion() < DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_TABLE_READS)
                continue;

            connection = std::move(try_results.front().entry);
        }
        else
        {
            auto try_results = shard_info.pool->getMany(
                timeouts,
                current_settings,
                PoolMode::GET_ONE,
                {},
                /*skip_unavailable_endpoints=*/true);

            if (try_results.empty())
                continue;

            connection = std::move(try_results.front());
        }

        IConnections::ReplicaInfo replica_info{.number_of_current_replica = replica_index++};

        auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
            std::vector<IConnectionPool::Entry>{std::move(connection)},
            query_to_send->formatWithSecretsOneLine(),
            getOutputHeader(),
            new_context,
            /*throttler=*/nullptr,
            scalars,
            Tables(),
            processed_stage,
            nullptr,
            RemoteQueryExecutor::Extension{.task_iterator = extension->task_iterator, .replica_info = std::move(replica_info)},
            shard_info.pool);

        remote_query_executor->setLogger(log);
        /// The cluster of a *Cluster function uses every replica as a shard, so `shard_num`
        /// identifies the fan-out entry rather than a shard of the original cluster definition.
        remote_query_executor->setShardScope({storage->getClusterName(), shard_info.shard_num});
        Pipe pipe{std::make_shared<RemoteSource>(
            remote_query_executor,
            add_agg_info,
            current_settings[Setting::async_socket_for_remote],
            current_settings[Setting::async_query_sending_for_remote])};
        pipe.addSimpleTransform([&](const SharedHeader & header) { return std::make_shared<UnmarshallBlocksTransform>(header); });
        pipes.emplace_back(std::move(pipe));
    }

    if (pipes.empty() && table_read_on_replicas)
        throw Exception(
            ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
            "Cannot read table {} with parallel replicas: no replica of cluster {} is available, has the table and supports reading it",
            table_read_on_replicas->getFullName(),
            storage->getClusterName());

    if (pipes.empty())
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "Cannot connect to any replica for query execution");

    auto pipe = Pipe::unitePipes(std::move(pipes));
    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

QueryProcessingStage::Enum IStorageCluster::getQueryProcessingStage(
    ContextPtr context, QueryProcessingStage::Enum to_stage, const StorageSnapshotPtr &, SelectQueryInfo &) const
{
    /// Only a follower reached by another node's cluster function (SECONDARY_QUERY) just fetches
    /// raw data. Everything else is the initiator of the distributed read, including internal
    /// contexts that never set the kind (NO_QUERY), e.g. a Replicated database DDL worker.
    if (context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY)
        if (to_stage >= QueryProcessingStage::Enum::WithMergeableState)
            return QueryProcessingStage::Enum::WithMergeableState;

    /// Follower just reads the data.
    return QueryProcessingStage::Enum::FetchColumns;
}

ContextPtr ReadFromCluster::updateSettings(const Settings & settings)
{
    Settings new_settings{settings};

    /// Cluster table functions should always skip unavailable shards.
    new_settings[Setting::skip_unavailable_shards] = true;
    new_settings[Setting::cluster_table_function_pushed_down_filter] = pushed_down_filter;

    /// Strip the initiator-only settings (the query-shaping settings, the result-serialisation
    /// settings, and `database`): they are materialized on the initiator and must not be forwarded
    /// to the remote servers, where they would re-shape the per-shard subquery a second time or
    /// break it (e.g. `format = 'Null'`). This mirrors the `Distributed` fan-out.
    ClusterProxy::stripInitiatorOnlySettings(new_settings);

    auto new_context = Context::createCopy(context);
    new_context->setSettings(new_settings);
    /// The workers are leaves of a distributed read, like the shards of the `Distributed` fan-out.
    new_context->increaseDistributedDepth();
    return new_context;
}

ClusterPtr IStorageCluster::getCluster(ContextPtr context) const
{
    return context->getCluster(cluster_name)->getClusterWithReplicasAsShards(context->getSettingsRef());
}

}
