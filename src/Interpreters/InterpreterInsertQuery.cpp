#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/capInsertBlockSizeBytesToMemoryLimit.h>
#include <Core/ProtocolDefines.h>
#include <Interpreters/ClientInfo.h>
#include <Storages/StorageInput.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTrackerUtils.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnNullable.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Core/ServerSettings.h>
#include <Core/DeduplicateInsert.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/ApplyWithAliasVisitor.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MarkTableIdentifiersVisitor.h>
#include <Interpreters/QueryAliasesVisitor.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/QueryNormalizer.h>
#include <Interpreters/TranslateQualifiedNamesVisitor.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/processColumnTransformers.h>
#include <Interpreters/readInOrderForInsertSelect.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/stripQuerySettings.h>
#include <Planner/findQueryForParallelReplicas.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Transforms/CountingTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <Processors/Transforms/PlanSquashingTransform.h>
#include <Processors/Transforms/ApplySquashingTransform.h>
#include <Processors/Transforms/ShrinkColumnsTransform.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Transforms/getSourceFromASTInsertQuery.h>
#include <Processors/Transforms/AsyncInsertQueueTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/StorageValues.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Common/logger_useful.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/saturatedDuration.h>
#include <Core/Field.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Processors/Sources/RemoteSource.h>
#include <Storages/IStorageCluster.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/ColumnsDescription.h>
#include <Interpreters/JoinedTables.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/getEffectiveMaxThreads.h>

#include <memory>
#include <unordered_set>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_archive_path_syntax;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool async_insert;
    extern const SettingsBool async_insert_select_as_async_insert;
    extern const SettingsBool distributed_foreground_insert;
    extern const SettingsBool insert_null_as_default;
    extern const SettingsBool optimize_insert_select_in_order;
    extern const SettingsBool optimize_trivial_insert_select;
    extern const SettingsBool parallel_view_processing;
    extern const SettingsDeduplicateInsertSelectMode deduplicate_insert_select;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsMaxThreads max_insert_threads;
    extern const SettingsUInt64 max_insert_threads_min_free_memory_per_thread;
    extern const SettingsBool use_strict_insert_block_limits;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsBool insert_quorum_parallel;
    extern const SettingsBool deduplicate_blocks_in_dependent_materialized_views;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 preferred_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsFloat shrink_over_allocated_columns_min_waste_ratio;
    extern const SettingsUInt64 shrink_over_allocated_columns_min_waste_bytes;
    extern const SettingsString insert_deduplication_token;
    extern const SettingsString insert_expected_table_engine;
    extern const SettingsMap insert_expected_column_types;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 parallel_distributed_insert_select;
    extern const SettingsBool enable_parsing_to_custom_serialization;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool parallel_replicas_local_plan;
    extern const SettingsBool parallel_replicas_prefer_local_replica;
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsUInt64 max_distributed_depth;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsUInt64 async_insert_max_data_size;
    extern const SettingsBool wait_for_async_insert;
    extern const SettingsSeconds wait_for_async_insert_timeout;
    extern const SettingsUInt64 readonly;
    extern const SettingsUInt64 input_format_max_block_wait_ms;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool add_implicit_sign_column_constraint_for_collapsing_engine;
}

namespace FailPoints
{
    extern const char insert_pause_before_reading_serialization_hints[];
}

namespace ServerSetting
{
    extern const ServerSettingsBool disable_insertion_and_mutation;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int ILLEGAL_COLUMN;
    extern const int DUPLICATE_COLUMN;
    extern const int QUERY_IS_PROHIBITED;
    extern const int TOO_LARGE_DISTRIBUTED_DEPTH;
    extern const int INCOMPATIBLE_SCHEMA;
    extern const int UNEXPECTED_TABLE_ENGINE;
    extern const int EMPTY_LIST_OF_COLUMNS_PASSED;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_USAGE_OF_INPUT;
    extern const int READONLY;
}

InterpreterInsertQuery::InterpreterInsertQuery(
    const ASTPtr & query_ptr_, ContextMutablePtr context_, bool allow_materialized_, bool no_squash_, bool no_destination_, bool async_insert_,
    bool is_initial_insert_, bool positional_arguments_already_resolved_, QuerySnapshotStorePtr query_snapshot_store_, QuerySnapshotParticipantPtr query_snapshot_participant_,
    bool is_secondary_query_root_)
    : WithMutableContext(context_)
    , logger(getLogger("InterpreterInsertQuery"))
    , query_ptr(query_ptr_)
    , allow_materialized(allow_materialized_)
    , no_squash(no_squash_)
    , no_destination(no_destination_)
    , async_insert(async_insert_)
    , is_initial_insert(is_initial_insert_)
    , positional_arguments_already_resolved(positional_arguments_already_resolved_)
    , query_snapshot_store(std::move(query_snapshot_store_))
    , query_snapshot_participant(std::move(query_snapshot_participant_))
    , is_secondary_query_root(is_secondary_query_root_)
{
    checkStackSize();
    if (auto quota = getContext()->getQuota())
    {
        quota->checkExceededForQuery(getContext()->getNormalizedQueryHash(), QuotaType::WRITTEN_ROWS);
        quota->checkExceededForQuery(getContext()->getNormalizedQueryHash(), QuotaType::WRITTEN_BYTES);
    }

    const Settings & settings = getContext()->getSettingsRef();
    max_threads = getEffectiveMaxThreads(*getContext());
    max_insert_threads = limitThreadsByFreeMemory(
        *getContext(),
        std::min(std::max<size_t>(1, settings[Setting::max_insert_threads]), max_threads),
        settings[Setting::max_insert_threads_min_free_memory_per_thread]);
}

StoragePtr InterpreterInsertQuery::getTable(ASTInsertQuery & query)
{
    auto current_context = getContext();

    if (query.table_function)
    {
        /// An insert into a table function writes to its source, not to a temporary table,
        /// so unlike temporary tables it is not allowed at `readonly = 2` either.
        if (current_context->getSettingsRef()[Setting::readonly])
        {
            const auto & client_info = current_context->getClientInfo();
            if (client_info.interface == ClientInfo::Interface::HTTP && client_info.http_method == ClientInfo::HTTPMethod::GET)
                throw Exception(ErrorCodes::READONLY,
                    "{}: Cannot execute query in readonly mode. "
                    "For queries over HTTP, method GET implies readonly. "
                    "You should use method POST for modifying queries", current_context->getUserName());
            throw Exception(ErrorCodes::READONLY, "{}: Cannot execute query in readonly mode", current_context->getUserName());
        }

        const auto & factory = TableFunctionFactory::instance();
        TableFunctionPtr table_function_ptr = factory.get(query.table_function, current_context);

        /// If table function needs structure hint from select query
        /// we can create a temporary pipeline and get the header.
        if (query.select && table_function_ptr->needStructureHint())
        {
            auto select_query_options = SelectQueryOptions(QueryProcessingStage::Complete, 1)
                .positionalArgumentsAlreadyResolved(positional_arguments_already_resolved);
            auto header_block = InterpreterSelectQueryAnalyzer::getSampleBlock(query.select, current_context, select_query_options);

            ColumnsDescription structure_hint{header_block->getNamesAndTypesList()};
            table_function_ptr->setStructureHint(structure_hint);
        }

        table_function_ptr->setPartitionBy(query.partition_by);

        auto storage = table_function_ptr->execute(query.table_function, current_context, table_function_ptr->getName(),
                                           /* cached_columns */ {}, /* use_global_context */ false, /* is_insert_query */true);
        /// The `structure` argument may declare codecs.
        const auto metadata_snapshot = storage->getInMemoryMetadataPtr(current_context, false);
        StorageFactory::instance().checkColumnCodecsAreApplied(
            table_function_ptr->getEngineNameForAccessCheck(), metadata_snapshot->getColumns());
        return storage;
    }

    if (query.table_id)
    {
        query.table_id = current_context->resolveStorageID(query.table_id);
    }
    else
    {
        /// Insert query parser does not fill table_id because table and
        /// database can be parameters and be filled after parsing.
        StorageID local_table_id(query.getDatabase(), query.getTable());
        query.table_id = current_context->resolveStorageID(local_table_id);
    }

    /// The insert path reads engine facts the proxy of an unloaded table cannot answer.
    return resolveStorageProxyLoading(DatabaseCatalog::instance().getTable(query.table_id, current_context));
}

bool InterpreterInsertQuery::checkStorageInsertAccessBeforeColumnExpansion(
    const ASTInsertQuery & query,
    const StoragePtr & table,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context_,
    bool check_insert_grant,
    bool allow_materialized)
{
    /// For table functions the access is checked in `getTable` -> `ITableFunction::execute`.
    if (query.table_function || !query.table_id)
        return false;

    /// The storage check may name what the storage guards (e.g. the target of an `Alias` table), and an error of the
    /// column expansion may name the columns. So a user who cannot insert into any column of the table is denied here,
    /// on the table itself, before either is reached. A grant on an `ALIAS` column, or on a `MATERIALIZED` column without
    /// `insert_allow_materialized_columns`, does not count, because such a column cannot be inserted into.
    /// With a grant on the whole table, the storage check is done here, before the expansion. With a grant only on
    /// some of the columns, it is left to the caller to do after the exact columns of the insert are checked: otherwise
    /// an insert into columns without the grant would be denied by the storage check, naming what the storage guards,
    /// instead of on the table itself.
    if (check_insert_grant)
    {
        const auto access = context_->getAccess();
        const auto & database = query.table_id.getDatabaseName();
        const auto & table_name = query.table_id.getTableName();
        if (!access->isGranted(AccessType::INSERT, database, table_name))
        {
            /// With a grant only on some of the columns, the exact columns of the insert are checked after the expansion.
            /// For an `Alias` table, that is safe only for a plain list of column names: an error of the expansion names only
            /// what the user wrote. A matcher or a transformer (e.g. `COLUMNS('^secret$') APPLY toString`) is expanded over the
            /// columns of the hidden target, and its error would name a column the user has no grant on, so it requires the
            /// grant on the whole table. Other storages do not hide anything behind their columns, so a matcher is allowed there,
            /// as before.
            bool only_column_names = true;
            if (query.columns && table->as<StorageAlias>())
            {
                for (const auto & column_ast : query.columns->children)
                {
                    if (!column_ast->as<ASTIdentifier>())
                    {
                        only_column_names = false;
                        break;
                    }
                }
            }

            if (only_column_names)
            {
                for (const auto & column : metadata_snapshot->getColumns())
                {
                    const auto kind = column.default_desc.kind;
                    if (kind == ColumnDefaultKind::Alias || (kind == ColumnDefaultKind::Materialized && !allow_materialized))
                        continue;
                    if (access->isGranted(AccessType::INSERT, database, table_name, column.name))
                        return false;
                }
            }
            context_->checkAccess(AccessType::INSERT, query.table_id);
        }
    }

    table->checkInsertIsAllowed(context_);
    return true;
}

Block InterpreterInsertQuery::getSampleBlock(
    const ASTInsertQuery & query,
    const StoragePtr & table,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context_,
    bool no_destination,
    bool allow_materialized)
{
    /// If the query does not include information about columns
    if (!query.columns)
    {
        if (no_destination)
        {
            /// A physical column overrides a virtual column with the same name (possibly of another type),
            /// so do not add such a virtual column: it would make the block ambiguous.
            auto res = metadata_snapshot->getSampleBlock();
            for (const auto & column : metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::All))
                res.insertUnique(column);
            return res;
        }
        return metadata_snapshot->getSampleBlockNonMaterialized();
    }

    /// Form the block based on the column names from the query
    const auto columns_ast = processColumnTransformers(context_->getCurrentDatabase(), table, metadata_snapshot, query.columns);
    Names names;
    names.reserve(columns_ast->children.size());
    for (const auto & identifier : columns_ast->children)
    {
        std::string current_name = identifier->getColumnName();
        names.emplace_back(std::move(current_name));
    }

    return getSampleBlock(names, table, metadata_snapshot, no_destination, allow_materialized);
}

Block InterpreterInsertQuery::getSampleBlock(
    const Names & names,
    const StoragePtr & table,
    const StorageMetadataPtr & metadata_snapshot,
    bool allow_virtuals,
    bool allow_materialized)
{
    std::vector<size_t> missing_positions;
    Block table_sample_insertable = metadata_snapshot->getSampleBlockInsertable();

    ColumnsWithTypeAndName res{names.size()};
    std::unordered_set<String> inserted_names;

    for (size_t i = 0; i < names.size(); i++)
    {
        const auto & current_name = names[i];
        if (!inserted_names.insert(current_name).second)
            throw Exception(
                ErrorCodes::DUPLICATE_COLUMN,
                "Column {} in table {} specified more than once",
                current_name,
                table->getStorageID().getNameForLogs());

        const ColumnWithTypeAndName * insertable_col = table_sample_insertable.findByName(current_name);
        if (!insertable_col)
            missing_positions.emplace_back(i);
        else
            res[i] = *insertable_col;
    }

    if (!missing_positions.empty())
    {
        Block table_sample_physical = metadata_snapshot->getSampleBlock();
        Block table_sample_virtuals;
        if (allow_virtuals)
            table_sample_virtuals = metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::All);

        /// Columns are not ordinary or ephemeral
        for (auto pos : missing_positions)
        {
            const auto & current_name = names[pos];

            if (table_sample_physical.has(current_name))
            {
                /// Column is materialized
                if (!allow_materialized)
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert column {}, because it is MATERIALIZED column", current_name);
                res[pos] = table_sample_physical.getByName(current_name);
            }
            else if (table_sample_virtuals.has(current_name))
            {
                res[pos] = table_sample_virtuals.getByName(current_name);
            }
            else
            {
                /// The table does not have a column with that name
                throw Exception(
                    ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                    "No such column {} in table {}",
                    current_name,
                    table->getStorageID().getNameForLogs());
            }
        }
    }

    return res;
}

static bool hasAggregateFunctions(const IAST * ast)
{
    if (const auto * func = typeid_cast<const ASTFunction *>(ast))
        if (AggregateUtils::isAggregateFunction(*func))
            return true;

    for (const auto & child : ast->children)
        if (hasAggregateFunctions(child.get()))
            return true;

    return false;
}
/** A query that just reads all data without any complex computations or filetering.
  * If we just pipe the result to INSERT, we don't have to use too many threads for read.
  */
static bool isTrivialSelect(const ASTPtr & select)
{
    if (auto * select_query = select->as<ASTSelectQuery>())
    {
        const auto & tables = select_query->tables();

        if (!tables)
            return false;

        const auto & tables_in_select_query = tables->as<ASTTablesInSelectQuery &>();

        if (tables_in_select_query.children.size() != 1)
            return false;

        const auto & child = tables_in_select_query.children.front();
        const auto & table_element = child->as<ASTTablesInSelectQueryElement &>();
        const auto & table_expr = table_element.table_expression->as<ASTTableExpression &>();

        if (table_expr.subquery)
            return false;

        /// Note: how to write it in more generic way?
        return (!select_query->distinct
            && !select_query->limit_with_ties
            && !select_query->prewhere()
            && !select_query->where()
            && !select_query->groupBy()
            && !select_query->having()
            && !select_query->orderBy()
            && !select_query->limitBy()
            && !hasAggregateFunctions(select_query));
    }
    /// This query is ASTSelectWithUnionQuery subquery
    return false;
}

bool InterpreterInsertQuery::shouldAddSquashingForStorage(const StoragePtr & table, ContextPtr context_)
{
    const Settings & settings = context_->getSettingsRef();

    /// Do not squash blocks if it is a sync INSERT into Distributed, since it lead to double bufferization on client and server side.
    /// Client-side bufferization might cause excessive timeouts (especially in case of big blocks).
    return !(settings[Setting::distributed_foreground_insert] && table->isRemote());
}

static std::optional<std::pair<QueryPipelineBuilder, ClusterProxy::LocalPlanParallelReplicasInfo>>
getLocalSelectPipelineForInserSelectWithParallelReplicas(const ASTPtr & select, const ContextPtr & context)
{
    auto select_query_options = SelectQueryOptions(QueryProcessingStage::Complete, /*subquery_depth_=*/1);

    InterpreterSelectQueryAnalyzer interpreter(select, context, select_query_options);
    auto & plan = interpreter.getQueryPlan();

    /// Find reading steps for remote replicas and remove them,
    /// When building local pipeline, the local replica will be registered in the returned coordinator,
    /// and announce its snapshot. The snapshot will be used to assign read tasks to involved replicas
    /// So, the remote pipelines, which will be created later, should use the same coordinator.
    /// The connection pools and local replica index decided here are returned too, so the remote pass
    /// reuses the exact same replica set rather than recomputing liveness from a fresh snapshot.
    auto parallel_replicas_info = ClusterProxy::dropReadFromRemoteInPlan(plan);
    if (!parallel_replicas_info)
        return {};

    return std::make_pair(interpreter.buildQueryPipeline(), std::move(*parallel_replicas_info));
}


Block InterpreterInsertQuery::convertSelectToInsertSchema(
    QueryPipelineBuilder & pipeline,
    const ASTInsertQuery & query,
    const StoragePtr & table,
    const ContextPtr & context_,
    bool no_destination,
    bool allow_materialized)
{
    auto metadata_snapshot = table->getInMemoryMetadataPtr(context_, false);
    auto query_sample_block = getSampleBlock(query, table, metadata_snapshot, context_, no_destination, allow_materialized);

    pipeline.dropTotalsAndExtremes();

    std::vector<bool> nulls_from_source_only(query_sample_block.columns(), false);

    /// Allow to insert Nullable into non-Nullable columns, NULL values will be added as defaults values.
    if (context_->getSettingsRef()[Setting::insert_null_as_default])
    {
        const auto & input_columns = pipeline.getHeader().getColumnsWithTypeAndName();
        const auto & query_columns = query_sample_block.getColumnsWithTypeAndName();
        const auto & output_columns = metadata_snapshot->getColumns();

        if (input_columns.size() == query_columns.size())
        {
            for (size_t col_idx = 0; col_idx < query_columns.size(); ++col_idx)
            {
                /// Change query sample block columns to Nullable to allow inserting nullable columns, where NULL values will be substituted with
                /// default column values (in AddingDefaultsTransform), so all values will be cast correctly.
                if (isNullableOrLowCardinalityNullable(input_columns[col_idx].type)
                    && !isNullableOrLowCardinalityNullable(query_columns[col_idx].type)
                    && !isVariant(query_columns[col_idx].type)
                    && !isDynamic(query_columns[col_idx].type)
                    && output_columns.has(query_columns[col_idx].name))
                {
                    query_sample_block.setColumn(
                        col_idx,
                        ColumnWithTypeAndName(
                            makeNullableOrLowCardinalityNullable(query_columns[col_idx].column),
                            makeNullableOrLowCardinalityNullable(
                                removeSimpleAggregateFunction(query_columns[col_idx].type, input_columns[col_idx].type)),
                            query_columns[col_idx].name));
                    nulls_from_source_only[col_idx] = true;
                }
            }
        }
    }

    auto actions_dag = ActionsDAG::makeConvertingActions(
            pipeline.getHeader().getColumnsWithTypeAndName(),
            query_sample_block.getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Position,
            context_,
            /*ignore_constant_values=*/ false,
            /*add_cast_columns=*/ false,
            /*new_names=*/ nullptr,
            /*columns_contain_compiled_function=*/ nullptr,
            /*materialize_constants=*/ true,
            &nulls_from_source_only);
    auto actions = std::make_shared<ExpressionActions>(std::move(actions_dag), ExpressionActionsSettings(context_, CompileExpressions::yes));

    pipeline.addSimpleTransform([&](const SharedHeader & in_header) -> ProcessorPtr
    {
        return std::make_shared<ExpressionTransform>(in_header, actions);
    });

    return query_sample_block;
}

/// Bounds the Alias chase, so a cyclic catalog state still terminates.
constexpr size_t max_alias_chase_depth = 8;

/// A `StorageAlias` chain is one destination; returns false when it is broken or too deep, counted as unresolvable.
static bool collectDestinationIdentities(const StoragePtr & table, std::unordered_set<const IStorage *> & identities)
{
    StoragePtr storage = table;
    for (size_t depth = 0; depth <= max_alias_chase_depth; ++depth)
    {
        if (!storage)
            return false;

        /// A cycle adds nothing new: everything reachable is already collected.
        if (!identities.insert(storage.get()).second)
            return true;

        const auto * alias = storage->as<StorageAlias>();
        if (!alias)
            return true;

        storage = alias->tryGetTargetTable();
    }
    return false;
}

/// True if this SELECT pipeline reads the destination table, or if that cannot be established (needed
/// because the queue route would let the SELECT side's lock outlive the wait for the flush's own lock,
/// stalling a DDL write arriving in between). Reads the pipeline's storage holders rather than
/// re-deriving the table set from the AST.
static bool selectPipelineReadsDestinationTable(const QueryPipelineBuilder & pipeline, const StoragePtr & table)
{
    std::unordered_set<const IStorage *> destination_identities;
    if (!collectDestinationIdentities(table, destination_identities))
        return true;

    for (const auto & storage : pipeline.getResources().storage_holders)
        if (destination_identities.contains(storage.get()))
            return true;

    return false;
}

QueryPipeline InterpreterInsertQuery::addInsertToSelectPipeline(
    ASTInsertQuery & query, StoragePtr table, QueryPipelineBuilder & pipeline, bool add_async_insert_queue_transform,
    TableLockHolder * destination_lock)
{
    auto context = getContext();

    // disable parallel replicas for inserts if enabled
    // the insert can trigger update for dependent materialized views
    // using parallel replicas in this context is unnecessary
    /// Not only on the initiator: a follower or a `*Cluster` worker executing a forwarded INSERT would otherwise
    /// start a coordinated read in a materialized view, and nothing coordinates it.
    /// Inside a transaction parallel replicas are not used either, but forced ones would make the view fail.
    if (context->canUseTaskBasedParallelReplicas() || context->getCurrentTransaction())
    {
        auto mutable_context = Context::createCopy(context);
        mutable_context->setSetting("enable_parallel_replicas", Field{0});
        context = mutable_context;
    }

    auto query_sample_block = convertSelectToInsertSchema(pipeline, query, table, context, no_destination, allow_materialized);
    /// Frozen for a block diverted to the queue: `query_sample_block` is moved into
    /// `insert_dependencies` below.
    Names insert_column_names = query_sample_block.getNames();
    /// The queue flush has no defaults step to undo the `Nullable` widening `insert_null_as_default`
    /// applies, so such a query stays on the sink chain below.
    bool needs_null_default_sync = false;
    bool select_reads_destination = false;
    if (add_async_insert_queue_transform)
    {
        /// Named handle: converting a temporary `StorageMetadataHandle` to `StorageMetadataPtr` is deleted.
        auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
        needs_null_default_sync = !blocksHaveEqualStructure(
            query_sample_block,
            getSampleBlock(query, table, metadata_snapshot, context, no_destination, allow_materialized));
        select_reads_destination = selectPipelineReadsDestinationTable(pipeline, table);
    }

    auto deduplicate_insert_select = isDeduplicationEnabledForInsertSelect(
        select_query_sorted, context->getSettingsRef(),
        context->getSettingsRef()[Setting::insert_deduplication_token].value, logger);

    /// Pin the decision whenever the queue route is possible, so it deduplicates the same as the sync
    /// route: the queue flush otherwise resolves it through `async_insert_deduplicate` instead.
    const bool deduplication_differs_from_sync_default
        = deduplicate_insert_select != isDeduplicationEnabledForInsert(false, context->getSettingsRef());
    const bool deduplication_differs_from_async_default = add_async_insert_queue_transform
        && deduplicate_insert_select != isDeduplicationEnabledForInsert(true, context->getSettingsRef());

    if (deduplication_differs_from_sync_default || deduplication_differs_from_async_default)
    {
        auto tmp_context = Context::createCopy(context);
        overrideDeduplicationSetting(deduplicate_insert_select, tmp_context);
        context = tmp_context;
    }

    /// `input()` reads the data sent by the client, see `flushes_by_time` in `buildInsertPipeline`.
    size_t insert_threads = max_insert_threads;
    if (context->getSettingsRef()[Setting::input_format_max_block_wait_ms] != 0)
    {
        ASTPtr input_function;
        query.tryFindInputFunction(input_function);
        if (input_function)
            insert_threads = 1;
    }

    auto insert_dependencies = InsertDependenciesBuilder::create(
        table, query_ptr, std::make_shared<const Block>(std::move(query_sample_block)),
        async_insert, /*skip_destination_table*/ no_destination, insert_threads,
        context, /*preserve_input_order=*/ pipeline.getNumStreams() == 1, query_snapshot_store);
    returning_insert_views_serial = query.returning && insert_dependencies->getViewProcessingNumThreads() == 1;
    if (query.returning)
        returning_metadata = insert_dependencies->getDestinationMetadata();

    const auto & settings = context->getSettingsRef();

    if (add_async_insert_queue_transform)
    {
        std::string_view reason;
        if (needs_null_default_sync)
            reason = "insert_null_as_default widens the block to Nullable";
        else if (select_reads_destination)
            reason = "SELECT reads the destination table";
        /// Views are excluded wholesale, not per view target: a diverted block leaves their sink chain
        /// built but unfed. `isViewsInvolved` only sees the dependency graph `collectAllDependencies`
        /// walked from `table`; an `Alias` destination hides its target's own dependent views behind
        /// the nested `INSERT` its `AliasSink` runs at execution time, so that hop needs its own probe.
        else if (insert_dependencies->isViewsInvolved() || InsertDependenciesBuilder::forwardedInsertHidesDependentView(table))
            reason = "destination table has dependent views";

        if (reason.empty())
            LOG_DEBUG(logger, "INSERT ... SELECT is eligible for the asynchronous insert queue route");
        else
        {
            LOG_DEBUG(logger, "INSERT ... SELECT will be executed synchronously (reason: {})", reason);
            add_async_insert_queue_transform = false;
        }
    }

    /// Hands the whole destination side over to the queue transform: either divert a single small
    /// block to the async queue, or lazily build the same push pipeline a plain `INSERT` would use,
    /// once ineligibility is actually confirmed. Building the sink chain below unconditionally would
    /// start it (and any start-time side effect it has, e.g. `AliasSink` opening its nested `INSERT`)
    /// before that decision is made; see `AsyncInsertQueueTransform`.
    if (add_async_insert_queue_transform)
    {
        /// Only callers that hand the destination lock over may ask for this route.
        chassert(destination_lock);

        /// The queued settings keep the requirements consumed here, for the flush to check its own table.
        ContextMutablePtr queue_context = context;
        if (!consumed_insert_expectations.empty())
        {
            queue_context = Context::createCopy(context);
            for (const auto & change : consumed_insert_expectations)
                queue_context->setSetting(change.name, change.value);
        }

        /// Only the main stream may divert a block and take the lock over; collapse to it first.
        if (pipeline.getNumStreams() != 1)
            pipeline.resize(1);

        pipeline.addSimpleTransform([&](const SharedHeader & in_header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            /// Only the main stream carries rows to divert, and only it may take the lock over. A
            /// `WITH TOTALS` select also offers totals and extremes streams, whose blocks belong to
            /// no insert at all.
            if (stream_type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;

            return std::make_shared<AsyncInsertQueueTransform>(
                in_header, context->tryGetAsynchronousInsertQueue(), context, queue_context, query_ptr, insert_column_names,
                settings[Setting::async_insert_max_data_size],
                saturatedMilliseconds(settings[Setting::wait_for_async_insert_timeout].totalMilliseconds()).count(),
                settings[Setting::wait_for_async_insert],
                std::move(*destination_lock),
                insert_dependencies, table, max_threads, no_squash, async_insert);
        });

        pipeline.setSinks([&](const SharedHeader & cur_header, QueryPipelineBuilder::StreamType) -> ProcessorPtr
        {
            return std::make_shared<EmptySink>(cur_header);
        });

        return QueryPipelineBuilder::getPipeline(std::move(pipeline));
    }

    /// Reached only when the async route was never eligible: build the ordinary synchronous
    /// `INSERT ... SELECT` tail directly on the `SELECT` pipeline.
    pipeline.addSimpleTransform([&](const SharedHeader & in_header) -> ProcessorPtr
    {
        auto counting = std::make_shared<CountingTransform>(
            in_header,
            context->getInsertSource().value_or(InsertSource::Direct),
            context->getQuota(),
            context->getNormalizedQueryHash());
        counting->setProcessListElement(context->getProcessListElement());
        counting->setProgressCallback(context->getProgressCallback());

        return counting;
    });

    /// Count on the parallel SELECT streams, then collapse: dedup info and squashing need one stream.
    if (pipeline.getNumStreams() != 1)
        pipeline.resize(1);

    bool squash_with_strict_limits = settings[Setting::use_strict_insert_block_limits] && !async_insert;

    if (!squash_with_strict_limits)
    {
        pipeline.addSimpleTransform([&](const SharedHeader & in_header) -> ProcessorPtr
        {
            return std::make_shared<AddDeduplicationInfoTransform>(
                insert_dependencies,
                insert_dependencies->getRootViewID(),
                context->getSettingsRef()[Setting::insert_deduplication_token].value,
                in_header);
        });
    }

    bool should_squash = shouldAddSquashingForStorage(table, getContext()) && !no_squash;
    if (should_squash)
    {
        pipeline.addSimpleTransform(
            [&](const SharedHeader & in_header) -> ProcessorPtr
            {
                size_t min_block_size_bytes = table->prefersLargeBlocks() ? context->getSettingsRef()[Setting::min_insert_block_size_bytes] : 0ULL;
                /// On low-memory systems, cap squashing block size to avoid accumulating too much data.
                min_block_size_bytes = capInsertBlockSizeBytesToMemoryLimit(min_block_size_bytes, settings);
                return std::make_shared<PlanSquashingTransform>(
                    in_header,
                    table->prefersLargeBlocks() ? settings[Setting::min_insert_block_size_rows] : settings[Setting::max_block_size],
                    min_block_size_bytes,
                    settings[Setting::max_insert_block_size],
                    settings[Setting::max_insert_block_size_bytes],
                    squash_with_strict_limits);
            });
    }

    VectorWithMemoryTracking<Chain> sink_chains
        = insert_dependencies->createChainWithDependenciesForAllStreams(query.returning ? &returning_output : nullptr);
    ProcessorPtr commit_sink = insert_dependencies->createCommitSink(sink_chains.front().getOutputSharedHeader());

    pipeline.resize(insert_dependencies->getSinkStreamSize());

    if (should_squash)
    {
        pipeline.addSimpleTransform(
            [&](const SharedHeader & in_header) -> ProcessorPtr
            {
                return std::make_shared<ApplySquashingTransform>(in_header);
            });
    }

    if (squash_with_strict_limits)
    {
        pipeline.addSimpleTransform([&](const SharedHeader & in_header) -> ProcessorPtr
        {
            return std::make_shared<AddDeduplicationInfoTransform>(
                insert_dependencies,
                insert_dependencies->getRootViewID(),
                settings[Setting::insert_deduplication_token].value,
                in_header);
        });
    }

    for (auto & chain : sink_chains)
    {
        pipeline.addResources(chain.detachResources());
    }
    pipeline.addChains(std::move(sink_chains));

    pipeline.setMaxThreads(max_threads);
    // Cap to 1 when parallel_view_processing=0. Pipe::max_parallel_streams is a watermark that
    // resize() does not lower, so limitMaxThreads is needed even after resize(sink_stream_size).
    pipeline.limitMaxThreads(insert_dependencies->getViewProcessingNumThreads());

    /// All the streams go to the commit sink.
    pipeline.resize(1);

    pipeline.setSinks([&](const SharedHeader & cur_header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
    {
        if (stream_type == QueryPipelineBuilder::StreamType::Main)
            return std::exchange(commit_sink, nullptr);
        return std::make_shared<EmptySink>(cur_header);
    });

    return QueryPipelineBuilder::getPipeline(std::move(pipeline));
}

void InterpreterInsertQuery::applyTrivialInsertSelectOptimization(ASTInsertQuery & query, bool prefer_large_blocks, size_t effective_max_insert_threads, ContextPtr & select_context)
{
    const Settings & settings = select_context->getSettingsRef();

    bool is_trivial_insert_select = false;

    if (settings[Setting::optimize_trivial_insert_select])
    {
        const auto & select_query = query.select->as<ASTSelectWithUnionQuery &>();
        const auto & selects = select_query.list_of_selects->children;
        const auto & union_modes = select_query.list_of_modes;

        /// ASTSelectWithUnionQuery is not normalized now, so it may pass some queries which can be Trivial select queries
        const auto mode_is_all = [](const auto & mode) { return mode == SelectUnionMode::UNION_ALL; };

        is_trivial_insert_select =
            std::all_of(union_modes.begin(), union_modes.end(), std::move(mode_is_all))
            && std::all_of(selects.begin(), selects.end(), isTrivialSelect);
    }

    if (is_trivial_insert_select)
    {
        /** When doing trivial INSERT INTO ... SELECT ... FROM table,
            * don't need to process SELECT with more than max_insert_threads
            * and it's reasonable to set block size for SELECT to the desired block size for INSERT
            * to avoid unnecessary squashing.
            */

        Settings new_settings = select_context->getSettingsCopy();

        /// The effective value from the constructor is already capped by `max_threads` and by the
        /// available memory; the raw setting is not.
        new_settings[Setting::max_threads] = effective_max_insert_threads;

        if (prefer_large_blocks)
        {
            if (settings[Setting::min_insert_block_size_rows])
                new_settings[Setting::max_block_size] = settings[Setting::min_insert_block_size_rows];
            if (settings[Setting::min_insert_block_size_bytes])
            {
                /// On low-memory systems, cap the input format block size.
                new_settings[Setting::preferred_block_size_bytes]
                    = capInsertBlockSizeBytesToMemoryLimit(settings[Setting::min_insert_block_size_bytes], settings);
            }
        }

        auto context_for_trivial_select = Context::createCopy(select_context);
        context_for_trivial_select->setSettings(new_settings);

        select_context = context_for_trivial_select;
    }
}

bool InterpreterInsertQuery::queryHasOrderByAll(const ASTPtr & select)
{
    if (auto * select_query = select->as<ASTSelectQuery>())
    {
        return select_query->order_by_all;
    }
    else if (auto * union_query = select->as<ASTSelectWithUnionQuery>())
    {
        if (union_query->list_of_selects->children.size() != 1)
            return false;

        if (auto * first_select_query = union_query->list_of_selects->children.front()->as<ASTSelectQuery>())
            return first_select_query->order_by_all;
    }
    return false;
}

QueryPipeline InterpreterInsertQuery::buildInsertSelectPipeline(
    ASTInsertQuery & query, StoragePtr table, bool add_async_insert_queue_transform, TableLockHolder & destination_lock)
{
    ContextPtr select_context = getContext();
    applyTrivialInsertSelectOptimization(query, table->prefersLargeBlocks(), max_insert_threads, select_context);

    QueryPipelineBuilder pipeline = [&]()
    {
        auto select_query_options = SelectQueryOptions(QueryProcessingStage::Complete, 1)
            .positionalArgumentsAlreadyResolved(positional_arguments_already_resolved)
            .secondaryQueryRoot(is_secondary_query_root);
        InterpreterSelectQueryAnalyzer interpreter_select_analyzer(query.select, select_context, select_query_options);

        /// The rows of a single stream are written by a single thread in their order, so if they can be read in the order
        /// of the table without sorting, its blocks are already sorted and form parts that do not overlap by the sorting key.
        /// With several insert threads the streams are not merged: the merge takes one thread, while the streams are read,
        /// sorted and written in parallel, which is faster even though the parts overlap.
        /// Parallel replicas have to agree on the order of reading, which is decided before this point.
        InterpreterSelectQueryAnalyzer::QueryPlanCallback read_in_order;
        if (select_context->getSettingsRef()[Setting::optimize_insert_select_in_order]
            && max_insert_threads == 1
            && !no_destination
            && !select_context->canUseTaskBasedParallelReplicas())
        {
            read_in_order = [&](QueryPlan & select_plan, const QueryPlanOptimizationSettings & optimization_settings)
            {
                auto metadata_snapshot = table->getInMemoryMetadataPtr(getContext(), false);
                const auto insert_header = getSampleBlock(query, table, metadata_snapshot, getContext(), no_destination, allow_materialized);
                if (tryReadInOrderForInsertSelect(select_plan, optimization_settings, insert_header, table, metadata_snapshot, select_context))
                    LOG_DEBUG(logger, "The rows of INSERT ... SELECT are read in the order of the sorting key of the table");
            };
        }

        auto select_pipeline = interpreter_select_analyzer.buildQueryPipeline(read_in_order, query_snapshot_participant);
        select_ignores_quota = interpreter_select_analyzer.ignoreQuota();
        return select_pipeline;
    }();

    /// ORDER BY ALL should produce a single globally-sorted stream.
    /// However, certain edge cases (e.g., BuzzHouse fuzzer findings on specific
    /// table engines or optimizer paths) can result in multiple streams.
    /// Treat multi-stream output as unsorted — deduplication won't be enabled,
    /// but the query executes correctly since addInsertToSelectPipeline()
    /// resizes to 1 stream regardless.
    select_query_sorted = queryHasOrderByAll(query.select) && pipeline.getNumStreams() <= 1;

    return addInsertToSelectPipeline(query, table, pipeline, add_async_insert_queue_transform, &destination_lock);
}


std::optional<std::pair<QueryPipeline, ClusterProxy::LocalPlanParallelReplicasInfo>>
InterpreterInsertQuery::buildLocalInsertSelectPipelineForParallelReplicas(
    ASTInsertQuery & query, const StoragePtr & table, ContextPtr select_context)
{
    applyTrivialInsertSelectOptimization(query, table->prefersLargeBlocks(), max_insert_threads, select_context);

    auto local_select = getLocalSelectPipelineForInserSelectWithParallelReplicas(query.select, select_context);
    if (!local_select)
        return {};

    auto & [pipeline_builder, parallel_replicas_info] = *local_select;
    /// Parallel replicas builds its own local pipeline and never routes through the async insert queue,
    /// so it hands over no lock and the caller keeps it for the whole pipeline.
    auto local_pipeline = addInsertToSelectPipeline(
        query, table, pipeline_builder, /* add_async_insert_queue_transform */ false, /* destination_lock */ nullptr);
    return std::make_pair(std::move(local_pipeline), std::move(parallel_replicas_info));
}


static bool isInsertSelectTrivialEnoughForDistributedExecution(const ASTInsertQuery & query)
{
    const auto & select = query.select->as<ASTSelectWithUnionQuery &>();
    const auto & selects = select.list_of_selects->children;
    if (selects.size() != 1)
        return {};

    if (auto * select_query = selects.front()->as<ASTSelectQuery>())
    {
        const auto & tables = select_query->tables();

        if (!tables)
            return false;

        const auto & tables_in_select_query = tables->as<ASTTablesInSelectQuery &>();

        if (tables_in_select_query.children.size() != 1)
            return false;

        const auto & child = tables_in_select_query.children.front();
        const auto & table_element = child->as<ASTTablesInSelectQueryElement &>();
        const auto & table_expr = table_element.table_expression->as<ASTTableExpression &>();

        if (table_expr.subquery)
            return false;

        /// TODO: replace with QueryTree analysis after switching to analyzer completely
        return (!select_query->distinct
            && !select_query->limit_with_ties
            && !select_query->groupBy()
            && !select_query->having()
            && !select_query->orderBy()
            && !select_query->limitBy()
            && !select_query->limitLength()
            && !select_query->limitAfter()
            && !select_query->limitUntil()
            && !hasAggregateFunctions(select_query));
    }
    return false;
}

/// Whether the analyzed query reads a subquery, including one the analysis folded into a constant or `__getScalar`.
static bool hasSubqueryAfterAnalysis(const QueryTreeNodePtr & node)
{
    checkStackSize();

    if (isQueryOrUnionNode(node))
        return true;
    if (const auto * function = node->as<FunctionNode>())
    {
        if (function->getFunctionName() == "__getScalar")
            return true;
        const auto & arguments = function->getArguments().getNodes();
        if (isNameOfInFunction(function->getFunctionName()) && arguments.size() >= 2
            && (arguments[1]->getNodeType() == QueryTreeNodeType::TABLE || arguments[1]->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION))
            return true;
    }
    if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression()
        && hasSubqueryAfterAnalysis(constant->getSourceExpression()))
        return true;
    for (const auto & child : node->getChildren())
        if (child && hasSubqueryAfterAnalysis(child))
            return true;
    return false;
}


std::optional<QueryPipeline> InterpreterInsertQuery::buildInsertSelectPipelineParallelReplicas(ASTInsertQuery & query, StoragePtr table)
{
    const Settings & settings = getContext()->getSettingsRef();
    if (settings[Setting::parallel_distributed_insert_select] != 2)
        return {};

    /// Create a context with automatic_parallel_replicas_mode disabled upfront.
    /// INSERT SELECT should use parallel replicas regardless of automatic mode.
    auto context = Context::createCopy(getContext());
    context->setSetting("automatic_parallel_replicas_mode", Field{0});

    /// A follower executing the shipped INSERT never uses the plan-based implementation of parallel
    /// replicas: `collaborate_with_initiator` makes `canUseParallelReplicasOnInitiator` false, which is what
    /// gates `QueryPlanOptimizationSettings::enable_parallel_replicas`. The initiator takes part as one more
    /// replica, so it has to read the way the followers read. This is not a fallback for a declined
    /// plan-based query: the feature is defined on top of the query-shipping transport.
    context->setSetting("parallel_replicas_plan_based", false);

    if (!context->canUseParallelReplicasOnInitiator())
        return {};

    // NOTE: should we limit it more here?
    if (auto storage = getTable(query); storage->isMergeTree() && !storage->supportsReplication())
        return {};

    if (!isInsertSelectTrivialEnoughForDistributedExecution(query))
        return {};

    /// Pinning them on the context above is not enough: the nested interpreter re-applies the SELECT's own
    /// `SETTINGS` clause on top of the context it is handed (`QueryTreeBuilder::buildSelectExpression`),
    /// bringing the plan-based implementation or the automatic mode back for the plans built below, and
    /// the automatic mode would make the probe below decline to distribute the insert. `execute` restores
    /// `query.select` from its backup once this returns, so the user's query text is not affected.
    /// `parallel_replicas_plan_based` is removed from subqueries too: this path is query-based, so the
    /// setting has no effect anywhere in it, and a subquery keeping it would be rejected as plan-based.
    static constexpr std::array settings_overridden_for_this_path{std::string_view{"automatic_parallel_replicas_mode"}};
    removeSettingsFromQueryTopLevel(query.select, settings_overridden_for_this_path);
    static constexpr std::array settings_without_effect_on_this_path{std::string_view{"parallel_replicas_plan_based"}};
    removeSettingsFromQuery(query.select, settings_without_effect_on_this_path);

    auto select = query.select->as<ASTSelectWithUnionQuery &>().list_of_selects->children.front();
    if (!ClusterProxy::isSuitableForInsertSelectWithParallelReplicas(select, context))
        return {};

    LOG_TRACE(logger, "Building distributed insert select pipeline with parallel replicas: table={}", query.getTable());

    if (settings[Setting::parallel_replicas_local_plan] && settings[Setting::parallel_replicas_prefer_local_replica])
    {
        /// The local pipeline executes inside the initiator's pipeline and shares the initiator's 'QueryStatus',
        /// so it cannot be bounded by 'max_execution_time_leaf' (the leaf timeout is substituted into
        /// 'max_execution_time' only for remote replicas, which build their own 'QueryStatus' from the shipped
        /// settings). Skip the local pipeline when the leaf timeout contract differs from the initiator's timeout
        /// contract so that all leaf reading happens on remote replicas — the same approach as for SELECT in
        /// 'updateContextForParallelReplicas'.
        if (ClusterProxy::leafTimeoutRequiresRemoteOnlyLeafReading(settings))
        {
            LOG_TRACE(
                logger,
                "Not using the local insert select pipeline because the leaf timeout contract differs from the "
                "initiator's: the local pipeline shares the initiator's query status and cannot use the leaf "
                "timeout separately");
        }
        else if (auto local = buildLocalInsertSelectPipelineForParallelReplicas(query, table, context))
        {
            auto & [local_pipeline, parallel_replicas_info] = *local;
            auto coordinator = parallel_replicas_info.coordinator;
            auto local_replica_index = parallel_replicas_info.local_replica_index;
            return ClusterProxy::executeInsertSelectWithParallelReplicas(
                query,
                context,
                std::move(local_pipeline),
                std::move(coordinator),
                std::move(parallel_replicas_info.connection_pools),
                local_replica_index);
        }
        else
        {
            LOG_TRACE(logger, "Not using the local insert select pipeline because the SELECT plan has no local part");
        }
    }

    return ClusterProxy::executeInsertSelectWithParallelReplicas(query, context);
}


/// For INSERT ... RETURNING with the data sent by the client separately, the client receives the result while sending the data.
static void checkClientSupportsReturningWithDataSentSeparately(const ContextPtr & context)
{
    auto query_context = context->getQueryContext();
    const auto & client_info = query_context->getClientInfo();

    bool supported = query_context->getInputBlocksReaderCallback()
        && (client_info.interface == ClientInfo::Interface::LOCAL
            || (client_info.interface == ClientInfo::Interface::TCP
                && client_info.client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_INSERT_RETURNING));

    if (!supported)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "RETURNING is not supported for INSERT with the data sent separately by this client or interface. "
            "Put the data into the query, or use INSERT SELECT");
}

QueryPipeline InterpreterInsertQuery::buildInsertPipeline(ASTInsertQuery & query, StoragePtr table)
{
    auto context = getContext();

    // disable parallel replicas for inserts if enabled
    // the insert can trigger update for dependent materialized views
    // using parallel replicas in this context is unnecessary
    /// Not only on the initiator: a follower or a `*Cluster` worker executing a forwarded INSERT would otherwise
    /// start a coordinated read in a materialized view, and nothing coordinates it.
    /// Inside a transaction parallel replicas are not used either, but forced ones would make the view fail.
    if (context->canUseTaskBasedParallelReplicas() || context->getCurrentTransaction())
    {
        auto mutable_context = Context::createCopy(context);
        mutable_context->setSetting("enable_parallel_replicas", Field{0});
        context = mutable_context;
    }

    const Settings & settings = context->getSettingsRef();
    auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
    auto query_sample_block
        = std::make_shared<const Block>(getSampleBlock(query, table, metadata_snapshot, context, no_destination, allow_materialized));
    if (query_sample_block->empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Empty list of columns to insert");

    // when insert is initiated from FileLog or similar storages
    // they are allowed to expose its virtuals columns to the dependent views
    //
    // Pass `max_insert_threads` so that the writing side of a plain INSERT (data coming from
    // clickhouse-client or over the HTTP interface, not from a SELECT) can be parallelized too.
    // The input is always a single stream; we resize the pipeline to `sink_stream_size` parallel
    // streams after the data is read and the squashing is planned. `InsertDependenciesBuilder`
    // keeps `sink_stream_size` at 1 (preserving the previous behavior) unless all destinations
    // support parallel inserts, so this stays a no-op for the default `max_insert_threads = 0`.
    // Asynchronous inserts have their own batching/flush mechanism, so they keep a single stream.
    //
    // With `use_strict_insert_block_limits`, the deduplication info (source block number) is stamped
    // by a per-stream `AddDeduplicationInfoTransform` *after* the fan-out (see below), so each parallel
    // branch restarts its block numbering from zero. The unified deduplication id folds in that source
    // block number for any synchronous insert - both for a non-empty `insert_deduplication_token` (the
    // id is `token` + source block number, independent of the block contents) and for a token-less
    // insert (the id is the data hash + source block number). Two identical squashed blocks that land
    // on different branches therefore get identical ids, which `MergeTreeSink` /
    // `ReplicatedMergeTreeSink` treat as duplicates and skip - silently dropping rows of a single
    // parallel `INSERT`. Keep such strict inserts single-stream (as before), so the numbering stays
    // global.
    //
    // The same collision arises without strict limits when the destination storage forwards the data
    // through a nested `INSERT` that stamps the deduplication info from scratch (`Distributed`,
    // `Buffer`): each parallel branch gets its own sink, whose nested `INSERT` restarts the source
    // block numbering per branch even though this query stamped it globally in the single-stream head
    // of the pipeline. An `Alias` is different: its `AliasSink` runs the nested `INSERT` in this
    // query's context with the chunk's deduplication info intact, and an already-stamped chunk is not
    // restamped, so the globally stamped numbering survives the hop and the fan-out stays safe
    // without strict limits - an `Alias` behaves like the table it forwards to.
    //
    // This only matters when the destination sink actually deduplicates: the colliding id is consulted
    // only by a MergeTree-family table with its deduplication window enabled, and only when deduplication
    // is not disabled by `deduplicate_insert` / `insert_deduplicate`. For a table that never deduplicates
    // (e.g. a `MergeTree` with `non_replicated_deduplication_window = 0`, a `Memory`/`Null` table, or a
    // session with deduplication disabled) the collision is harmless, so the fan-out stays safe and
    // `max_insert_threads` keeps applying.
    //
    // The analogous VIEW-level collision for dependent materialized views (a per-branch source block
    // number folded into the view-level ids under strict limits, or a dependent target that forwards
    // the write through a nested `INSERT`) is handled inside `InsertDependenciesBuilder`, which keeps
    // its sink stream size at 1 in that case regardless of the value passed here.
    const bool dedup_enabled_for_insert = isDeduplicationEnabledForInsert(async_insert, settings);
    const bool source_deduplicates = InsertDependenciesBuilder::storageDeduplicatesBlocksOnInsert(table)
        && dedup_enabled_for_insert;
    const bool rebuilds_dedup_ids = InsertDependenciesBuilder::storageRebuildsDeduplicationIdsOnInsert(table);
    const bool per_branch_dedup_ids = settings[Setting::use_strict_insert_block_limits]
        || rebuilds_dedup_ids;

    // A forwarding storage (`Alias`, `Distributed`, `Buffer`) runs a nested `INSERT` per sink branch.
    // That nested `INSERT` can reach a deduplicating dependent materialized view even when the
    // forwarded-to table itself never deduplicates (e.g. an `Alias` over a `MergeTree` with
    // `non_replicated_deduplication_window = 0` whose materialized view targets a deduplicating table).
    // The dependent-MV chain of the forwarded-to table lives behind the nested `INSERT` and is not
    // visible to this pipeline (`InsertDependenciesBuilder` only expands the dependencies of the
    // immediate target), so it must be guarded here. The view-level deduplication ids fold in the
    // source block number, so they stay distinct across branches as long as the source numbering is
    // global. Fail closed when the numbering is per-branch and the nested `INSERT` can reach a
    // dependent view: either the forwarding chain restarts the numbering on its own (`Distributed` /
    // `Buffer` - also kept single-stream by `forwards_to_separate_context` below), or
    // `use_strict_insert_block_limits` stamps it per branch after the fan-out and the per-branch
    // numbers survive the hop into the dependent-view graph hidden behind an `Alias`.
    const bool forwarded_dependent_mv_dedup_hazard = dedup_enabled_for_insert
        && settings[Setting::deduplicate_blocks_in_dependent_materialized_views]
        && ((rebuilds_dedup_ids && InsertDependenciesBuilder::forwardedInsertReachesDependentView(table))
            || (settings[Setting::use_strict_insert_block_limits]
                && InsertDependenciesBuilder::forwardedInsertHidesDependentView(table)));

    // A `Buffer` flushes its accumulated data to the destination through a nested `INSERT` built from the
    // buffer's *own* context (`StorageBuffer::writeBlockToDestination` copies `getContext()`, not this
    // query's context), and a `Distributed` forwards the write to a remote shard whose table is not cheaply
    // known here and may itself be (or forward to) such a `Buffer`. In both cases this query's
    // `deduplicate_insert` / `insert_deduplicate` / `deduplicate_blocks_in_dependent_materialized_views`
    // settings do not govern the final write. Disabling deduplication for this `INSERT` therefore does not
    // make the write fan-out safe: the downstream flush can still deduplicate on its destination while each
    // parallel branch restarts the source block numbering from zero, so identical blocks on different
    // branches collide and rows are silently dropped. Fail closed and keep such inserts single-stream
    // regardless of the deduplication settings on this query. (Unlike an `Alias`, whose `AliasSink` runs its
    // nested `INSERT` in this query's context and so does observe a `deduplicate_insert = disable` here.)
    const bool forwards_to_separate_context =
        InsertDependenciesBuilder::storageForwardsInsertToSeparateContext(table);

    /// An `Alias` itself keeps the nested `INSERT` in this query's context, but the dependent-view
    /// graph of its target - hidden behind the nested `INSERT` each `AliasSink` runs - can contain a
    /// materialized view whose target is a `Buffer` or a `Distributed`. That hidden separate-context
    /// sink drops the carried deduplication info (`BufferSink` / `DistributedSink` restamp the source
    /// block numbering from scratch in another context), so with a fan-out to several `AliasSink`s
    /// identical blocks from different branches can still collide on the final deduplicating
    /// destination - even when this query disabled deduplication, because those settings never reach
    /// the separate-context write. The visible variant of this topology is failed closed inside
    /// `InsertDependenciesBuilder`; the hidden-behind-an-`Alias` variant must be failed closed here,
    /// independent of the deduplication settings on this query.
    const bool hidden_views_forward_to_separate_context =
        InsertDependenciesBuilder::forwardedInsertHidesDependentViewForwardingToSeparateContext(table, context);

    // `parallel_view_processing = 0` keeps the pushing to dependent materialized views sequential.
    // For a dependent-view graph visible to `InsertDependenciesBuilder` this is enforced there (the
    // sink stream size stays 1 when views are involved and the setting is disabled) and by the
    // single-thread pipeline cap below. A forwarding storage hides its target's dependent-view
    // graph behind the nested `INSERT` its sink runs per branch (`AliasSink`), so a fan-out to
    // several sinks would push those hidden views concurrently even though
    // `parallel_view_processing` is disabled. Keep such inserts single-stream, independently of any
    // deduplication hazard. (`Distributed` and `Buffer` also hide their dependent views, but they
    // are already kept single-stream by `forwards_to_separate_context`.)
    const bool serial_hidden_views = !settings[Setting::parallel_view_processing]
        && InsertDependenciesBuilder::forwardedInsertHidesDependentView(table);

    const bool dedup_single_stream = !async_insert
        && ((per_branch_dedup_ids && source_deduplicates)
            || forwarded_dependent_mv_dedup_hazard
            || forwards_to_separate_context
            || hidden_views_forward_to_separate_context);

    /// A non-parallel quorum insert (`insert_quorum >= 2` or `'auto'`, with `insert_quorum_parallel = 0`)
    /// permits a single in-flight quorum part per table: every `ReplicatedMergeTreeSink` checks before
    /// it writes its first rows that the quorum of all previous writes is already satisfied
    /// (`checkQuorumPrecondition`) and throws `UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE` otherwise. With a
    /// write fan-out the blocks of one `INSERT` go to several sinks, so a sink races against the
    /// not-yet-satisfied quorum node of the part committed by a sibling sink. Keep such inserts single-stream.
    const bool sequential_quorum_insert = !settings[Setting::insert_quorum_parallel]
        && (settings[Setting::insert_quorum].is_auto || settings[Setting::insert_quorum].valueOr(0) >= 2);

    /// With several write streams the source is asked for more data before the received block is written.
    /// Waiting for that data can occupy the only thread of the query, so a timed flush needs a single stream.
    const bool flushes_by_time = settings[Setting::input_format_max_block_wait_ms] != 0;

    const size_t insert_threads
        = (async_insert || dedup_single_stream || serial_hidden_views || sequential_quorum_insert || flushes_by_time)
        ? 1
        : max_insert_threads;
    auto insert_dependencies = InsertDependenciesBuilder::create(
        table,
        query_ptr,
        query_sample_block,
        async_insert,
        /*skip_destination_table*/ no_destination,
        insert_threads,
        context);
    returning_insert_views_serial = query.returning && insert_dependencies->getViewProcessingNumThreads() == 1;
    if (query.returning)
        returning_metadata = insert_dependencies->getDestinationMetadata();

    if (!no_destination)
    {
        /// The omitted fields are filled where the data is parsed, also in the client, which does not know `share_nested_offsets`.
        auto insertion_columns = std::make_shared<ColumnsDescription>(metadata_snapshot->getColumns());
        if (insert_dependencies->destinationSharesNestedOffsets())
            addNestedSizesDefaults(*insertion_columns, *query_sample_block);

        auto insertion_context = getContext();
        insertion_context->setInsertionTable(
            insertion_context->getInsertionTable(), insertion_context->getInsertionTableColumnNames(), std::move(insertion_columns));
    }

    QueryPipeline pipeline
        = buildPushPipelineFromDependencies(
            insert_dependencies, context, table, max_threads, no_squash, async_insert, query.returning ? &returning_output : nullptr);

    if (query.hasInlinedData() && !async_insert)
    {
        auto format = getInputFormatFromASTInsertQuery(query_ptr, true, *query_sample_block, context, nullptr);

        if (settings[Setting::enable_parsing_to_custom_serialization])
        {
            /// The format parses the columns with the types from `metadata_snapshot`; a concurrent `ALTER` may have changed them since.
            FailPointInjection::pauseFailPoint(FailPoints::insert_pause_before_reading_serialization_hints);
            format->setSerializationHints(table->getSerializationHints(*metadata_snapshot));
        }

        auto pipe = getSourceFromInputFormat(std::move(format), getContext()->getInsertionTableColumnsDescription(), context, nullptr);
        pipeline.complete(std::move(pipe));
    }
    else if (query.returning)
    {
        /// The data is sent by the client separately. Read it inside the pipeline, the same way as for the `input` table function,
        /// so the result of RETURNING is sent to the client while it is sending the data.
        auto query_context = context->getQueryContext();
        checkClientSupportsReturningWithDataSentSeparately(query_context);

        query_context->initializeInput(*getContext()->getInsertionTableColumnsDescription(), *query_sample_block);
        pipeline.complete(StorageInput::createInputFromClient(query_context, query_sample_block));
    }

    return pipeline;
}

QueryPipeline InterpreterInsertQuery::buildPushPipelineFromDependencies(
    std::shared_ptr<const InsertDependenciesBuilder> insert_dependencies,
    ContextPtr context_,
    const StoragePtr & table,
    size_t max_threads_,
    bool no_squash_,
    bool async_insert_,
    ProcessorPtr * returning_output)
{
    const Settings & settings = context_->getSettingsRef();

    auto sink_chains = insert_dependencies->createChainWithDependenciesForAllStreams(returning_output);
    auto commit_sink = insert_dependencies->createCommitSink(sink_chains.front().getOutputSharedHeader());
    const size_t sink_stream_size = insert_dependencies->getSinkStreamSize();
    chassert(sink_chains.size() == sink_stream_size);
    chassert(sink_stream_size >= 1);

    bool squash_with_strict_limits = settings[Setting::use_strict_insert_block_limits] && !async_insert_;
    bool should_squash = shouldAddSquashingForStorage(table, context_) && !no_squash_;

    /// The header that flows through the whole insert pipeline.
    SharedHeader insert_header = sink_chains.front().getInputSharedHeader();

    auto processors = std::make_shared<Processors>();

    /// Build the single-stream head of the pipeline. It processes the input data
    /// (counting, deduplication info, planning of squashing) before the data is
    /// distributed across the parallel insert streams.
    InputPort * pipeline_input = nullptr;
    OutputPort * head_output = nullptr;

    auto add_head_transform = [&](ProcessorPtr processor)
    {
        chassert(processor->getInputs().size() == 1);
        chassert(processor->getOutputs().size() == 1);
        if (head_output)
            connect(*head_output, processor->getInputs().front());
        else
            pipeline_input = &processor->getInputs().front();
        head_output = &processor->getOutputs().front();
        processors->emplace_back(std::move(processor));
    };

    /// Shrink over-allocated columns produced by parsing (e.g. String columns grown power-of-two) to
    /// fit, right after the source where the chunk is uniquely owned, to reduce peak memory usage.
    if (static_cast<double>(settings[Setting::shrink_over_allocated_columns_min_waste_ratio]) > 1.0)
        add_head_transform(std::make_shared<ShrinkColumnsTransform>(
            insert_header,
            static_cast<double>(settings[Setting::shrink_over_allocated_columns_min_waste_ratio]),
            settings[Setting::shrink_over_allocated_columns_min_waste_bytes]));

    {
        auto counting = std::make_shared<CountingTransform>(
            insert_header,
            context_->getInsertSource().value_or(InsertSource::Direct),
            context_->getQuota(),
            context_->getNormalizedQueryHash());
        counting->setProcessListElement(context_->getProcessListElement());
        counting->setProgressCallback(context_->getProgressCallback());
        add_head_transform(std::move(counting));
    }

    if (!squash_with_strict_limits)
        add_head_transform(std::make_shared<AddDeduplicationInfoTransform>(
            insert_dependencies,
            insert_dependencies->getRootViewID(),
            settings[Setting::insert_deduplication_token].value,
            insert_header));

    if (should_squash)
    {
        bool table_prefers_large_blocks = table->prefersLargeBlocks();
        size_t min_block_size_bytes = table_prefers_large_blocks ? settings[Setting::min_insert_block_size_bytes] : 0ULL;
        /// On low-memory systems, cap squashing block size to avoid accumulating too much data.
        min_block_size_bytes = capInsertBlockSizeBytesToMemoryLimit(min_block_size_bytes, settings);
        add_head_transform(std::make_shared<PlanSquashingTransform>(
            insert_header,
            table_prefers_large_blocks ? settings[Setting::min_insert_block_size_rows] : settings[Setting::max_block_size],
            min_block_size_bytes,
            settings[Setting::max_insert_block_size],
            settings[Setting::max_insert_block_size_bytes],
            squash_with_strict_limits));
    }

    /// Prepend the per-stream transforms to each sink chain. `addSource` prepends, so the
    /// resulting top-to-bottom order matches the previous single-stream pipeline:
    /// ApplySquashing -> AddDeduplicationInfo (strict) -> sink.
    for (auto & sink_chain : sink_chains)
    {
        if (squash_with_strict_limits)
            sink_chain.addSource(std::make_shared<AddDeduplicationInfoTransform>(
                insert_dependencies,
                insert_dependencies->getRootViewID(),
                settings[Setting::insert_deduplication_token].value,
                sink_chain.getInputSharedHeader()));

        if (should_squash)
            sink_chain.addSource(std::make_shared<ApplySquashingTransform>(sink_chain.getInputSharedHeader()));
    }

    /// Distribute the single input stream across the parallel insert streams.
    std::vector<OutputPort *> stream_outputs;
    if (sink_stream_size > 1)
    {
        auto resize = std::make_shared<ResizeProcessor>(head_output->getSharedHeader(), 1, sink_stream_size);
        connect(*head_output, resize->getInputs().front());
        for (auto & output : resize->getOutputs())
            stream_outputs.push_back(&output);
        processors->emplace_back(std::move(resize));
    }
    else
    {
        stream_outputs.push_back(head_output);
    }

    chassert(stream_outputs.size() == sink_chains.size());

    /// Connect each parallel stream to its sink chain and terminate all of them with the commit sink.
    auto commit_resize = std::make_shared<ResizeProcessor>(sink_chains.front().getOutputSharedHeader(), sink_chains.size(), 1);
    connect(commit_resize->getOutputs().front(), commit_sink->getInputs().front());

    QueryPlanResourceHolder resources;
    size_t stream_index = 0;
    auto commit_resize_input = commit_resize->getInputs().begin();
    for (auto & sink_chain : sink_chains)
    {
        connect(*stream_outputs[stream_index], sink_chain.getInputPort());
        ++stream_index;

        connect(sink_chain.getOutputPort(), *commit_resize_input);
        ++commit_resize_input;

        for (auto processor : sink_chain.getProcessors())
            processors->emplace_back(std::move(processor));

        resources = sink_chain.detachResources();
    }

    processors->emplace_back(std::move(commit_resize));
    processors->emplace_back(std::move(commit_sink));

    QueryPipeline pipeline(std::move(resources), std::move(processors), pipeline_input);

    // Pipeline ceiling: simple upper bound on parallelism. Actual slot grants are
    // demand-driven by lazy ConcurrencyControl / CPULeaseAllocation, so a wide ceiling
    // does not translate into reserved-but-unused slots.
    // max_threads is already memory-adjusted; use it for the parallel case to preserve that adjustment.
    const bool serial_views = !settings[Setting::parallel_view_processing] && insert_dependencies->isViewsInvolved();
    pipeline.setNumThreads(serial_views ? 1 : max_threads_);
    pipeline.setConcurrencyControl(settings[Setting::use_concurrency_control]);

    return pipeline;
}

std::optional<QueryPipeline> InterpreterInsertQuery::distributedWriteIntoReplicatedMergeTreeOrDataLakeFromClusterStorage(
    const ASTInsertQuery & query, const ASTPtr & original_select, ContextPtr local_context)
{
    if (query.table_id.empty())
        return {};

    StoragePtr dst_storage = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable(query.table_id, local_context));
    if (!(dst_storage->isMergeTree() || dst_storage->isDataLake()) || !dst_storage->supportsReplication())
        return {};

    if (!isInsertSelectTrivialEnoughForDistributedExecution(query))
        return {};

    auto & select = query.select->as<ASTSelectWithUnionQuery &>();
    StoragePtr src_storage;
    const ASTSelectQuery * select_query = nullptr;
    if (select.list_of_selects->children.size() == 1)
    {
        if (auto * sq = select.list_of_selects->children.at(0)->as<ASTSelectQuery>())
        {
            select_query = sq;
            const size_t max_expanded_ast_elements = local_context->getSettingsRef()[Setting::max_expanded_ast_elements];
            if (local_context->getSettingsRef()[Setting::enable_global_with_statement])
                ApplyWithAliasVisitor::visit(select.list_of_selects->children.at(0), max_expanded_ast_elements);
            ApplyWithSubqueryVisitor::visit(select.list_of_selects->children.at(0), max_expanded_ast_elements);

            JoinedTables joined_tables(Context::createCopy(local_context), *sq);
            if (joined_tables.tablesCount() == 1)
                src_storage = joined_tables.getLeftTableStorage();
        }
    }
    if (!src_storage)
        return {};

    auto src_storage_cluster = std::dynamic_pointer_cast<IStorageCluster>(src_storage);
    if (!src_storage_cluster)
        return {};

    /// Do not enable parallel distributed INSERT SELECT in case when query probably comes from another server
    if (local_context->getClientInfo().query_kind != ClientInfo::QueryKind::INITIAL_QUERY)
        return {};

    const Settings & settings = local_context->getSettingsRef();
    if (settings[Setting::max_distributed_depth]
        && local_context->getClientInfo().distributed_depth >= settings[Setting::max_distributed_depth])
        throw Exception(ErrorCodes::TOO_LARGE_DISTRIBUTED_DEPTH, "Maximum distributed depth exceeded");

    /// Each node runs the forwarded SELECT on its share of the files: it must neither read anything else nor need the other shares.
    /// Analyzed as the ordinary path analyzes it: the rewrite above loses CTE column aliases.
    InterpreterSelectQueryAnalyzer interpreter(
        original_select->clone(), local_context, SelectQueryOptions(QueryProcessingStage::Complete).ignoreASTOptimizations());
    const auto * analyzed_select = interpreter.getQueryTree()->as<QueryNode>();
    if (!analyzed_select || !canRunQueryOnEachReplicaShare(*analyzed_select))
        return {};
    for (const auto & child : analyzed_select->getChildren())
        if (child && hasSubqueryAfterAnalysis(child))
            return {};

    /// query will be executed on all nodes of the cluster
    auto src_cluster = src_storage_cluster->getCluster(local_context);

    src_storage_cluster->updateExternalDynamicMetadataIfExists(local_context);

    const auto src_metadata_snapshot = src_storage_cluster->getInMemoryMetadataPtr(local_context, false);
    const auto src_snapshot = src_storage_cluster->getStorageSnapshot(src_metadata_snapshot, local_context);

    /// Strip the initiator-only settings from the forwarded query text (both `changes` and `default_settings`,
    /// across the INSERT and its source SELECT) so those names — including the new HTTP table-as-file settings —
    /// do not reach the shards and trip `UNKNOWN_SETTING` on a rolling upgrade; the per-shard context is
    /// stripped below.
    auto query_to_send = query.clone();
    ClusterProxy::stripInitiatorOnlySettingsFromQuery(query_to_send);

    /// The source storage may have been created by `parallel_replicas_for_cluster_engines` from a plain table
    /// function (`url`, `s3`, ...), while the query text still names that plain function. A node that runs
    /// the forwarded query as a secondary query does not convert it again: it creates a plain storage that
    /// expands the globs and reads every file on its own instead of taking its share of the read tasks from
    /// the initiator, so N nodes insert the data N times. Rewrite the source the same way `IStorageCluster::read`
    /// does for a `SELECT`: the function becomes its `*Cluster` variant with the cluster name argument. The other
    /// arguments stay as written, so that the nodes take the structure from the insertion table with its `DEFAULT`
    /// expressions unless the query gives one.
    {
        auto & select_to_send = query_to_send->as<ASTInsertQuery &>().select->as<ASTSelectWithUnionQuery &>();
        /// The query is forwarded to the nodes of `src_cluster`, which is the source storage's own cluster.
        src_storage_cluster->updateQueryToSendIfNeeded(
            select_to_send.list_of_selects->children.at(0), src_snapshot, local_context, src_storage_cluster->getClusterName(),
            /*add_structure_and_format=*/false);
    }

    String query_str;
    {
        WriteBufferFromOwnString buf;
        IAST::FormatSettings ast_format_settings(
            /*one_line=*/true, /*identifier_quoting_rule=*/IdentifierQuotingRule::Always);
        query_to_send->IAST::format(buf, ast_format_settings);
        query_str = buf.str();
    }

    QueryPipeline pipeline;
    ContextMutablePtr query_context = Context::createCopy(local_context);
    query_context->increaseDistributedDepth();
    query_context->setSetting("skip_unavailable_shards", true);
    /// The replicas parse the path argument again, so they must read the archive syntax as the initiator did.
    query_context->setSetting("allow_archive_path_syntax", settings[Setting::allow_archive_path_syntax].value);
    /// Same contract as the other remote paths: the inter-server settings packet must not carry the
    /// initiator-only settings either.
    {
        Settings stripped_settings = query_context->getSettingsRef();
        ClusterProxy::stripInitiatorOnlySettings(stripped_settings);
        query_context->setSettings(stripped_settings);
    }

    std::optional<ActionsDAG> filter_dag;
    const ActionsDAG::Node * predicate = nullptr;
    if (select_query && (select_query->prewhere() || select_query->where()))
    {
        /// The metadata and the snapshot are acquired outside of the `try` block below:
        /// a failure there is a real storage-side problem rather than an expected miss of
        /// the best-effort condition analysis, so it has to propagate.
        const auto columns = src_snapshot->getColumns(GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All));

        try
        {
            /// `PREWHERE` and `WHERE` can reference aliases introduced in the `WITH` clause or in the `SELECT` list,
            /// as in `WITH splitByChar(' ', line) AS values SELECT ... WHERE length(values) >= 3`.
            /// The condition is analyzed here in isolation from the rest of the query, so the aliases have to be
            /// substituted first - otherwise the analysis below would not be able to resolve them.
            /// It is done on a copy, because the original AST has already been serialized for the remote nodes.
            NameSet source_columns_set;
            for (const auto & column : columns)
                source_columns_set.insert(column.name);

            ASTPtr select_copy = select_query->clone();
            Aliases aliases;
            QueryAliasesVisitor(aliases).visit(select_copy);
            MarkTableIdentifiersVisitor::Data mark_identifiers_data{aliases};
            MarkTableIdentifiersVisitor(mark_identifiers_data).visit(select_copy);
            QueryNormalizer::Data normalizer_data(
                aliases,
                source_columns_set,
                /*ignore_alias_=*/ false,
                QueryNormalizer::ExtractedSettings(settings),
                /*allow_self_aliases_=*/ true);
            QueryNormalizer(normalizer_data).visit(select_copy);

            const auto & normalized_select = select_copy->as<ASTSelectQuery &>();

            ASTPtr condition_ast;
            if (normalized_select.prewhere() && normalized_select.where())
                condition_ast = makeASTOperator("and", normalized_select.prewhere()->clone(), normalized_select.where()->clone());
            else if (normalized_select.prewhere())
                condition_ast = normalized_select.prewhere()->clone();
            else
                condition_ast = normalized_select.where()->clone();

            auto syntax = TreeRewriter(local_context).analyze(condition_ast, columns);
            filter_dag = ExpressionAnalyzer(condition_ast, syntax, local_context).getActionsDAG(true, true);
            predicate = filter_dag->getOutputs().at(0);
        }
        catch (...)
        {
            /// Filter extraction is best-effort: the condition is analyzed here in isolation
            /// from the rest of the query, so the analysis can legitimately fail (e.g. the
            /// predicate references columns qualified with a table alias, which is not
            /// resolvable in this isolated pass). Fall back to no pruning so the query still
            /// executes correctly. This is an expected outcome for some queries rather than
            /// an error, hence the low log level. A logical error, however, indicates a bug
            /// rather than an expected miss, so it is logged prominently.
            tryLogCurrentException(
                logger,
                "Cannot build the filter expression for pruning in INSERT ... SELECT; continuing without pruning",
                getCurrentExceptionCode() == ErrorCodes::LOGICAL_ERROR ? LogsLevel::error : LogsLevel::debug);
            filter_dag.reset();
            predicate = nullptr;
        }
    }
    auto extension = src_storage_cluster->getTaskIteratorExtension(
        predicate, filter_dag ? &*filter_dag : nullptr, local_context, src_cluster, src_metadata_snapshot);

    /// -Cluster storage treats each replicas as a shard in cluster definition
    /// so, it's enough to consider only shards here
    size_t replica_index = 0;
    for (const auto & shard : src_cluster->getShardsInfo())
    {
        auto pools = shard.pool->getShuffledPools(settings);
        chassert(pools.size() == 1);

        IConnections::ReplicaInfo replica_info{.number_of_current_replica = replica_index};
        ++replica_index;
        auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
            pools.at(0).pool,
            query_str,
            std::make_shared<const Block>(Block{}),
            query_context,
            /*throttler=*/nullptr,
            Scalars{},
            Tables{},
            QueryProcessingStage::Complete,
            RemoteQueryExecutor::Extension{.task_iterator = extension.task_iterator, .replica_info = std::move(replica_info)});
        remote_query_executor->setLogger(logger);
        /// check if destination table exists on nodes
        remote_query_executor->setMainTable(dst_storage->getStorageID());

        Pipe pipe{std::make_shared<RemoteSource>(
            remote_query_executor, false, settings[Setting::async_socket_for_remote], settings[Setting::async_query_sending_for_remote])};
        pipe.addSimpleTransform([&](const SharedHeader & header) { return std::make_shared<UnmarshallBlocksTransform>(header); });
        QueryPipeline remote_pipeline{std::move(pipe)};
        remote_pipeline.complete(std::make_shared<EmptySink>(remote_query_executor->getSharedHeader()));

        pipeline.addCompletedPipeline(std::move(remote_pipeline));
    }

    return pipeline;
}


namespace
{

/// What an INSERT may require of the table it names: an engine and column types, each refused when it differs.
/// Returns the requirements it checked, empty when there were none.
SettingsChanges checkInsertExpectations(const StoragePtr & table, const StorageMetadataPtr & metadata_snapshot, const Settings & settings)
{
    const String expected_engine = settings[Setting::insert_expected_table_engine].value;
    const auto & expected_types = settings[Setting::insert_expected_column_types].value;
    if (expected_engine.empty() && expected_types.empty())
        return {};

    if (!expected_engine.empty() && table->getName() != expected_engine)
        throw Exception(
            ErrorCodes::UNEXPECTED_TABLE_ENGINE,
            "Table {} has engine {} while the INSERT expects {} (insert_expected_table_engine)",
            table->getStorageID().getNameForLogs(),
            table->getName(),
            expected_engine);

    const auto & columns = metadata_snapshot->getColumns();
    for (const auto & expected_type : expected_types)
    {
        const auto & name_and_type = expected_type.safeGet<Tuple>();
        const auto & name = name_and_type.at(0).safeGet<String>();
        const auto & type = name_and_type.at(1).safeGet<String>();
        const auto * column = columns.tryGet(name);
        if (!column)
            throw Exception(
                ErrorCodes::INCOMPATIBLE_SCHEMA,
                "Table {} declares no column `{}`, which the INSERT expects as {} (insert_expected_column_types)",
                table->getStorageID().getNameForLogs(),
                name,
                type);
        if (column->type->getName() != type)
            throw Exception(
                ErrorCodes::INCOMPATIBLE_SCHEMA,
                "Table {} declares column `{}` as {} while the INSERT expects {} (insert_expected_column_types)",
                table->getStorageID().getNameForLogs(),
                name,
                column->type->getName(),
                type);
    }

    return {{"insert_expected_table_engine", expected_engine}, {"insert_expected_column_types", Field{expected_types}}};
}

/// A Distributed table forwards the expectations, so a shard never checks a column the table does not declare.
void checkExpectedColumnsAreDeclared(const StoragePtr & table, const StorageMetadataPtr & metadata_snapshot, const Settings & settings)
{
    const auto & columns = metadata_snapshot->getColumns();
    for (const auto & expected_type : settings[Setting::insert_expected_column_types].value)
    {
        const auto & name_and_type = expected_type.safeGet<Tuple>();
        const auto & name = name_and_type.at(0).safeGet<String>();
        if (!columns.has(name))
            throw Exception(
                ErrorCodes::INCOMPATIBLE_SCHEMA,
                "Table {} declares no column `{}`, which the INSERT expects as {} (insert_expected_column_types)",
                table->getStorageID().getNameForLogs(),
                name,
                name_and_type.at(1).safeGet<String>());
    }
}

/// A column the user may not see is neither looked up nor named in an error, here or by a shard.
void checkAccessToExpectedColumns(const ContextPtr & context, const StorageID & table_id, const IStorage & table)
{
    const auto & expected_types = context->getSettingsRef()[Setting::insert_expected_column_types].value;
    if (expected_types.empty())
        return;
    Names expected_names;
    for (const auto & expected_type : expected_types)
        expected_names.push_back(expected_type.safeGet<Tuple>().at(0).safeGet<String>());
    context->checkAccess(AccessType::SHOW_COLUMNS, table_id, expected_names);

    /// An Alias table has the columns of its target, so the user must see them there too.
    const auto * alias = table.as<StorageAlias>();
    if (!alias)
        return;
    const NameSet unique_names(expected_names.begin(), expected_names.end());
    if (alias->filterColumnsGrantedThroughChain(context, AccessType::SHOW_COLUMNS, expected_names).size() != unique_names.size())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Not enough privileges to check the columns of the target of {} (insert_expected_column_types)",
            table_id.getNameForLogs());
}

}

BlockIO InterpreterInsertQuery::execute()
{
    auto context = getContext();
    const Settings & settings = context->getSettingsRef();
    auto & query = query_ptr->as<ASTInsertQuery &>();

    StoragePtr table = getTable(query);
    setInsertContextValues(context, query, table);
    if (context->getServerSettings()[ServerSetting::disable_insertion_and_mutation]
        && query.table_id.database_name != DatabaseCatalog::SYSTEM_DATABASE
        && query.table_id.database_name != DatabaseCatalog::TEMPORARY_DATABASE)
    {
        /// Allow inserts that write out to external storage (object storage, message queues,
        /// external databases): they create no merge tasks on this replica.
        /// Background streaming pushes (`no_destination`) skip the external table and feed attached
        /// materialized views instead, producing `MergeTree` parts, so they are not exempt.
        bool writes_out_to_external_storage = !no_destination
            && (table->isObjectStorage() || table->isDataLake()
                || table->isMessageQueue() || table->isExternalDatabase());

        if (!writes_out_to_external_storage)
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Insert queries are prohibited");
    }

    if (context->getMessageQueueDisableInsertion()
        && table->isMessageQueue()
        && no_destination)
    {
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Message queue insertion is disabled");
    }

    checkStorageSupportsTransactionsIfNeeded(table, getContext());

    if (query.partition_by && !table->supportsPartitionBy())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "PARTITION BY clause is not supported by storage");

    if (query.returning)
    {
        if (no_destination || async_insert)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "RETURNING is not supported for this kind of INSERT");

        ASTPtr returning_input_function;
        ASTInsertQuery::tryFindInputFunction(query.returning, returning_input_function);
        if (returning_input_function)
            throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT, "The `input` table function is not supported in RETURNING");

        if (query.select)
        {
            ASTPtr input_function;
            query.tryFindInputFunction(input_function);
            if (input_function && context->getQueryContext()->getInputBlocksReaderCallback())
                checkClientSupportsReturningWithDataSentSeparately(context);
        }
    }

    /// Handed to the async insert queue transform on the queue route, which drops it once the queue has
    /// the block, so it does not outlive the flush wait. The SELECT side's own lock does outlive it, and
    /// that is why the queue route is refused below for a SELECT that may read the destination.
    auto table_lock = table->lockForShare(context->getInitialQueryId(), settings[Setting::lock_acquire_timeout]);

    table->updateExternalDynamicMetadataIfExists(context);
    auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);

    /// Access the storage itself guards the write with (e.g. the source access of a table of a
    /// `URL` database, or the grant on the target of an `Alias` table). It is also checked when the
    /// sink is created, but that happens in a background flush for asynchronous inserts, so the check
    /// has to be repeated here. It is done before the columns are expanded: the column list of an
    /// `Alias` table is the one of its target, and an error of the expansion (e.g. of a column
    /// transformer) would otherwise show it to a user without access to the target.
    bool storage_insert_access_checked
        = checkStorageInsertAccessBeforeColumnExpansion(
            query, table, metadata_snapshot, context, !skip_target_insert_access_check, allow_materialized);

    auto query_sample_block = getSampleBlock(query, table, metadata_snapshot, context, no_destination, allow_materialized);
    /// For table functions we check access while executing
    /// getTable() -> ITableFunction::execute().
    /// `skip_target_insert_access_check` is set only for the internal populate of `CREATE TABLE ... AS
    /// SELECT` into a temporary `_tmp_replace_*` table; the final-name `INSERT` privilege is verified up
    /// front by the caller, so re-authorizing `INSERT` on the meaningless temporary name would be a
    /// spurious `ACCESS_DENIED` for table-scoped grants. Source `SELECT` access is still checked below.
    if (!query.table_function && !skip_target_insert_access_check)
        context->checkAccess(AccessType::INSERT, query.table_id, query_sample_block.getNames());

    /// Record the inserted table and its columns in the query log. The tables written by materialized views are
    /// recorded by `InsertDependenciesBuilder`.
    if (context->hasQueryContext())
        context->getQueryContext()->addQueryAccessInfo(table->getStorageID(), query_sample_block.getNames());

    /// Access the storage itself guards the write with (e.g. the source access of a table of a
    /// `URL` database). It is also checked when the sink is created, but that happens in a
    /// background flush for asynchronous inserts, so the check has to be repeated here.
    if (!query.table_function && !storage_insert_access_checked)
        table->checkInsertIsAllowed(context);

    /// The RETURNING query reads the inserted data instead of the table, so the access checks and the row policies
    /// of the tables that a table like `Alias`, `Distributed` or a materialized view reads from would not be applied.
    /// Checked after the access check of the insert, so the engine is not reported to a user without access to the table.
    if (query.returning && (table->readsFromOtherTables() || dynamic_cast<const StorageMaterializedView *>(table.get())))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "RETURNING is not supported for INSERT into a table with the engine {}, which reads from other tables",
            table->getName());

    if (!query.table_function && !skip_target_insert_access_check)
        checkAccessToExpectedColumns(context, query.table_id, *table);

    /// The table named is checked and the requirements consumed: the writes it makes on its own, into inner tables
    /// or views, are its own. Only a Distributed table on the first hop forwards them, for each shard to check its table.
    if (table->getName() != "Distributed" || context->getClientInfo().distributed_depth > 0)
        consumed_insert_expectations = checkInsertExpectations(table, metadata_snapshot, settings);
    else
        checkExpectedColumnsAreDeclared(table, metadata_snapshot, settings);
    if (!consumed_insert_expectations.empty())
    {
        /// Consumed on a copy: a caller that queues this insert keeps them, for the flush to check its own table.
        context_without_insert_expectations = Context::createCopy(context);
        /// Reset rather than set to empty: a changed mandatory setting would still be sent to a shard that reads from it.
        context_without_insert_expectations->resetSettingsToDefaultValue({"insert_expected_table_engine", "insert_expected_column_types"});
        context = context_without_insert_expectations;
        WithMutableContext::context = context;
    }

    if (!allow_materialized)
    {
        for (const auto & column : metadata_snapshot->getColumns())
            if (column.default_desc.kind == ColumnDefaultKind::Materialized && query_sample_block.has(column.name))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert column {}, because it is MATERIALIZED column.", column.name);
    }

    BlockIO res;
    if (query.select && !query.async_insert_flush)
    {
        if (settings[Setting::parallel_distributed_insert_select] && !query.returning)
        {
            /// distributed write paths may mutate the SELECT AST (CTE expansion), so keep a backup
            auto saved_select = query.select->clone();

            /// Other nodes would insert into their own tables, which the requirements consumed here did not check.
            const bool can_insert_on_other_nodes = consumed_insert_expectations.empty();
            if (can_insert_on_other_nodes)
            {
                auto distributed = table->distributedWrite(query, context);
                if (distributed)
                    res.pipeline = std::move(*distributed);
            }
            if (!res.pipeline.initialized() && can_insert_on_other_nodes)
            {
                if (auto pipeline = distributedWriteIntoReplicatedMergeTreeOrDataLakeFromClusterStorage(query, saved_select, context); pipeline)
                    res.pipeline = std::move(*pipeline);
            }
            if (!res.pipeline.initialized() && can_insert_on_other_nodes)
            {
                auto pipeline = buildInsertSelectPipelineParallelReplicas(query, table);
                if (pipeline)
                    res.pipeline = std::move(*pipeline);
            }

            query.select = std::move(saved_select);
        }
        if (!res.pipeline.initialized())
        {
            /// The remaining eligibility guards need the built SELECT pipeline, so
            /// `addInsertToSelectPipeline` makes the final decision.
            std::string_view reason;
            /// Internal inserts (refresh, POPULATE, CTAS) swap or publish their destination as soon as
            /// execute() returns, so the async route with wait_for_async_insert = 0 would race the flush
            /// and lose data. Kept before the transaction guard, which throws rather than downgrades.
            if (query.returning)
                reason = "the query has RETURNING";
            else if (!is_initial_insert)
                reason = "insert is not user-initiated";
            else if (!settings[Setting::async_insert_select_as_async_insert])
                reason = "async_insert_select_as_async_insert is disabled";
            else if (!context->tryGetAsynchronousInsertQueue())
                reason = "asynchronous insert queue is not configured";
            else if (!settings[Setting::async_insert] && !table->areAsynchronousInsertsEnabled())
                reason = "async_insert is disabled for this query and table";
            /// Async inserts are never used inside a transaction. Checked before the guards that only
            /// downgrade the query, and with the same contract as the inlined-data path in
            /// `executeQuery`, so `INSERT ... VALUES` and `INSERT ... SELECT` react to the same
            /// settings alike: throw, unless the user opted out of the exception.
            else if (AsynchronousInsertQueue::checkInsideTransaction(context))
                reason = "query runs inside a transaction";
            /// `StorageAlias::isMergeTree` delegates to its target, so the alias needs no unwrapping.
            else if (!table->isMergeTree())
                reason = "destination table is not a MergeTree-family table";
            else if ((settings[Setting::insert_quorum].valueOr(0) > 1 || settings[Setting::insert_quorum].is_auto)
                && !settings[Setting::insert_quorum_parallel])
                reason = "insert_quorum is enabled without insert_quorum_parallel";
            else if (skip_target_insert_access_check)
                reason = "internal populate of CREATE TABLE ... AS SELECT";
            else if (table->isRemote())
                reason = "destination table is remote";
            else if (query.table_function)
                reason = "destination is a table function";

            if (!reason.empty())
                LOG_DEBUG(logger, "INSERT ... SELECT will be executed synchronously (reason: {})", reason);

            res.pipeline = buildInsertSelectPipeline(query, table, /* add_async_insert_queue_transform */ reason.empty(), table_lock);
        }
    }
    else
    {
        res.pipeline = buildInsertPipeline(query, table);
    }

    /// An ALTER may have run while the pipeline was built, so check the table again after it took its metadata.
    if (!consumed_insert_expectations.empty())
    {
        auto used_metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
        checkInsertExpectations(table, used_metadata_snapshot, settings);
    }

    res.pipeline.addStorageHolder(table);

    /// Keep the share lock until the pipeline finishes (not just while it is being built), so that
    /// the dependent-view discovery and the commit of the inserted data are indivisible with respect
    /// to an exclusive lock on the table. The atomic `CREATE MATERIALIZED VIEW ... POPULATE` relies
    /// on this: under its brief exclusive lock on the source, any concurrent `INSERT` has either
    /// already committed (and is covered by the pinned snapshot) or has not yet discovered the
    /// dependent views (and will see the newly registered view).
    /// Empty when the async insert queue transform took the lock over: it commits through a separate
    /// flush that takes its own lock, and the route is refused when any dependent view exists.
    if (table_lock)
    {
        QueryPlanResourceHolder insert_resources;
        insert_resources.table_locks.emplace_back(std::move(table_lock));
        res.pipeline.addResources(std::move(insert_resources));
    }

    /// Its sinks and views keep only a weak reference to it.
    if (context_without_insert_expectations)
    {
        QueryPlanResourceHolder context_holder;
        context_holder.interpreter_context.emplace_back(context_without_insert_expectations);
        res.pipeline.addResources(std::move(context_holder));
    }

    if (const auto * mv = dynamic_cast<const StorageMaterializedView *>(table.get()))
        res.pipeline.addStorageHolder(mv->getTargetTable());

    if (query.returning)
        addReturning(query, table, res);

    /// The rows the SELECT and the RETURNING query read are charged to the read quota, as for a SELECT alone.
    const bool reads_select = query.select && !query.async_insert_flush;
    if (reads_select || query.returning)
    {
        if ((reads_select && !select_ignores_quota) || (query.returning && !returning_ignores_quota))
            res.pipeline.setQuota(context->getQuota());
        res.pipeline.setNormalizedQueryHash(context->getNormalizedQueryHash());
    }

    return res;
}


void InterpreterInsertQuery::addReturning(ASTInsertQuery & query, const StoragePtr & table, BlockIO & res)
{
    if (!returning_output || !returning_metadata)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The pipeline of INSERT ... RETURNING has no output or metadata for the inserted data");

    if (!res.pipeline.completed())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The pipeline of INSERT ... RETURNING is not completed");

    auto context = getContext();
    size_t insert_num_threads = res.pipeline.getNumThreads();

    /// The pipe contains the whole INSERT pipeline, and its output is the copy of the data written into the table.
    QueryPlanResourceHolder insert_resources;
    Pipe inserted_data = QueryPipeline::toPipeWithOutputProcessor(std::move(res.pipeline), std::move(returning_output), insert_resources);

    /// The RETURNING query reads the inserted data instead of the table,
    /// the same way as a materialized view reads the inserted blocks instead of its source table.
    /// The table may have been altered since the data was built, so its structure is described by `returning_metadata`.
    std::shared_ptr<StorageValues> inserted_data_storage;

    /// `EXPLAIN PIPELINE` only prints the pipeline, which is not executed. Building the RETURNING query must not run the insert
    /// (e.g. to build a set for the index analysis), so the query reads an empty block, and the insert is added as a separate pipeline.
    std::optional<Pipe> insert_for_explain;
    if (explain_only)
    {
        auto empty_block = inserted_data.getHeader().cloneEmpty();
        insert_for_explain = std::move(inserted_data);
        inserted_data_storage = std::make_shared<StorageValues>(table->getStorageID(), returning_metadata->getColumns(), std::move(empty_block));
    }
    else
    {
        inserted_data_storage = std::make_shared<StorageValues>(table->getStorageID(), returning_metadata->getColumns(), std::move(inserted_data));
    }

    auto select_context = Context::createCopy(context);
    select_context->addViewSource(inserted_data_storage);
    /// Table functions in the query use these columns as a structure hint, so they go without the defaults of `addNestedSizesDefaults`.
    select_context->setInsertionTable(
        context->getInsertionTable(),
        context->getInsertionTableColumnNames(),
        std::make_shared<ColumnsDescription>(returning_metadata->getColumns()));

    /// The RETURNING query without FROM reads the inserted data. This is the only way to refer to the data inserted into a table function.
    const auto & inserted_data_storage_id = inserted_data_storage->getStorageID();
    select_context->setSetting("implicit_table_at_top_level",
        backQuote(inserted_data_storage_id.getDatabaseName()) + "." + backQuote(inserted_data_storage_id.getTableName()));

    /// A scalar subquery is executed during the analysis. If it read the inserted data, the insert would run
    /// before the rest of the query is built, and a later error would fail the query after the data is written.
    inserted_data_storage->setPreparedPipeReadAllowed(false);
    InterpreterSelectQueryAnalyzer interpreter(query.returning->clone(), select_context, SelectQueryOptions(), inserted_data_storage);
    inserted_data_storage->setPreparedPipeReadAllowed(true);
    res.pipeline = QueryPipelineBuilder::getPipeline(interpreter.buildQueryPipeline());
    returning_ignores_quota = interpreter.ignoreQuota();

    /// If the RETURNING query does not read the table, the data still has to be inserted.
    auto unread_data = inserted_data_storage->extractPreparedPipe();
    if (insert_for_explain)
        unread_data = std::move(insert_for_explain);

    if (unread_data)
    {
        QueryPipeline insert_pipeline(std::move(*unread_data));
        insert_pipeline.complete(std::make_shared<EmptySink>(insert_pipeline.getSharedHeader()));
        res.pipeline.addCompletedPipeline(std::move(insert_pipeline));
    }

    res.pipeline.addResources(std::move(insert_resources));
    /// The pipeline of the insert also pushes to the dependent materialized views, so keep it sequential if it was.
    if (returning_insert_views_serial)
        res.pipeline.setNumThreads(insert_num_threads);
    else
        res.pipeline.setNumThreads(std::max(res.pipeline.getNumThreads(), insert_num_threads));
}


StorageID InterpreterInsertQuery::getDatabaseTable() const
{
    return query_ptr->as<ASTInsertQuery &>().table_id;
}

void InterpreterInsertQuery::extendQueryLogElemImpl(QueryLogElement & elem, ContextPtr context_)
{
    const auto & insert_table = context_->getInsertionTable();
    if (!insert_table.empty())
    {
        elem.query_databases.insert(backQuoteIfNeed(insert_table.getDatabaseName()));
        elem.query_tables.insert(insert_table.getFullTableName());
    }
}


void InterpreterInsertQuery::extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr &, ContextPtr context_) const
{
    extendQueryLogElemImpl(elem, context_);
}

void InterpreterInsertQuery::setInsertContextValues(ContextMutablePtr context_, const ASTInsertQuery & insert_query, const StoragePtr & table)
{
    const auto metadata_snapshot = table->getInMemoryMetadataPtr(context_, false);
    std::optional<Names> insert_columns;
    if (insert_query.columns)
    {
        const auto columns_ast = processColumnTransformers(context_->getCurrentDatabase(), table, metadata_snapshot, insert_query.columns);
        Names names;
        names.reserve(columns_ast->children.size());
        for (const auto & identifier : columns_ast->children)
        {
            std::string current_name = identifier->getColumnName();
            names.emplace_back(std::move(current_name));
        }

        insert_columns = std::move(names);
    }

    context_->setInsertionTable(insert_query.table_id, insert_columns, std::make_shared<ColumnsDescription>(metadata_snapshot->columns));
}

void registerInterpreterInsertQuery(InterpreterFactory & factory);
void registerInterpreterInsertQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        /// A forwarded (SECONDARY_QUERY) insert must stay out of the async queue; see is_initial_insert.
        const bool is_initial_insert
            = args.context->getClientInfo().query_kind == ClientInfo::QueryKind::INITIAL_QUERY;
        return std::make_unique<InterpreterInsertQuery>(
            args.query,
            args.context,
            args.allow_materialized,
            /* no_squash */false,
            /* no_destination */false,
            /* async_insert */false,
            is_initial_insert,
            args.options.positional_arguments_already_resolved,
            /* query_snapshot_store */nullptr,
            /* query_snapshot_participant */nullptr,
            args.options.is_secondary_query_root);
    };
    factory.registerInterpreter("InterpreterInsertQuery", create_fn);
}


}
