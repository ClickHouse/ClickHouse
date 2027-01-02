#include <Processors/QueryPlan/resolveStorages.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromTableStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromTableFunctionStep.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/Sources/NullSource.h>

#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>

#include <Interpreters/Cache/QueryPlanCacheUtils.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/getEffectiveMaxThreads.h>

#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>

#include <Storages/IStorage.h>
#include <Planner/Utils.h>
#include <Core/Settings.h>

#include <stack>
#include <Common/StackWithMemoryTracking.h>
#include <Common/AsyncCallback.h>
#include <Common/NaNUtils.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsNonZeroUInt64 max_distributed_connections;
    extern const SettingsFloat max_streams_to_max_threads_ratio;
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int PARAMETER_OUT_OF_BOUND;
    extern const int UNKNOWN_TABLE;
    extern const int CANNOT_PARSE_TEXT;
    extern const int ILLEGAL_PREWHERE;
}

Identifier parseTableIdentifier(const std::string & str, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    Tokens tokens(str.data(), str.data() + str.size(), settings[Setting::max_query_size]);
    IParser::Pos pos(tokens, static_cast<unsigned>(settings[Setting::max_parser_depth]), static_cast<unsigned>(settings[Setting::max_parser_backtracks]));
    Expected expected;

    ParserCompoundIdentifier parser(false, false);
    ASTPtr res;
    if (!parser.parse(pos, res, expected))
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse itable identifier ({})", str);

    return Identifier(std::move(res->as<ASTIdentifier>()->name_parts));
}

std::shared_ptr<TableNode> resolveTable(const Identifier & identifier, const ContextPtr & context)
{
    /// The plan names a resolved table: `db`.`table` is read as written, not as a table path in the current database.
    auto resolve_result = IdentifierResolver::tryResolveTableIdentifier(
        identifier, context, /*allow_compound_table_identifier_qualification=*/ false);
    if (!resolve_result)
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Unknown table {}", identifier.getFullName());

    return resolve_result;
}

static QueryTreeNodePtr resolveTableFunction(const ASTPtr & table_function, const ContextPtr & context)
{
    QueryTreeNodePtr query_tree_node = buildTableFunctionQueryTree(table_function, context);

    bool only_analyze = false;
    QueryAnalyzer analyzer(only_analyze);
    analyzer.resolve(query_tree_node, nullptr, context);

    return query_tree_node;
}

static ASTPtr makeASTForReadingColumns(const Names & names, ASTPtr table_expression)
{
    auto select = make_intrusive<ASTSelectQuery>();
    auto columns = make_intrusive<ASTExpressionList>();
    for (const auto & name : names)
        columns->children.push_back(make_intrusive<ASTIdentifier>(name));

    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    auto table_element = make_intrusive<ASTTablesInSelectQueryElement>();
    table_element->children.push_back(table_expression);
    table_element->table_expression = std::move(table_expression);
    tables->children.push_back(std::move(table_element));

    select->setExpression(ASTSelectQuery::Expression::SELECT, std::move(columns));
    select->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

    return select;
}

static ASTPtr wrapWithUnion(ASTPtr select)
{
    auto select_with_union = make_intrusive<ASTSelectWithUnionQuery>();
    auto selects = make_intrusive<ASTExpressionList>();
    selects->children.push_back(select);
    select_with_union->list_of_selects = selects;
    select_with_union->children.push_back(select_with_union->list_of_selects);

    return select_with_union;
}

static QueryPlanResourceHolder replaceReadingFromTable(
    QueryPlan::Node & node,
    QueryPlan::Nodes & nodes,
    const ContextPtr & context,
    const QueryPlan::ExpectedStorageIdentities * expected_identities,
    const StorageLimitsList * enclosing_storage_limits)
{
    const auto * reading_from_table = typeid_cast<const ReadFromTableStep *>(node.step.get());
    const auto * reading_from_table_function = typeid_cast<const ReadFromTableFunctionStep *>(node.step.get());
    if (!reading_from_table && !reading_from_table_function)
        return {};

    const auto & header = node.step->getOutputHeader();
    auto column_names = header->getNames();

    StoragePtr storage;
    StorageSnapshotPtr snapshot;
    SelectQueryInfo select_query_info;
    ASTPtr table_function_ast;
    /// Set for the reads the planner checks `SELECT` for.
    std::optional<StorageID> storage_id_to_check;

    if (reading_from_table)
    {
        Identifier identifier = parseTableIdentifier(reading_from_table->getTable(), context);
        auto table_node = resolveTable(identifier, context);

        storage = table_node->getStorage();
        snapshot = table_node->getStorageSnapshot();
        storage_id_to_check = table_node->getStorageID();
        select_query_info.table_expression_modifiers = reading_from_table->getTableExpressionModifiers();
    }
    else
    {
        auto serialized_ast = reading_from_table_function->getSerializedAST();
        ParserFunction parser(false, true);
        const auto & settings = context->getSettingsRef();
        table_function_ast = parseQuery(
            parser,
            serialized_ast,
            settings[Setting::max_query_size],
            settings[Setting::max_parser_depth],
            DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

        {
            SelectIntersectExceptQueryVisitor::Data data{settings[Setting::intersect_default_mode], settings[Setting::except_default_mode]};
            SelectIntersectExceptQueryVisitor{data}.visit(table_function_ast);
        }

        {
            /// Normalize SelectWithUnionQuery
            NormalizeSelectWithUnionQueryVisitor::Data data{settings[Setting::union_default_mode]};
            NormalizeSelectWithUnionQueryVisitor{data}.visit(table_function_ast);
        }

        auto query_tree_node = resolveTableFunction(table_function_ast, context);
        if (auto * table_function_node = query_tree_node->as<TableFunctionNode>())
        {
            storage = table_function_node->getStorage();
            snapshot = table_function_node->getStorageSnapshot();
            /// Regular table functions are checked in `ITableFunction::execute`.
            if (table_function_node->isParameterizedView())
                storage_id_to_check = table_function_node->getStorageID();
            /// Carry the resolved table-function subtree so that the aggregation hash-table-stats
            /// cache key (see calculateHashTableCacheKeys) can tell different arguments apart. A
            /// table-function storage has no UUID and its StorageID does not depend on the arguments
            /// (any numbers(N) reads from `_table_function.numbers`), so without this the key would
            /// hash only the storage name and e.g. numbers(1) and numbers(1e6) would collide after a
            /// serialized-plan round-trip (distributed / serialize_query_plan). This mirrors the
            /// analyzer read path, which sets table_expression in PlannerJoinTree.
            /// FINAL / SAMPLE are serialized out-of-band from the AST (see ReadFromTableFunctionStep::serialize),
            /// so the node parsed back from serialized_ast does not carry them; copy them onto the node so the
            /// key also tells modifier-bearing reads apart.
            if (auto modifiers = reading_from_table_function->getTableExpressionModifiers(); modifiers != TableExpressionModifiers{})
                table_function_node->setTableExpressionModifiers(std::move(modifiers));
            select_query_info.table_expression = static_pointer_cast<ITableExpressionNode>(query_tree_node);
        }
        else if (auto * table_node = query_tree_node->as<TableNode>())
        {
            storage = table_node->getStorage();
            snapshot = table_node->getStorageSnapshot();
            storage_id_to_check = table_node->getStorageID();
        }
        else
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Unexpected query tree node type {}\n{}",
                query_tree_node->getNodeTypeName(),
                query_tree_node->dumpTree());

        select_query_info.table_expression_modifiers = reading_from_table_function->getTableExpressionModifiers();
    }

    /// Bind the read to the identity the caller has already validated. The check must happen here,
    /// between name resolution and `lockForShare`, exactly where normal planning pins the storage:
    /// once the lock is taken the resolved storage cannot be replaced underneath the query, so an
    /// identity proven here is the identity that executes. Anything the caller did not validate -
    /// a different UUID after a concurrent `DROP`/`CREATE` in an `Atomic` database, an unexpected
    /// table, or a table function (which has no UUID and can never be a cached-plan leaf) - is
    /// rejected with `INCORRECT_DATA`, which the query plan cache treats as a stale entry and
    /// recovers from by re-planning. Note that in UUID-less databases the recorded UUID is
    /// `Nil` for every table, so there the comparison only confirms the table name, exactly like
    /// the validation that produced it.
    if (expected_identities)
    {
        const auto & storage_id = storage->getStorageID();
        auto it = expected_identities->find({storage_id.getDatabaseName(), storage_id.table_name});
        if (it == expected_identities->end() || it->second.uuid != storage_id.uuid)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Table {} resolved to a storage that was not validated for this query plan",
                storage->getStorageID().getNameForLogs());

        /// The UUID pins the table object, but not its semantics: an in-place change
        /// (`ALTER TABLE ... MODIFY COLUMN`, `ALTER ROW POLICY`) landing between the caller's
        /// validation and this point keeps the UUID while the plan still bakes in the old schema
        /// or row-policy filter. The read would then execute the stale plan over the snapshot
        /// bound here. Re-check the proven semantics fingerprint against this exact snapshot -
        /// the metadata the read executes with - and reject the plan on any drift, exactly like
        /// an unexpected UUID.
        if (computeQueryPlanCacheSemanticsFingerprint(
                snapshot->metadata,
                context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.table_name, RowPolicyFilterType::SELECT_FILTER),
                context)
            != it->second.semantics_fingerprint)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Table {} was altered between query plan validation and execution",
                storage->getStorageID().getNameForLogs());
    }

    auto table_lock = storage->lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);

    /// The `SelectQueryInfo` built above has no query: the step carries only a table name and the
    /// table expression modifiers. Reads that need one get a `SELECT` over that table synthesized
    /// and re-analyzed below; the rest read the storage directly.
    const bool read_via_interpreter = storage->readRequiresAnalyzedQuery();

    /// A plan of the query plan cache (`expected_identities` is passed) may read a storage that re-analyzes the query
    /// (e.g. `Merge`): the interpreter applies the row policy of the table by itself, and the filter is repeated on top
    /// of that read below. A plan received from another node has no such guarantee, so it must push the filter down.
    const bool row_level_filter_on_top_of_interpreter = read_via_interpreter && expected_identities;
    if (reading_from_table && reading_from_table->getRowLevelFilter() && !row_level_filter_on_top_of_interpreter)
    {
        const auto & row_level_filter = reading_from_table->getRowLevelFilter();
        const auto required_columns = row_level_filter->actions.getRequiredColumnsNames();
        if (read_via_interpreter || !canPushDownRowPolicyFilter(*storage, snapshot->metadata->getColumns(), required_columns))
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Table {} cannot apply the row policy filter of the serialized query plan", storage->getStorageID().getNameForLogs());

        checkFilterInputsMatchTable(row_level_filter->actions, *snapshot, storage->getStorageID());

        for (const auto & name : required_columns)
            if (!header->has(name))
                column_names.push_back(name);

        select_query_info.row_level_filter = std::make_shared<FilterDAGInfo>(
            row_level_filter->actions.clone(), row_level_filter->column_name, row_level_filter->do_remove_column);
    }

    ASTPtr query;
    if (read_via_interpreter)
    {
        auto table_expression = make_intrusive<ASTTableExpression>();
        if (table_function_ast)
        {
            table_expression->children.push_back(table_function_ast);
            table_expression->table_function = std::move(table_function_ast);
        }
        else
        {
            const auto & table_id = storage->getStorageID();
            auto table_identifier = make_intrusive<ASTTableIdentifier>(table_id.database_name, table_id.table_name);
            table_expression->children.push_back(table_identifier);
            table_identifier->uuid = table_id.uuid;
            table_expression->database_and_table_name = std::move(table_identifier);
        }

        /// Restore FINAL / SAMPLE onto the reconstructed table expression: they are serialized separately
        /// from the table name / table function AST (see ReadFromTableStep::serialize and
        /// ReadFromTableFunctionStep::serialize), and this AST is all InterpreterSelectQueryAnalyzer sees,
        /// so without this the modifiers would be silently dropped from the read.
        if (select_query_info.table_expression_modifiers)
        {
            const auto & modifiers = *select_query_info.table_expression_modifiers;
            table_expression->final = modifiers.hasFinal();
            if (modifiers.hasSampleSizeRatio())
            {
                table_expression->sample_size = make_intrusive<ASTSampleRatio>(*modifiers.getSampleSizeRatio());
                table_expression->children.push_back(table_expression->sample_size);
            }
            if (modifiers.hasSampleOffsetRatio())
            {
                table_expression->sample_offset = make_intrusive<ASTSampleRatio>(*modifiers.getSampleOffsetRatio());
                table_expression->children.push_back(table_expression->sample_offset);
            }
        }

        query = makeASTForReadingColumns(column_names, std::move(table_expression));
        // std::cerr << query->dumpTree() << std::endl;
    }

    QueryPlan reading_plan;
    if (read_via_interpreter)
    {
        SelectQueryOptions options(QueryProcessingStage::FetchColumns);
        options.ignore_rename_columns = true;
        /// The synthesized query names a resolved table: it is read as written, like in `resolveTable`. A table function is user-written.
        ContextPtr analysis_context = context;
        if (reading_from_table)
        {
            auto as_written_context = Context::createCopy(context);
            as_written_context->setAllowCompoundTableIdentifierQualification(false);
            if (as_written_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
                as_written_context->setSetting("enable_case_insensitive_syntax", false);
            analysis_context = std::move(as_written_context);
        }

        InterpreterSelectQueryAnalyzer interpreter(wrapWithUnion(std::move(query)), analysis_context, options);
        if (enclosing_storage_limits)
            interpreter.addStorageLimits(*enclosing_storage_limits);
        reading_plan = std::move(interpreter).extractQueryPlan();
        reading_plan.addInterpreterContext(context);
        if (analysis_context != context)
            reading_plan.addInterpreterContext(analysis_context);

        /// The interpreter applies the row policy of the table by itself; this filter repeats it on top
        /// to keep the plan independent of that.
        if (reading_from_table && reading_from_table->getRowLevelFilter() && reading_plan.isInitialized())
        {
            const auto & row_level_filter = *reading_from_table->getRowLevelFilter();
            reading_plan.addStep(std::make_unique<FilterStep>(
                reading_plan.getCurrentHeader(),
                row_level_filter.actions.clone(),
                row_level_filter.column_name,
                row_level_filter.do_remove_column));
        }
    }
    else
    {
        SelectQueryOptions options(QueryProcessingStage::FetchColumns);
        auto storage_limits = enclosing_storage_limits ? std::make_shared<StorageLimitsList>(*enclosing_storage_limits)
                                                       : std::make_shared<StorageLimitsList>();
        storage_limits->emplace_back(buildStorageLimits(*context, options));
        /// Without the planner's `trivial_limit`, `max_rows_to_read` would count the whole table before the outer
        /// `LIMIT` can stop the read. It depends on the current `max_rows_to_read`, so it is computed here.
        if (reading_from_table)
            select_query_info.trivial_limit
                = reading_from_table->getReadShape().trivialLimit(storage_limits->back().local_limits.size_limits.max_rows);
        select_query_info.storage_limits = std::move(storage_limits);
        select_query_info.query = std::move(query);

        bool use_parallel_replicas = false;
        if (reading_from_table)
            use_parallel_replicas = reading_from_table->useParallelReplicas();

        auto mutable_context = Context::createCopy(context);
        mutable_context->setSetting("allow_experimental_parallel_reading_from_replicas", use_parallel_replicas);

        /// A direct read bypasses the planner, which checks `SELECT` on the columns. Like the planner, skip the
        /// columns that only the row policy reads. A plan of the query plan cache (`expected_identities` is passed)
        /// was checked already: by the planner when it was built, and by `validateQueryPlanCacheEntry` on a hit,
        /// both with the columns the query selects. The columns read here are the physical ones (the column behind
        /// an `ALIAS` column, the column picked for `count`), and checking them would deny what the planner allows.
        if (storage_id_to_check && !expected_identities)
            checkAccessRights(storage, *storage_id_to_check, snapshot, header->getNames(), context);

        const auto & settings = context->getSettingsRef();
        const ReadFromTableStep::ReadShape read_shape = reading_from_table ? reading_from_table->getReadShape() : ReadFromTableStep::ReadShape{};

        /// The same block size and number of streams as `PlannerJoinTree` chooses for the read.
        const UInt64 max_block_size = read_shape.max_block_size ? read_shape.max_block_size : UInt64(settings[Setting::max_block_size]);
        size_t max_streams = getEffectiveMaxThreads(*context);
        const bool is_sync_remote = storage->isRemote() && !(can_resume_async_tasks_on_another_thread && settings[Setting::async_socket_for_remote]);
        if (is_sync_remote)
            max_streams = settings[Setting::max_distributed_connections];
        if (read_shape.single_stream)
            max_streams = 1;

        if (max_streams > 1 && !is_sync_remote)
        {
            const double streams_with_ratio = static_cast<double>(max_streams) * static_cast<double>(settings[Setting::max_streams_to_max_threads_ratio]);
            if (!canConvertTo<size_t>(streams_with_ratio))
                throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
                    "Exceeded limit for `max_streams` with `max_streams_to_max_threads_ratio`. "
                    "Make sure that `max_streams * max_streams_to_max_threads_ratio` is in some reasonable boundaries, current value: {}",
                    streams_with_ratio);
            max_streams = static_cast<size_t>(streams_with_ratio);
        }

        if (max_streams == 0)
            max_streams = 1;

        storage->read(
            reading_plan,
            column_names,
            snapshot,
            select_query_info,
            mutable_context,
            QueryProcessingStage::FetchColumns,
            max_block_size,
            max_streams);

        /// Reads of a serialized plan bypass the planner, which records what a read accesses.
        if (context->hasQueryContext())
            context->getQueryContext()->addQueryAccessInfo(storage->getStorageID(), column_names);

        /// Preserve the mutable_context for the lifetime of query execution
        /// because source processors (e.g., StorageKeeperMapSource) may hold weak_ptr to it
        reading_plan.addInterpreterContext(mutable_context);
        /// The reading step keeps this copy and consults `make_distributed_plan` in it when it builds its
        /// IN sets, so a fallback of the plan has to be able to turn the setting off here as well.
        reading_plan.addDistributedPlanDecisionContext(mutable_context);
    }

    if (!reading_plan.isInitialized())
    {
        /// Create step which reads from empty source if storage has no data.
        auto source_header = std::make_shared<const Block>(snapshot->getSampleBlockForColumns(column_names));
        Pipe pipe(std::make_shared<NullSource>(source_header));
        auto read_from_pipe = std::make_unique<ReadFromPreparedSource>(std::move(pipe));
        read_from_pipe->setStepDescription("Read from NullSource");
        reading_plan.addStep(std::move(read_from_pipe));
    }

    auto converting_actions = ActionsDAG::makeConvertingActions(
        reading_plan.getCurrentHeader()->getColumnsWithTypeAndName(),
        header->getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    node.step = std::make_unique<ExpressionStep>(reading_plan.getCurrentHeader(), std::move(converting_actions));
    node.children = {reading_plan.getRootNode()};

    reading_plan.addStorageHolder(std::move(storage));
    reading_plan.addTableLock(std::move(table_lock));

    auto nodes_and_resource = QueryPlan::detachNodesAndResources(std::move(reading_plan));

    nodes.splice(nodes.end(), std::move(nodes_and_resource.first));
    return std::move(nodes_and_resource.second);
}

void QueryPlan::resolveStorages(
    const ContextPtr & context, const ExpectedStorageIdentities * expected_identities, const StorageLimitsList * enclosing_storage_limits)
{
    StackWithMemoryTracking<QueryPlan::Node *> stack;
    stack.push(getRootNode());
    while (!stack.empty())
    {
        auto * node = stack.top();
        stack.pop();

        if (const auto * delayed_creating_sets = typeid_cast<const DelayedCreatingSetsStep *>(node->step.get()))
        {
            for (const auto & set : delayed_creating_sets->getSets())
            {
                auto * set_plan = set->getQueryPlan();
                set_plan->resolveStorages(context, expected_identities, enclosing_storage_limits);
                /// The set-source plan is kept aside, so the contexts its resolved reads captured must be handed to
                /// this plan for a fallback to reach them, as the planner does for the set sources it builds.
                takeContextsFrom(*set_plan);
            }
        }

        for (auto * child : node->children)
            stack.push(child);

        if (node->children.empty())
            addResources(replaceReadingFromTable(*node, nodes, context, expected_identities, enclosing_storage_limits));
    }
}

}
