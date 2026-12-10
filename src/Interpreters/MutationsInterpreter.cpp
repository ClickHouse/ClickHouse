#include <set>

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <DataTypes/DataTypeSet.h>
#include <Interpreters/Set.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTrackerUtils.h>
#include <algorithm>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/MutationsNonDeterministicHelpers.h>
#include <Interpreters/misc.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/StorageFromMergeTreeDataPart.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/StorageSet.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/CreatingSetsTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/RowMaskActionsBatchStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/CountAffectedRowsStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Transforms/CheckSortedTransform.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectQuery.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/PreparedSets.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Processors/Sources/ThrowingExceptionSource.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/Identifier.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Planner/ActionsChain.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/Planner.h>
#include <Planner/PlannerContext.h>
#include <Planner/TableExpressionData.h>
#include <Planner/CollectTableExpressionData.h>
#include <Planner/Utils.h>
#include <Interpreters/Context.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Common/logger_useful.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <span>
#include <unordered_set>

namespace ProfileEvents
{
    extern const Event MutationAffectedRowsUpperBound;
    extern const Event RowMaskTypedSetUnionBatches;
    extern const Event RowMaskTypedSetUnionPrechecks;
}

namespace DB
{
namespace FailPoints
{
    extern const char mt_mutations_interpreter_pause_after_stage_set_resolution[];
}

namespace Setting
{
    extern const SettingsBool allow_nondeterministic_mutations;
    extern const SettingsBool analyzer_compatibility_prefer_alias_over_subcolumn;
    extern const SettingsBool prefer_column_name_to_alias;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsBool make_distributed_plan;
    extern const SettingsUInt64 max_rows_in_set;
    extern const SettingsUInt64 max_bytes_in_set;
    extern const SettingsUInt64 use_index_for_in_with_subqueries_max_values;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsSetOperationMode union_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode except_default_mode;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsAlterColumnSecondaryIndexMode alter_column_secondary_index_mode;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsBool materialize_ttl_recalculate_only;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsBool ttl_only_drop_parts;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_MUTATION_COMMAND;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int CANNOT_UPDATE_COLUMN;
    extern const int UNEXPECTED_EXPRESSION;
    extern const int ILLEGAL_STATISTICS;
    extern const int INCORRECT_QUERY;
    extern const int UNKNOWN_TABLE;
}

void checkNoRowPolicyForSetOperands(
    const ASTPtr & mutation_ast,
    const String & default_database,
    const ContextPtr & context,
    bool throw_if_unresolved)
{
    ASTPtr ast = mutation_ast->clone();
    AddDefaultDatabaseVisitor visitor(context, default_database);
    visitor.visit(ast);

    const auto check = [&](const ASTPtr & node, const auto & self) -> void
    {
        if (const auto * function = node->as<ASTFunction>();
            function && functionIsInOrGlobalInOperator(function->name) && function->arguments
            && function->arguments->children.size() == 2)
        {
            const auto & right_operand = function->arguments->children[1];
            if (const auto * table_identifier = right_operand->as<ASTTableIdentifier>())
            {
                auto resolved = IdentifierResolver::tryResolveTableIdentifierFromDatabaseCatalog(
                    Identifier(table_identifier->name_parts),
                    context,
                    /*allow_compound_table_identifier_qualification=*/ false); /// Read as the mutation will read them.
                if (!resolved.resolved_identifier && throw_if_unresolved)
                    throw Exception(
                        ErrorCodes::UNKNOWN_TABLE,
                        "Table {} on the right side of IN does not exist on the initiator. The other hosts do not run the query as "
                        "the initiating user. So the initiator must check whether the table is a Set table with a row policy. Run the "
                        "query on a host that has this table. Alternatively, let every host check the table as the initiating user. "
                        "For that, enable the server setting distributed_ddl_use_initial_user_and_roles on every host, and set "
                        "distributed_ddl_entry_format_version to at least {}",
                        table_identifier->formatForErrorMessage(),
                        DDLLogEntry::INITIATOR_USER_VERSION);

                auto * table_node = resolved.resolved_identifier ? resolved.resolved_identifier->as<TableNode>() : nullptr;
                if (auto * storage_set = table_node ? castStorage<StorageSet>(table_node->getStorage(), DeferredTable::Load).get() : nullptr)
                    storage_set->checkNoRowPolicy(context);
            }
        }

        for (const auto & child : node->children)
            self(child, self);
    };

    check(ast, check);
}

/// Stored SQL text always carries explicit modes, so the `*_default_mode` fallbacks are not reached in
/// practice; passing the current context settings just mirrors `executeQuery`.
void normalizeSetOperations(ASTPtr & ast, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    {
        SelectIntersectExceptQueryVisitor::Data data{settings[Setting::intersect_default_mode], settings[Setting::except_default_mode]};
        SelectIntersectExceptQueryVisitor{data}.visit(ast);
    }
    {
        NormalizeSelectWithUnionQueryVisitor::Data data{settings[Setting::union_default_mode]};
        NormalizeSelectWithUnionQueryVisitor{data}.visit(ast);
    }
}

ASTPtr prepareQueryAffectedAST(const std::vector<MutationCommand> & commands, const StoragePtr & storage, ContextPtr context)
{
    /// Execute `SELECT count() FROM storage WHERE predicate1 OR predicate2 OR ...` query.
    /// The result can differ from the number of affected rows (e.g. if there is an UPDATE command that
    /// changes how many rows satisfy the predicates of the subsequent commands).
    /// But we can be sure that if count = 0, then no rows will be touched.

    auto select = make_intrusive<ASTSelectQuery>();

    select->setExpression(ASTSelectQuery::Expression::SELECT, make_intrusive<ASTExpressionList>());
    auto count_func = makeASTFunction("count");
    select->select()->children.push_back(count_func);

    ASTs conditions;
    for (const MutationCommand & command : commands)
    {
        auto alter = command.ast();
        if (ASTPtr condition = getPartitionAndPredicateExpressionForMutationCommand(alter.get(), command.partition_ids, storage, context))
            conditions.push_back(std::move(condition));
    }

    if (conditions.size() > 1)
    {
        auto coalesced_predicates = makeASTOperator("or");
        coalesced_predicates->arguments->children = std::move(conditions);
        select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(coalesced_predicates));
    }
    else if (conditions.size() == 1)
    {
        select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(conditions.front()));
    }

    return select;
}

namespace
{

/// Builds the expression that counts the rows deleted by each command: a map from the 1-based index of a command to the
/// number of rows it deletes. A row is counted for the first command that deletes it, and a row already deleted by a
/// lightweight delete is not counted. The expression is
/// sumMap([multiIf(NOT isZeroOrNull(condition_1), 1, NOT isZeroOrNull(condition_2), 2, ..., 0)], [_row_exists])
ASTPtr makeDeletedRowsByCommandsExpression(const std::vector<MutationCommand> & commands, const StoragePtr & storage, ContextPtr context)
{
    /// A condition equal to an earlier one deletes no row first, so it gets no branch, and its count stays 0. Otherwise many
    /// mutations with the same condition would exceed `max_temporary_columns`, as each branch adds a constant.
    SetWithMemoryTracking<IASTHash> seen_conditions;
    auto multi_if = makeASTFunction("multiIf");
    for (size_t i = 0; i < commands.size(); ++i)
    {
        const auto alter = commands[i].ast();
        auto condition = getPartitionAndPredicateExpressionForMutationCommand(alter.get(), commands[i].partition_ids, storage, context);
        if (!condition)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A DELETE mutation command has no condition");
        if (!seen_conditions.emplace(condition->getTreeHash(/*ignore_aliases=*/ true)).second)
            continue;

        multi_if->arguments->children.push_back(makeASTFunction("not", makeASTFunction("isZeroOrNull", std::move(condition))));
        multi_if->arguments->children.push_back(make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1)));
    }
    multi_if->arguments->children.push_back(make_intrusive<ASTLiteral>(static_cast<UInt64>(0)));

    auto command_indices = makeASTFunction("array", std::move(multi_if));
    auto existing_rows = makeASTFunction("array", make_intrusive<ASTIdentifier>(RowExistsColumn::name));
    return makeASTFunction("sumMap", std::move(command_indices), std::move(existing_rows));
}

enum class QueryAffectedResult : uint8_t
{
    Count,
    DeletedRowsByCommands,
};

/// Builds the query that reads the rows of the storage matched by any of the commands. It selects their number,
/// or the rows deleted by each command if asked for.
QueryTreeNodePtr prepareQueryAffectedQueryTree(
    const std::vector<MutationCommand> & commands,
    const StoragePtr & storage,
    ContextPtr context,
    QueryAffectedResult result = QueryAffectedResult::Count)
{
    auto ast = prepareQueryAffectedAST(commands, storage, context);
    if (result == QueryAffectedResult::DeletedRowsByCommands)
        ast->as<ASTSelectQuery &>().select()->children = {makeDeletedRowsByCommandsExpression(commands, storage, context)};
    auto query_tree = buildQueryTree(ast, context);

    auto & query_node = query_tree->as<QueryNode &>();
    query_node.getJoinTreeNode() = std::make_shared<TableNode>(storage, context);

    QueryTreePassManager query_tree_pass_manager(context);
    /// Mutation commands are stored SQL: read table names in them as written.
    addQueryTreePasses(
        query_tree_pass_manager,
        /*only_analyze=*/ false,
        /*positional_arguments_already_resolved=*/ false,
        /*replaced_storage=*/ nullptr,
        /*view_source_in_subqueries=*/ false,
        /*allow_compound_table_identifier_qualification=*/ false);
    query_tree_pass_manager.run(query_tree);

    return query_tree;
}

bool hasRowMaskUnionHeadroom(size_t source_key_bytes)
{
    /// A `UInt16` Set allocates 64 KiB of fixed hash-table cells in `setHeader`, even for one key.
    /// Account for that setup before constructing an optional union. Check layout-specific
    /// growth again after setHeader, before materializing literal elements or inserting keys.
    const auto available = getCurrentQueryAvailableMemoryForAllocation();
    return !available || std::max(source_key_bytes, size_t{1} << 16) <= *available / 8;
}

bool canUniteRowMaskPrecheckSets(const std::vector<MutationCommand> & commands)
{
    if (commands.size() < 2)
        return false;

    for (const auto & command : commands)
    {
        if (command.type != MutationCommand::UPDATE || command.mutation_version != commands.front().mutation_version)
            return false;
        const auto alter = command.ast();
        if (!alter || !alter->predicate || alter->partition || alter->partitions || !alter->update_assignments
            || alter->update_assignments->children.size() != 1)
            return false;
        const auto * assignment = alter->update_assignments->children.front()->as<ASTAssignment>();
        if (!assignment || !isLightweightDeleteAssignment(*assignment))
            return false;
    }
    return true;
}

bool tryUniteRowMaskPrecheckSets(
    QueryPlan & plan,
    const QueryTreeNodePtr & query_tree,
    const PlannerContext & planner_context,
    const MergeTreeData::DataPartPtr & source_part,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context,
    size_t max_input_rows,
    size_t max_input_bytes)
{
    if (!max_input_rows || !max_input_bytes)
        return false;

    const auto & query_settings = context->getSettingsRef();
    const ExpressionActionsSettings actions_settings(context);
    /// The private union `Set` has no storage ID and cannot be serialized in a distributed plan.
    if (query_settings[Setting::make_distributed_plan])
        return false;
    /// Preserve the original per-`Set` and temporary-column limit semantics.
    if (query_settings[Setting::max_rows_in_set] || query_settings[Setting::max_bytes_in_set]
        || actions_settings.max_temporary_columns || actions_settings.max_temporary_non_const_columns)
        return false;

    constexpr size_t max_actions = 8192;
    constexpr size_t max_nodes = 65536;
    constexpr size_t max_header_columns = 65536;
    constexpr size_t max_key_columns = 4;
    constexpr size_t max_key_bytes = 32;
    using Node = ActionsDAG::Node;
    using ActionType = ActionsDAG::ActionType;

    const auto & query_node = query_tree->as<QueryNode &>();
    const auto * table_data = planner_context.getTableExpressionDataOrNull(query_node.getJoinTreeNode());
    if (!table_data || !query_node.getWhere())
        return false;
    const auto filter_name = calculateActionNodeName(query_node.getWhere(), planner_context);
    FilterStep * filter = nullptr;
    size_t actions = 0;
    for (auto * node = plan.getRootNode(); node; node = node->children.empty() ? nullptr : node->children.front())
    {
        if (++actions > max_actions || node->children.size() > 1)
            return false;
        if (auto * candidate = typeid_cast<FilterStep *>(node->step.get());
            candidate && candidate->getStepDescription() == "WHERE" && candidate->getFilterColumnName() == filter_name)
        {
            if (filter)
                return false;
            filter = candidate;
        }
    }
    if (!filter || filter->getInputHeaders().size() != 1)
        return false;

    const auto & dag = filter->getExpression();
    const auto & input_header = *filter->getInputHeaders().front();
    if (dag.getNodes().size() > max_nodes || input_header.columns() > max_header_columns
        || dag.getOutputs().size() > max_header_columns - input_header.columns()
        || dag.hasArrayJoin() || dag.hasCorrelatedColumns() || dag.hasNonDeterministic()
        || dag.hasNonDeterministicOrStatefulFunctions())
        return false;
    const auto is_function = [](const Node * node, std::string_view name, size_t arguments)
    {
        return node->type == ActionType::FUNCTION && node->function_base
            && node->function_base->getName() == name && node->children.size() == arguments;
    };

    const Node * condition = nullptr;
    UnorderedSetWithMemoryTracking<const Node *> covered;
    VectorWithMemoryTracking<const Node *> pending;
    for (const auto * output : dag.getOutputs())
    {
        pending.push_back(output);
        if (output->result_name == filter_name)
        {
            if (condition || !output->result_type->equals(*RowExistsColumn::type))
                return false;
            condition = output->getWithoutAlias();
        }
        else
        {
            const auto * value = output->getWithoutAlias();
            if (value->type != ActionType::INPUT || !output->result_type->equals(*value->result_type))
                return false;
        }
    }
    if (!condition || !is_function(condition, "or", condition->children.size()) || condition->children.size() < 2)
        return false;

    size_t inspected_edges = pending.size();
    while (!pending.empty())
    {
        const auto * node = pending.back();
        pending.pop_back();
        if (!covered.insert(node).second)
            continue;
        if (node->children.size() > max_nodes - inspected_edges)
            return false;
        inspected_edges += node->children.size();
        pending.insert(pending.end(), node->children.begin(), node->children.end());
    }
    /// Removing unrelated executable nodes could hide an original expression failure.
    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionType::INPUT && !covered.contains(&node))
            return false;
    }

    size_t input_rows = 0;
    size_t key_bytes = 0;
    ActionsDAG::NodeRawConstPtrs keys;
    const Node * first_in = nullptr;
    const Node * first_tuple = nullptr;
    VectorWithMemoryTracking<const FutureSetFromTuple *> literal_sets;
    pending.push_back(condition);
    inspected_edges = 1;
    while (!pending.empty())
    {
        const auto * node = pending.back()->getWithoutAlias();
        pending.pop_back();
        if (is_function(node, "or", node->children.size()) && node->children.size() >= 2)
        {
            if (!node->result_type->equals(*RowExistsColumn::type) || node->children.size() > max_nodes - inspected_edges)
                return false;
            inspected_edges += node->children.size();
            pending.insert(pending.end(), node->children.begin(), node->children.end());
            continue;
        }
        if (!is_function(node, "in", 2) || !node->result_type->equals(*RowExistsColumn::type))
            return false;

        const auto * lhs = node->children[0]->getWithoutAlias();
        const Node * tuple = nullptr;
        ActionsDAG::NodeRawConstPtrs current_keys;
        if (is_function(lhs, "tuple", lhs->children.size()))
        {
            tuple = lhs;
            current_keys = lhs->children;
        }
        else
            current_keys.push_back(lhs);
        if (current_keys.empty() || current_keys.size() > max_key_columns)
            return false;
        size_t current_key_bytes = 0;
        for (auto *& key : current_keys)
        {
            key = key->getWithoutAlias();
            if (key->type != ActionType::INPUT || !WhichDataType(key->result_type).isInteger())
                return false;
            const auto * physical_name = table_data->getColumnNameOrNull(key->result_name);
            if (!physical_name || *physical_name == RowExistsColumn::name || table_data->hasAliasColumn(*physical_name))
                return false;
            const auto physical = source_part->getColumns().tryGetByName(*physical_name);
            const auto metadata_column = metadata_snapshot->getColumns().tryGetPhysical(*physical_name);
            if (!physical || !metadata_column || !physical->type->equals(*key->result_type)
                || !metadata_column->type->equals(*key->result_type))
                return false;
            current_key_bytes += key->result_type->getSizeOfValueInMemory();
        }
        if (current_key_bytes > max_key_bytes)
            return false;

        const auto * rhs = node->children[1]->getWithoutAlias();
        const auto * set_column = rhs->column ? typeid_cast<const ColumnSet *>(&rhs->column->getDataColumn()) : nullptr;
        if (rhs->type != ActionType::COLUMN || !WhichDataType(rhs->result_type).isSet() || !set_column)
            return false;
        const auto future = set_column->getData();
        const auto * literal = dynamic_cast<const FutureSetFromTuple *>(future.get());
        const auto set = literal ? literal->get() : nullptr;
        if (!set || future->isMutableDuringQuery() || !set->isCreated() || set->isTruncated()
            || set->getTotalRowCount() == 0 || set->getSpillScope()
            || set->getDataTypes().size() != current_keys.size() || set->getElementsTypes().size() != current_keys.size())
            return false;
        for (size_t i = 0; i < current_keys.size(); ++i)
        {
            if (!current_keys[i]->result_type->equals(*set->getDataTypes()[i])
                || !current_keys[i]->result_type->equals(*set->getElementsTypes()[i]))
                return false;
        }
        if (first_in)
        {
            if (keys.size() != current_keys.size() || bool(first_tuple) != bool(tuple))
                return false;
            for (size_t i = 0; i < keys.size(); ++i)
            {
                if (keys[i]->result_name != current_keys[i]->result_name
                    || !keys[i]->result_type->equals(*current_keys[i]->result_type))
                    return false;
            }
        }
        else
        {
            keys = std::move(current_keys);
            key_bytes = current_key_bytes;
            first_in = node;
            first_tuple = tuple;
        }
        const auto rows = literal->getInputRowCount();
        if (rows > max_input_rows - input_rows)
            return false;
        input_rows += rows;
        if (input_rows > max_input_bytes / key_bytes)
            return false;
        literal_sets.push_back(literal);
    }
    const auto index_limit = query_settings[Setting::use_index_for_in_with_subqueries_max_values];
    if (literal_sets.size() < 2 || (index_limit && input_rows > index_limit))
        return false;
    if (!hasRowMaskUnionHeadroom(input_rows * key_bytes))
        return false;

    ActionsDAG united;
    UnorderedMapWithMemoryTracking<std::string_view, const Node *> inputs;
    UnorderedSetWithMemoryTracking<std::string_view> names;
    for (const auto & node : dag.getNodes())
        names.insert(node.result_name);
    for (const auto & column : input_header)
    {
        const auto * input = &united.addInput(column);
        if (!inputs.emplace(column.name, input).second)
            return false;
        names.insert(column.name);
    }
    ColumnsWithTypeAndName set_header;
    ActionsDAG::NodeRawConstPtrs united_keys;
    for (const auto * key : keys)
    {
        const auto it = inputs.find(key->result_name);
        if (it == inputs.end() || !it->second->result_type->equals(*key->result_type))
            return false;
        united_keys.push_back(it->second);
        set_header.emplace_back(key->result_type->createColumn(), key->result_type, key->result_name);
    }
    for (const auto * output : dag.getOutputs())
    {
        if (output->result_name == filter_name)
            continue;
        const auto * value = output->getWithoutAlias();
        const auto it = inputs.find(value->result_name);
        if (it == inputs.end() || !it->second->result_type->equals(*value->result_type))
            return false;
    }

    /// Every admission check precedes materializing the original literal `Set` elements.
    auto union_set = std::make_shared<Set>(
        SizeLimits(max_input_rows, 0, OverflowMode::THROW), 0, literal_sets.front()->get()->transformNullIn());
    union_set->setHeader(set_header);
    if (!union_set->hasRoomForFixedWidthInsert(input_rows, input_rows * key_bytes, true))
        return false;
    union_set->fillSetElements();
    for (const auto * literal : literal_sets)
        union_set->insertFromColumns(literal->getKeyColumns());
    union_set->finishInsert();

    /// Explicit elements preserve normal primary-key and skip-index analysis of the private `Set`.
    const auto uuid = UUIDHelpers::generateV4();
    const FutureSet::Hash hash(UUIDHelpers::getLowBytes(uuid), UUIDHelpers::getHighBytes(uuid));
    auto future = std::make_shared<FutureSetFromStorage>(hash, nullptr, std::move(union_set), std::nullopt, false);
    size_t name_index = 0;
    const auto new_name = [&]()
    {
        String name;
        do
        {
            name = "__row_mask_precheck_union_" + std::to_string(name_index++);
        }
        while (names.contains(name));
        return name;
    };
    const Node * lhs = united_keys.front();
    if (first_tuple)
        lhs = &united.addFunction(first_tuple->function_base, united_keys, new_name());
    const auto & rhs = united.addColumn(ColumnConst::create(ColumnSet::create(1, std::move(future)), 0),
        std::make_shared<DataTypeSet>(), new_name());
    const auto & united_condition = united.addFunction(first_in->function_base, {lhs, &rhs}, filter_name);
    for (const auto * output : dag.getOutputs())
    {
        if (output->result_name == filter_name)
            united.getOutputs().push_back(&united_condition);
        else
        {
            const auto * input = inputs.at(output->getWithoutAlias()->result_name);
            united.getOutputs().push_back(output->result_name == input->result_name
                ? input : &united.addAlias(*input, output->result_name));
        }
    }

    auto original = dag.clone();
    const auto expected_header = original.updateHeader(input_header);
    const auto actual_header = united.updateHeader(input_header);
    if (!blocksHaveEqualStructure(actual_header, expected_header))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "United row-mask precheck changed the filter header");
    for (size_t i = 0; i < actual_header.columns(); ++i)
    {
        const auto * actual = typeid_cast<const ColumnConst *>(actual_header.getByPosition(i).column.get());
        const auto * expected = typeid_cast<const ColumnConst *>(expected_header.getByPosition(i).column.get());
        if (actual && expected && &actual->getDataColumn() != &expected->getDataColumn() && actual->getField() != expected->getField())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "United row-mask precheck changed a constant filter output");
    }
    filter->getExpression() = std::move(united);
    return true;
}

/// Executes the query for the rows affected by the commands and returns its block of one row, or an empty block if the
/// query returns no rows.
Block executeQueryAffected(
    const QueryTreeNodePtr & select_query_tree,
    ContextPtr context,
    const std::function<void(const Progress & value)> & check_operation_is_not_cancelled,
    const std::function<void()> & on_exception,
    const std::function<void(InterpreterSelectQueryAnalyzer &)> & prepare_interpreter = {})
{
    InterpreterSelectQueryAnalyzer interpreter(
        select_query_tree, context, SelectQueryOptions().ignoreLimits().allowCompoundTableIdentifierQualification(false));
    if (prepare_interpreter)
        prepare_interpreter(interpreter);
    BlockIO io = interpreter.execute();

    PullingAsyncPipelineExecutor executor(io.pipeline);
    io.pipeline.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);
    /// It's actually not a progress callback, but a cancellation check.
    io.pipeline.setProgressCallback(check_operation_is_not_cancelled);
    executor.setExceptionCallback(on_exception);
    /// Read progress is reported only by sources, so also poll the check while the pipeline works without reading.
    executor.setCancelCallback(
        [&executor, &check_operation_is_not_cancelled]
        {
            try
            {
                check_operation_is_not_cancelled(Progress{});
            }
            catch (...)
            {
                /// Stop and join the pipeline here: `cancel` rethrows the pipeline's pending exception, which the destructor would log.
                executor.cancel();
                throw;
            }
            return false;
        },
        std::max(UInt64(100), context->getSettingsRef()[Setting::interactive_delay] / 1000));

    Block block;
    while (block.rows() == 0 && executor.pull(block));

    if (block.rows() > 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The query for the rows affected by a mutation returned {} rows, not 1", block.rows());

    Block tmp_block;
    while (executor.pull(tmp_block));

    return block;
}

NameSet getColumnsRequiredToRecalculateTTL(const StorageInMemoryMetadata & metadata)
{
    NameSet res;
    const auto & columns = metadata.getColumns();
    auto add = [&](const TTLDescription & ttl)
    {
        for (const auto & column : ttl.expression_columns)
        {
            /// The expression may read a subcolumn (`t.d`), which is stored as part of its parent column.
            auto column_in_storage = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, column.name);
            const auto & name_in_storage = column_in_storage ? column_in_storage->getNameInStorage() : column.name;
            if (columns.hasPhysical(name_in_storage))
                res.insert(name_in_storage);
        }
    };

    if (metadata.hasRowsTTL())
        add(metadata.getRowsTTL());
    for (const auto & ttl : metadata.getRowsWhereTTLs())
        add(ttl);
    for (const auto & ttl : metadata.getGroupByTTLs())
        add(ttl);
    for (const auto & [name, ttl] : metadata.getColumnTTLs())
        add(ttl);
    for (const auto & ttl : metadata.getMoveTTLs())
        add(ttl);
    for (const auto & ttl : metadata.getRecompressionTTLs())
        add(ttl);

    return res;
}

}

ColumnDependencies getAllColumnDependencies(
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & updated_columns,
    const StorageInMemoryMetadata::HasDependencyCallback & has_dependency)
{
    NameSet new_updated_columns = updated_columns;
    ColumnDependencies dependencies;

    while (!new_updated_columns.empty())
    {
        auto new_dependencies = metadata_snapshot->getColumnDependencies(new_updated_columns, true, has_dependency);
        new_updated_columns.clear();
        for (const auto & dependency : new_dependencies)
        {
            if (!dependencies.contains(dependency))
            {
                dependencies.insert(dependency);
                if (!dependency.isReadOnly())
                    new_updated_columns.insert(dependency.column_name);
            }
        }
    }

    return dependencies;
}


IsStorageTouched isStorageTouchedByMutations(
    MergeTreeData::DataPartPtr source_part,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const StorageMetadataPtr & metadata_snapshot,
    const std::vector<MutationCommand> & commands,
    ContextPtr context,
    std::function<void(const Progress & value)> check_operation_is_not_cancelled,
    std::function<void()> on_exception,
    bool unite_row_mask_sets,
    size_t max_row_mask_set_union_source_rows,
    size_t max_row_mask_set_union_source_key_bytes)
{
    static constexpr IsStorageTouched no_rows = {.any_rows_affected = false, .all_rows_affected = false};
    static constexpr IsStorageTouched all_rows = {.any_rows_affected = true, .all_rows_affected = true};
    static constexpr IsStorageTouched some_rows = {.any_rows_affected = true, .all_rows_affected = false};

    if (commands.empty())
        return no_rows;

    auto storage_from_part = std::make_shared<StorageFromMergeTreeDataPart>(source_part, mutations_snapshot);
    bool all_commands_can_be_skipped = true;

    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::APPLY_DELETED_MASK)
        {
            if (storage_from_part->hasLightweightDeletedMask())
            {
                /// The precise number of rows is unknown.
                ProfileEvents::increment(ProfileEvents::MutationAffectedRowsUpperBound, source_part->rows_count);
                return some_rows;
            }
        }
        else
        {
            auto alter = command.ast();
            if (!alter || !alter->predicate) /// The command touches all rows.
            {
                ProfileEvents::increment(ProfileEvents::MutationAffectedRowsUpperBound, source_part->rows_count);
                return all_rows;
            }

            /// The partitions of a scoped command were resolved when the mutation entry was created or
            /// loaded; reading them here keeps this answer consistent with the filter the command is
            /// executed with, and evaluates no user SQL.
            if (command.partition_ids)
            {
                if (command.partition_ids->contains(source_part->info.getPartitionId()))
                    all_commands_can_be_skipped = false;
            }
            else if (alter->partition)
            {
                const String partition_id = storage_from_part->getPartitionIDFromQuery(ASTPtr(alter->partition), context);
                if (partition_id == source_part->info.getPartitionId())
                    all_commands_can_be_skipped = false;
            }
            else if (alter->partitions)
            {
                for (const auto & partition_ast : alter->partitions->children)
                {
                    const String partition_id = storage_from_part->getPartitionIDFromQuery(partition_ast, context);
                    if (partition_id == source_part->info.getPartitionId())
                    {
                        all_commands_can_be_skipped = false;
                        break;
                    }
                }
            }
            else
            {
                all_commands_can_be_skipped = false;
            }
        }
    }

    if (all_commands_can_be_skipped)
        return no_rows;

    auto select_query_tree = prepareQueryAffectedQueryTree(commands, storage_from_part, context);
    bool united_precheck = false;
    const Block block = executeQueryAffected(
        select_query_tree, context, check_operation_is_not_cancelled, on_exception,
        [&](InterpreterSelectQueryAnalyzer & interpreter)
        {
            if (unite_row_mask_sets && canUniteRowMaskPrecheckSets(commands))
            {
                auto & plan = interpreter.getQueryPlan();
                united_precheck = tryUniteRowMaskPrecheckSets(
                    plan, select_query_tree, *interpreter.getPlanner().getPlannerContext(), source_part, metadata_snapshot, context,
                    max_row_mask_set_union_source_rows, max_row_mask_set_union_source_key_bytes);
            }
        });
    if (united_precheck)
    {
        ProfileEvents::increment(ProfileEvents::RowMaskTypedSetUnionPrechecks);
        LOG_TRACE(getLogger("MutationsInterpreter"), "United typed row-mask precheck Sets for part {} (commands {})",
            source_part->name, commands.size());
    }
    if (!block.rows())
        return no_rows;

    auto count = (*block.getByName("count()").column)[0].safeGet<UInt64>();
    ProfileEvents::increment(ProfileEvents::MutationAffectedRowsUpperBound, count);

    IsStorageTouched result;
    result.any_rows_affected = (count != 0);
    result.all_rows_affected = (count == source_part->rows_count);
    return result;
}

/// Counts the rows deleted by each command without reading the part, for a part whose existing rows are all
/// deleted. This is possible for one command, or when the conditions up to the first true one are literals. Returns nothing
/// otherwise. The conditions are not evaluated.
static std::optional<VectorWithMemoryTracking<UInt64>> tryCountDeletedRowsWithoutReadingPart(UInt64 rows_count, const std::vector<MutationCommand> & commands)
{
    chassert(std::ranges::all_of(commands, [](const auto & command) { return command.type == MutationCommand::DELETE; }), "Only DELETE commands can be counted");

    VectorWithMemoryTracking<UInt64> deleted_rows_by_command(commands.size(), 0);
    if (commands.empty())
        return deleted_rows_by_command;

    if (commands.size() == 1)
    {
        deleted_rows_by_command[0] = rows_count;
        return deleted_rows_by_command;
    }

    /// The first true literal, e.g. `WHERE 1`, deletes all rows, and the commands after it delete none, whatever their conditions are.
    /// Only literals are looked at, so that counting cannot fail the mutation.
    std::optional<size_t> first_deleting_command;
    for (size_t i = 0; i < commands.size() && !first_deleting_command; ++i)
    {
        const auto alter = commands[i].ast();
        const auto * literal = (alter->partition || alter->partitions) ? nullptr : typeid_cast<const ASTLiteral *>(alter->predicate);
        if (!literal)
            return std::nullopt;

        /// A literal condition is an integer, a boolean, NULL or a floating-point number: with any other type the mutation fails
        /// before it gets here. A row is deleted unless the condition is zero or NULL, so NULL deletes no rows and NaN deletes all.
        const Field & value = literal->value;
        switch (value.getType())
        {
            case Field::Types::Null: break;
            case Field::Types::UInt64: if (value.safeGet<UInt64>() != 0) first_deleting_command = i; break;
            case Field::Types::Int64: if (value.safeGet<Int64>() != 0) first_deleting_command = i; break;
            case Field::Types::Float64: if (value.safeGet<Float64>() != 0) first_deleting_command = i; break;
            case Field::Types::Bool: if (value.safeGet<bool>()) first_deleting_command = i; break;
            default: return std::nullopt;
        }
    }

    if (first_deleting_command)
        deleted_rows_by_command[*first_deleting_command] = rows_count;
    return deleted_rows_by_command;
}

/// Counts the rows deleted by each command by reading the part with one more query. Rows already deleted by a lightweight
/// delete are not counted. Returns nothing if the rows cannot be counted.
static std::optional<VectorWithMemoryTracking<UInt64>> tryCountDeletedRowsByReadingPart(
    MergeTreeData::DataPartPtr source_part,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const std::vector<MutationCommand> & commands,
    ContextPtr context,
    const std::function<void(const Progress & value)> & check_operation_is_not_cancelled)
{
    chassert(std::ranges::all_of(commands, [](const auto & command) { return command.type == MutationCommand::DELETE; }), "Only DELETE commands can be counted");

    /// The query evaluates the conditions again, after the check that all rows of the part are deleted. A nondeterministic
    /// condition, e.g. with `rand` or a subquery, may match other rows each time, so the counts could disagree with the rows
    /// that are deleted.
    for (const auto & command : commands)
    {
        const auto nondeterministic = findFirstNonDeterministicFunction(command, context);
        if (nondeterministic.nondeterministic_function_name || nondeterministic.subquery)
            return std::nullopt;
    }

    VectorWithMemoryTracking<UInt64> deleted_rows_by_command(commands.size(), 0);

    auto storage_from_part = std::make_shared<StorageFromMergeTreeDataPart>(source_part, mutations_snapshot);
    auto select_query_tree
        = prepareQueryAffectedQueryTree(commands, storage_from_part, context, QueryAffectedResult::DeletedRowsByCommands);
    Block block;
    try
    {
        /// Nothing is done on an exception: a failure of the count must not cancel the mutation.
        block = executeQueryAffected(select_query_tree, context, check_operation_is_not_cancelled, /*on_exception=*/ [] {});
    }
    catch (...)
    {
        /// A condition can throw for a row that another command deletes anyway, and the caller evaluates no condition
        /// if the rows are not counted. The same holds for any other failure of the count, e.g. a memory limit or
        /// a read error. A cancelled operation and a logical error are still thrown.
        check_operation_is_not_cancelled(Progress{});
        if (getCurrentExceptionCode() == ErrorCodes::LOGICAL_ERROR)
            throw;

        tryLogCurrentException(
            getLogger("MutationsInterpreter"),
            fmt::format("Cannot count the rows deleted from part {} by each mutation command, they are not counted", source_part->name),
            LogsLevel::warning);
        return std::nullopt;
    }

    if (!block.rows())
        return deleted_rows_by_command;

    const auto deleted_rows_map = (*block.getByPosition(0).column)[0].safeGet<Tuple>();
    const auto & command_indices = deleted_rows_map[0].safeGet<Array>();
    const auto & deleted_rows = deleted_rows_map[1].safeGet<Array>();
    for (size_t i = 0; i < command_indices.size(); ++i)
    {
        const auto command_index = command_indices[i].safeGet<UInt64>();
        if (command_index == 0 || command_index > commands.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected index {} of a DELETE command, there are {} commands", command_index, commands.size());
        deleted_rows_by_command[command_index - 1] = deleted_rows[i].safeGet<UInt64>();
    }
    return deleted_rows_by_command;
}

std::optional<VectorWithMemoryTracking<UInt64>> tryCountDeletedRowsOfFullyDeletedPart(
    MergeTreeData::DataPartPtr source_part,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const AlterConversions & alter_conversions,
    const std::vector<MutationCommand> & commands,
    ContextPtr context,
    const std::function<void(const Progress & value)> & check_operation_is_not_cancelled)
{
    /// With a lightweight delete, the row count of the part includes the rows that are already deleted, so the part has to be read.
    const bool has_lightweight_delete = source_part->hasLightweightDelete() || alter_conversions.hasLightweightDelete();
    if (!has_lightweight_delete)
    {
        if (auto deleted_rows_by_command = tryCountDeletedRowsWithoutReadingPart(source_part->rows_count, commands))
            return deleted_rows_by_command;
    }

    return tryCountDeletedRowsByReadingPart(source_part, mutations_snapshot, commands, context, check_operation_is_not_cancelled);
}

ASTPtr getPartitionAndPredicateExpressionForMutationCommand(
    const ASTAlterCommand * alter,
    const std::optional<NameSet> & resolved_partition_ids,
    const StoragePtr & storage,
    ContextPtr context
)
{
    ASTPtr partition_predicate_as_ast_func;

    /// The partitions of a command scoped with `IN PARTITION` are resolved exactly once, when the
    /// mutation entry is created or loaded (`MergeTreeData::resolvePartitionIdsOfScopedCommands`), and
    /// they are the source of truth here. A partition expression is arbitrary user SQL, so evaluating it
    /// again would let the rows the mutation touches drift from the ones the pending on-the-fly reads
    /// have already been answering from, and the expression may even contain a subquery over the table
    /// that is being read. The expression is evaluated below only for an entry left unresolved.
    if (resolved_partition_ids)
    {
        /// Ordered, so that the built filter does not depend on the iteration order of the set.
        const std::set<String> partition_ids(resolved_partition_ids->begin(), resolved_partition_ids->end());

        if (partition_ids.empty())
        {
            /// Unreachable, as `isCommandScopedToPartitions` requires at least one partition; an engaged
            /// but empty set matches no partition here, as it does in the other consumers of the ids.
            partition_predicate_as_ast_func = make_intrusive<ASTLiteral>(Field(UInt8(0)));
        }
        else if (partition_ids.size() == 1)
        {
            partition_predicate_as_ast_func = makeASTOperator("equals",
                        make_intrusive<ASTIdentifier>("_partition_id"),
                        make_intrusive<ASTLiteral>(*partition_ids.begin())
            );
        }
        else
        {
            auto func = makeASTFunction("in");
            func->arguments->children.push_back(make_intrusive<ASTIdentifier>("_partition_id"));
            auto tuple_func = makeASTFunction("tuple");
            for (const auto & partition_id : partition_ids)
                tuple_func->arguments->children.push_back(make_intrusive<ASTLiteral>(partition_id));
            func->arguments->children.push_back(std::move(tuple_func));
            partition_predicate_as_ast_func = std::move(func);
        }
    }
    else if (alter && alter->partitions)
    {
        auto resolved_storage = resolveStorageProxyLoading(storage);
        auto storage_merge_tree = castStorage<MergeTreeData>(resolved_storage, DeferredTable::Load);
        auto storage_from_merge_tree_data_part = std::dynamic_pointer_cast<StorageFromMergeTreeDataPart>(resolved_storage);

        auto func = makeASTFunction("in");
        func->arguments->children.push_back(make_intrusive<ASTIdentifier>("_partition_id"));
        auto tuple_func = makeASTFunction("tuple");
        for (const auto & partition_ast : alter->partitions->children)
        {
            String partition_id;
            if (storage_merge_tree)
                partition_id = storage_merge_tree->getPartitionIDFromQuery(partition_ast, context);
            else if (storage_from_merge_tree_data_part)
                partition_id = storage_from_merge_tree_data_part->getPartitionIDFromQuery(partition_ast, context);
            else
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ALTER UPDATE/DELETE ... IN PARTITION is not supported for non-MergeTree tables");
            tuple_func->arguments->children.push_back(make_intrusive<ASTLiteral>(partition_id));
        }
        func->arguments->children.push_back(std::move(tuple_func));
        partition_predicate_as_ast_func = std::move(func);
    }
    else if (alter && alter->partition)
    {
        String partition_id;

        auto resolved_storage = resolveStorageProxyLoading(storage);
        auto storage_merge_tree = castStorage<MergeTreeData>(resolved_storage, DeferredTable::Load);
        auto storage_from_merge_tree_data_part = std::dynamic_pointer_cast<StorageFromMergeTreeDataPart>(resolved_storage);
        if (storage_merge_tree)
            partition_id = storage_merge_tree->getPartitionIDFromQuery(ASTPtr(alter->partition), context);
        else if (storage_from_merge_tree_data_part)
            partition_id = storage_from_merge_tree_data_part->getPartitionIDFromQuery(ASTPtr(alter->partition), context);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ALTER UPDATE/DELETE ... IN PARTITION is not supported for non-MergeTree tables");

        partition_predicate_as_ast_func = makeASTOperator("equals",
                    make_intrusive<ASTIdentifier>("_partition_id"),
                    make_intrusive<ASTLiteral>(partition_id)
        );
    }

    IAST * predicate = alter ? alter->predicate : nullptr;
    if (!predicate)
        return partition_predicate_as_ast_func;

    /// The predicate was re-parsed from the serialized mutation command, so its set operations
    /// (UNION/INTERSECT/EXCEPT) are not normalized yet. Normalize them as `executeQuery` does.
    ASTPtr predicate_ast(predicate);
    normalizeSetOperations(predicate_ast, context);

    if (alter->partition || alter->partitions)
        return makeASTOperator("and", std::move(predicate_ast), std::move(partition_predicate_as_ast_func));
    return predicate_ast;
}

/// A mutation reads and rewrites parts, so it needs the real storage rather than the proxy a lazily
/// loaded table is reached through.
MutationsInterpreter::Source::Source(StoragePtr storage_) : storage(resolveStorageProxyLoading(storage_))
{
}

MutationsInterpreter::Source::Source(
    MergeTreeData & storage_,
    MergeTreeData::DataPartPtr source_part_,
    AlterConversionsPtr alter_conversions_)
    : data(&storage_)
    , part(std::move(source_part_))
    , alter_conversions(std::move(alter_conversions_))
{
}

StorageSnapshotPtr MutationsInterpreter::Source::getStorageSnapshot(const StorageMetadataPtr & snapshot_, const ContextPtr & context_, bool with_data) const
{
    if (const auto * merge_tree = getMergeTreeData())
    {
        return with_data
            ? merge_tree->getStorageSnapshot(snapshot_, context_)
            : merge_tree->getStorageSnapshotWithoutData(snapshot_, context_);
    }

    chassert(storage);
    return with_data
        ? storage->getStorageSnapshot(snapshot_, context_)
        : storage->getStorageSnapshotWithoutData(snapshot_, context_);
}

StoragePtr MutationsInterpreter::Source::getStorage() const
{
    if (data)
        return data->shared_from_this();

    return storage;
}

const MergeTreeData * MutationsInterpreter::Source::getMergeTreeData() const
{
    if (data)
        return data;

    return castStorage<MergeTreeData>(storage, DeferredTable::Load).get();
}

MergeTreeData::DataPartPtr MutationsInterpreter::Source::getMergeTreeDataPart() const
{
    return part;
}

bool MutationsInterpreter::Source::isMutatingDataPart() const
{
    return part != nullptr;
}

bool MutationsInterpreter::Source::supportsLightweightDelete() const
{
    if (part)
        return part->supportLightweightDeleteMutate();

    return storage->supportsLightweightDelete();
}

bool MutationsInterpreter::Source::materializeTTLRecalculateOnly() const
{
    return data && (*data->getSettings())[MergeTreeSetting::materialize_ttl_recalculate_only];
}

bool MutationsInterpreter::Source::hasSecondaryIndex(const String & name, StorageMetadataPtr metadata) const
{
    return part && part->hasSecondaryIndex(name, metadata);
}

bool MutationsInterpreter::Source::hasProjection(const String & name) const
{
    return part && part->hasProjection(name);
}

bool MutationsInterpreter::Source::hasBrokenProjection(const String & name) const
{
    return part && part->hasBrokenProjection(name);
}

bool MutationsInterpreter::Source::hasUnloadedProjection(const String & name) const
{
    return part && part->hasUnloadedProjection(name);
}

bool MutationsInterpreter::Source::isCompactPart() const
{
    return part && part->getType() == MergeTreeDataPartType::Compact;
}

static Names getAvailableColumnsWithVirtuals(StorageMetadataPtr metadata_snapshot)
{
    auto all_columns = metadata_snapshot->columns.getNamesOfPhysical();
    const auto & virtuals = metadata_snapshot->virtuals;
    for (const auto & column : virtuals)
        all_columns.push_back(column.name);
    return all_columns;
}

MutationsInterpreter::MutationsInterpreter(
    StoragePtr storage_,
    StorageMetadataPtr metadata_snapshot_,
    MutationCommands commands_,
    ContextPtr context_,
    Settings settings_)
    : MutationsInterpreter(
        storage_, metadata_snapshot_, std::move(commands_),
        getAvailableColumnsWithVirtuals(metadata_snapshot_),
        std::move(context_), std::move(settings_))
{
}

MutationsInterpreter::MutationsInterpreter(
    StoragePtr storage_,
    StorageMetadataPtr metadata_snapshot_,
    MutationCommands commands_,
    Names available_columns_,
    ContextPtr context_,
    Settings settings_)
    : MutationsInterpreter(
        Source(storage_),
        metadata_snapshot_, std::move(commands_),
        std::move(available_columns_),
        std::move(context_), std::move(settings_))
{
    if (settings.can_execute && !settings.return_mutated_rows && castStorage<MergeTreeData>(source.getStorage(), DeferredTable::Load))
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot execute mutation for {}. Mutation should be applied to every part separately.",
            source.getStorage()->getName());
    }

    prepare(!settings.can_execute);
}

MutationsInterpreter::MutationsInterpreter(
    MergeTreeData & storage_,
    MergeTreeData::DataPartPtr source_part_,
    AlterConversionsPtr alter_conversions_,
    StorageMetadataPtr metadata_snapshot_,
    MutationCommands commands_,
    Names available_columns_,
    ContextPtr context_,
    Settings settings_)
    : MutationsInterpreter(
        Source(storage_, source_part_, std::move(alter_conversions_)),
        std::move(metadata_snapshot_), std::move(commands_),
        std::move(available_columns_), std::move(context_), std::move(settings_))
{
    if (settings.max_threads != 1)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Mutation interpreter for single part must use 1 thread, got: {}", settings.max_threads);
    }

    const auto & part_columns = source_part_->getColumnsDescription();
    auto persistent_virtuals = metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader).getNamesAndTypesList();
    NameSet available_columns_set(available_columns.begin(), available_columns.end());

    /// `CLEAR COLUMN` of `_block_number` / `_block_offset` removes both of them from the part, so a rewrite of the part must not keep their stored values.
    const bool clears_block_columns = std::ranges::any_of(commands, [&](const MutationCommand & command) { return command.isClearOfBlockColumns(*metadata_snapshot); });

    for (const auto & column : persistent_virtuals)
    {
        if (clears_block_columns && (column.name == BlockNumberColumn::name || column.name == BlockOffsetColumn::name))
            continue;

        if (part_columns.has(column.name) && !available_columns_set.contains(column.name))
            available_columns.push_back(column.name);
    }

    prepare(!settings.can_execute);
}

MutationsInterpreter::MutationsInterpreter(
    Source source_,
    StorageMetadataPtr metadata_snapshot_,
    MutationCommands commands_,
    Names available_columns_,
    ContextPtr context_,
    Settings settings_)
    : source(std::move(source_))
    , metadata_snapshot(metadata_snapshot_)
    , commands(std::move(commands_))
    , available_columns(std::move(available_columns_))
    , settings(std::move(settings_))
    , select_limits(SelectQueryOptions().analyze(!settings.can_execute).ignoreLimits())
    , logger(getLogger("MutationsInterpreter(" + source.getStorage()->getStorageID().getFullTableName() + ")"))
{
    auto new_context = Context::createCopy(context_);

    /// Mutation source reads build a synthetic `SELECT` without a table expression,
    /// so parallel replicas must not be used for them.
    new_context->setSetting("enable_parallel_replicas", Field(0));
    /// Mutation commands are stored SQL: read table names in them as written.
    new_context->setAllowCompoundTableIdentifierQualification(false);
    /// A mutation runs locally, its set subqueries too.
    new_context->setSetting("make_distributed_plan", Field(0));
    /// `JOIN` -> `IN` in a set subquery would make the right side of the join the source of a new set,
    /// which index analysis can build before the subquery materializes the CTEs and builds the sets that
    /// the source reads.
    new_context->setSetting("query_plan_convert_join_to_in", Field(0));

    context = std::move(new_context);
}

static NameSet getKeyColumns(const MutationsInterpreter::Source & source, const StorageMetadataPtr & metadata_snapshot)
{
    const MergeTreeData * merge_tree_data = source.getMergeTreeData();
    if (!merge_tree_data)
        return {};

    NameSet key_columns;

    for (const String & col : metadata_snapshot->getColumnsRequiredForPartitionKey())
        key_columns.insert(col);

    for (const String & col : metadata_snapshot->getColumnsRequiredForSortingKey())
        key_columns.insert(col);
    /// We don't process sample_by_ast separately because it must be among the primary key columns.

    if (!merge_tree_data->merging_params.sign_column.empty())
        key_columns.insert(merge_tree_data->merging_params.sign_column);

    return key_columns;
}

static void validateUpdateColumns(
    const MutationsInterpreter::Source & source,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & updated_columns,
    const std::unordered_map<String, Names> & column_to_affected_materialized,
    const ContextPtr & context)
{
    auto storage_snapshot = source.getStorageSnapshot(metadata_snapshot, context, false);
    NameSet key_columns = getKeyColumns(source, metadata_snapshot);
    NameSet key_storage_columns = source.getMergeTreeData() ? metadata_snapshot->getStorageColumnsRequiredForKeys() : NameSet{};

    const auto & storage_columns = storage_snapshot->metadata->columns;
    const auto & virtual_columns = storage_snapshot->metadata->virtuals;

    /// The sign column may be a subcolumn, so recomputing the column it belongs to changes it as well.
    for (const auto & key_column : key_columns)
    {
        if (auto column = storage_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, key_column))
            key_storage_columns.insert(column->getNameInStorage());
    }
    for (const auto & column_name : updated_columns)
    {
        if (key_columns.contains(column_name))
            throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN, "Cannot UPDATE key column {}", backQuote(column_name));

        if (storage_columns.tryGetColumn(GetColumnsOptions::Materialized, column_name))
            throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN, "Cannot UPDATE materialized column {}", backQuote(column_name));

        auto materialized_it = column_to_affected_materialized.find(column_name);
        if (materialized_it != column_to_affected_materialized.end())
        {
            for (const auto & materialized : materialized_it->second)
            {
                if (key_columns.contains(materialized) || key_storage_columns.contains(materialized))
                {
                    throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN,
                                    "Updated column {} affects MATERIALIZED column {}, which is a key column. "
                                    "Cannot UPDATE it", backQuote(column_name), backQuote(materialized));
                }
            }
        }

        auto ordinary_storage_column = storage_columns.tryGetColumn(GetColumnsOptions::Ordinary, column_name);
        if (!ordinary_storage_column)
        {
            /// Allow to override value of lightweight delete filter virtual column
            if (column_name == RowExistsColumn::name)
            {
                if (!source.supportsLightweightDelete())
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight delete is not supported for table");
            }
            else if (virtual_columns.tryGet(column_name, VirtualsKind::All, VirtualsMaterializationPlace::All))
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Update is not supported for virtual column {} ", backQuote(column_name));
            }
            else
            {
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column {} in table", backQuote(column_name));
            }
        }
        else
        {
            /// Check if we have a subcolumn of this column as a key column.
            for (const auto & key_column : key_columns)
            {
                auto column = storage_columns.getColumnOrSubcolumn(GetColumnsOptions::All, key_column);
                if (column.isSubcolumn() && column_name == column.getNameInStorage())
                    throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN, "Cannot UPDATE column {} because its subcolumn {} is a key column", backQuote(column_name), backQuote(key_column));
            }
        }
    }
}

/// Returns ASTs of updated nested subcolumns, if all of subcolumns were updated.
/// They are used to validate sizes of nested arrays.
/// If some of subcolumns were updated and some weren't,
/// it makes sense to validate only updated columns with their old versions,
/// because their sizes couldn't change, since sizes of all nested subcolumns must be consistent.
static std::optional<std::vector<ASTPtr>> getExpressionsOfUpdatedNestedSubcolumns(
    const String & column_name,
    NameSet affected_materialized,
    const NamesAndTypesList & all_columns,
    const std::unordered_map<String, ASTPtr> & column_to_update_expression)
{
    std::vector<ASTPtr> res;
    auto source_name = Nested::splitName(column_name).first;

    /// Check this nested subcolumn
    for (const auto & column : all_columns)
    {
        auto split = Nested::splitName(column.name);
        if (isArray(column.type) && split.first == source_name && !split.second.empty())
        {
            // Materialized nested columns shall never be part of the update expression
            if (affected_materialized.contains(column.name))
                continue;

            auto it = column_to_update_expression.find(column.name);
            if (it == column_to_update_expression.end())
                return {};

            res.push_back(it->second);
        }
    }

    return res;
}

void MutationsInterpreter::prepare(bool dry_run)
{
    auto component_guard = Coordination::setCurrentComponent("MutationsInterpreter");

    if (is_prepared)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MutationsInterpreter is already prepared. It is a bug.");

    if (commands.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty mutation commands list");

    /// TODO Should we get columns, indices and projections from the part itself? Table metadata may be different
    const ColumnsDescription & columns_desc = metadata_snapshot->getColumns();
    const IndicesDescription & indices_desc = metadata_snapshot->getSecondaryIndices();
    const ProjectionsDescription & projections_desc = metadata_snapshot->getProjections();

    auto storage_snapshot = std::make_shared<StorageSnapshot>(*source.getStorage(), metadata_snapshot);
    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);

    auto all_columns = storage_snapshot->getColumnsByNames(options, available_columns);
    NameSet available_columns_set(available_columns.begin(), available_columns.end());

    NameSet updated_columns;
    /// Columns whose values are changed by materializing patch parts (lightweight
    /// updates). They arrive as READ_COLUMN commands flagged read_for_patch. Skip
    /// indices, projections and statistics that depend on them must be rebuilt,
    /// just like for a classical ALTER UPDATE (see the READ_COLUMN branch below,
    /// which only rebuilds when the column type changes and so misses patches).
    NameSet patch_updated_columns;
    /// Base columns removed by CLEAR COLUMN (DROP_COLUMN with clear). Collected here in the
    /// first command scan so their MATERIALIZED closure can be seeded into dependency analysis
    /// below, before the per-command stage loop runs.
    NameSet clear_column_names;
    bool materialize_ttl_recalculate_only = settings.merge_tree_settings
        ? (*settings.merge_tree_settings)[MergeTreeSetting::materialize_ttl_recalculate_only]
        : source.materializeTTLRecalculateOnly();
    bool has_lightweight_delete_materialization = false;
    bool has_rewrite_parts = false;
    bool has_clear_column = false;

    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::UPDATE || command.type == MutationCommand::DELETE)
            materialize_ttl_recalculate_only = false;

        if (command.type == MutationCommand::APPLY_DELETED_MASK)
            has_lightweight_delete_materialization = true;

        if (command.type == MutationCommand::REWRITE_PARTS)
            has_rewrite_parts = true;

        if (command.type == MutationCommand::DROP_COLUMN && command.clear && !command.isClearOfBlockColumns(*metadata_snapshot))
        {
            has_clear_column = true;
            clear_column_names.insert(command.column_name);
        }

        /// The _row_exists mask is handled by APPLY_DELETED_MASK, not as a data column.
        if (command.type == MutationCommand::READ_COLUMN && command.read_for_patch
            && command.column_name != RowExistsColumn::name)
            patch_updated_columns.insert(command.column_name);

        auto alter = command.ast();
        if (alter && alter->update_assignments)
        {
            for (const auto & child : alter->update_assignments->children)
            {
                const auto & name = child->as<ASTAssignment &>().column_name;
                if (name == RowExistsColumn::name)
                {
                    if (available_columns_set.emplace(name).second)
                        available_columns.push_back(name);
                }

                updated_columns.insert(name);
            }
        }
    }

    MaterializedColumnDependencies materialized_dependencies(columns_desc, context);

    /// Readable MATERIALIZED dependency graph; EPHEMERAL inputs are excluded.
    std::unordered_map<String, Names> column_to_affected_materialized;
    std::unordered_map<String, NameSet> materialized_column_dependencies;
    /// MATERIALIZED columns reading an EPHEMERAL column, with their readable dependencies. They are
    /// skipped by the recompute, so they are checked for staleness after the graph is built.
    std::vector<std::pair<String, const Names *>> ephemeral_reading_materialized;

    const bool need_materialized_analysis =
        !updated_columns.empty() || !patch_updated_columns.empty() || has_clear_column;
    if (need_materialized_analysis)
    {
        for (const auto & column : columns_desc)
        {
            /// Restricted to the columns this task reads, because the recompute stages below can
            /// only write into the block it produces. `AlterConversions` closes the read set of an
            /// on-fly read over the same graph, so a chain hop is never missing from it.
            if (!available_columns_set.contains(column.name))
                continue;

            const auto * materialized = materialized_dependencies.findNode(column.name);
            if (!materialized)
                continue;

            const auto & required_columns = materialized->dependencies;

            if (materialized->reads_ephemeral)
            {
                /// Such a column is never recomputed, so its on-disk value goes stale as soon as
                /// one of its regular inputs changes. Collect it and warn below, once the readable
                /// dependency graph is complete: whether an input changed can only be answered
                /// over the transitive closure, and a hop of the chain may still be unvisited here.
                /// Not on an on-fly read, which builds an interpreter per read task per part and
                /// writes nothing, so the warning is untrue and repeats there.
                if (!settings.apply_on_fly_for_read)
                    ephemeral_reading_materialized.emplace_back(column.name, &required_columns);
                continue;
            }

            for (const auto & dependency : required_columns)
            {
                materialized_column_dependencies[column.name].insert(dependency);
                if (updated_columns.contains(dependency))
                    column_to_affected_materialized[dependency].push_back(column.name);
            }
        }

        /// Close UPDATE dependencies transitively.
        for (auto & [updated_column, affected_list] : column_to_affected_materialized)
        {
            NameSet in_list(affected_list.begin(), affected_list.end());
            bool changed = true;
            while (changed)
            {
                changed = false;
                for (const auto & [mat_column, deps] : materialized_column_dependencies)
                {
                    if (in_list.contains(mat_column))
                        continue;
                    if (std::ranges::any_of(deps, [&](const auto & d) { return in_list.contains(d); }))
                    {
                        affected_list.push_back(mat_column);
                        in_list.insert(mat_column);
                        changed = true;
                    }
                }
            }
        }

        if (!updated_columns.empty())
            validateUpdateColumns(source, metadata_snapshot, updated_columns, column_to_affected_materialized, context);
    }

    /// Return the transitive MATERIALIZED closure of changed columns.
    auto affected_materialized_closure = [&](const NameSet & changed_base_columns) -> NameSet
    {
        NameSet affected;
        NameSet reachable = changed_base_columns;
        bool changed = true;
        while (changed)
        {
            changed = false;
            for (const auto & [mat_column, deps] : materialized_column_dependencies)
            {
                if (reachable.contains(mat_column))
                    continue;
                if (std::ranges::any_of(deps, [&](const auto & d) { return reachable.contains(d); }))
                {
                    affected.insert(mat_column);
                    reachable.insert(mat_column);
                    changed = true;
                }
            }
        }
        return affected;
    };

    /// A MATERIALIZED column reading an EPHEMERAL column cannot be recomputed by a mutation, so if
    /// any of its readable inputs is changed by this mutation — directly, or through another
    /// MATERIALIZED hop that this mutation does recompute — its on-disk value becomes stale.
    if (!ephemeral_reading_materialized.empty())
    {
        NameSet changed_base_columns = updated_columns;
        changed_base_columns.insert(clear_column_names.begin(), clear_column_names.end());
        changed_base_columns.insert(patch_updated_columns.begin(), patch_updated_columns.end());

        NameSet stale_columns = affected_materialized_closure(changed_base_columns);
        stale_columns.insert(changed_base_columns.begin(), changed_base_columns.end());

        for (const auto & [name, readable_dependencies] : ephemeral_reading_materialized)
        {
            if (std::ranges::any_of(*readable_dependencies, [&](const auto & dep) { return stale_columns.contains(dep); }))
                LOG_WARNING(logger,
                    "MATERIALIZED column '{}' depends on both EPHEMERAL and regular "
                    "columns that are being updated or cleared. Its value will NOT be "
                    "recalculated during this mutation — the on-disk value may become "
                    "inconsistent. To fix this, re-INSERT the affected rows.",
                    name);
        }
    }

    /// Emit dependency-ordered recomputation stages.
    auto emit_materialized_recompute_stages = [&](const NameSet & affected_materialized, std::optional<UInt64> mutation_version)
    {
        if (affected_materialized.empty())
            return;

        std::unordered_map<String, size_t> level_of;
        auto level_of_column = [&](const String & name, auto && self) -> size_t
        {
            if (auto it = level_of.find(name); it != level_of.end())
                return it->second;
            size_t lvl = 0;
            if (auto deps_it = materialized_column_dependencies.find(name);
                deps_it != materialized_column_dependencies.end())
                for (const auto & dep : deps_it->second)
                    if (dep != name && affected_materialized.contains(dep))
                        lvl = std::max(lvl, self(dep, self) + 1);
            level_of.emplace(name, lvl);
            return lvl;
        };

        size_t max_level = 0;
        for (const auto & name : affected_materialized)
            max_level = std::max(max_level, level_of_column(name, level_of_column));

        for (size_t current_level = 0; current_level <= max_level; ++current_level)
        {
            stages.emplace_back(context).mutation_version = mutation_version;
            for (const auto & column : columns_desc)
            {
                /// Membership and level first: both sets are already built, while `findNode`
                /// analyses the default. Asking it for every column of the table would undo the
                /// on-demand analysis for any read that recomputes even one MATERIALIZED column.
                if (!affected_materialized.contains(column.name)
                    || level_of_column(column.name, level_of_column) != current_level)
                    continue;

                const auto * materialized = materialized_dependencies.findNode(column.name);
                if (!materialized)
                    continue;

                auto type_literal = make_intrusive<ASTLiteral>(column.type->getName());

                /// The expression comes with subcolumns already replaced by getSubcolumn(),
                /// because otherwise subcolumns are extracted before the source column is
                /// updated and we get old subcolumn values.
                ASTPtr materialized_column = makeASTFunction("_CAST",
                    materialized->expression->clone(),
                    type_literal);

                stages.back().column_to_updated.emplace(column.name, materialized_column);
            }
        }
    };

    StorageInMemoryMetadata::HasDependencyCallback has_dependency =
        [&](const String & name, ColumnDependency::Kind kind)
    {
        if (kind == ColumnDependency::PROJECTION)
            return source.hasProjection(name) || source.hasUnloadedProjection(name);

        if (kind == ColumnDependency::SKIP_INDEX)
            return source.hasSecondaryIndex(name, metadata_snapshot);

        return true;
    };

    /// MATERIALIZED columns transitively derived from patch-updated columns that are not
    /// themselves stored in the patch part. Old patch parts (created before derived chains
    /// were fully materialized, or by an older replica during a rolling upgrade) carry only
    /// the earlier hops, e.g. {src, m1} for src -> m1 -> m2 -> m3. On APPLY PATCHES these
    /// must be recomputed from the patched values so the on-disk chain and any TTL DELETE
    /// WHERE that references them stay correct.
    NameSet patch_affected_materialized;
    if (!patch_updated_columns.empty())
        patch_affected_materialized = affected_materialized_closure(patch_updated_columns);

    /// CLEAR uses only the readable dependency closure.
    NameSet clear_affected_materialized;
    if (!clear_column_names.empty())
        clear_affected_materialized = affected_materialized_closure(clear_column_names);

    /// Recomputed MATERIALIZED columns also invalidate their stored artifacts.
    NameSet all_affected_materialized;
    for (const auto & [source_column, affected_materialized] : column_to_affected_materialized)
        all_affected_materialized.insert(affected_materialized.begin(), affected_materialized.end());
    all_affected_materialized.insert(patch_affected_materialized.begin(), patch_affected_materialized.end());
    all_affected_materialized.insert(clear_affected_materialized.begin(), clear_affected_materialized.end());

    if (settings.recalculate_dependencies_of_updated_columns)
    {
        NameSet columns_for_dependencies = updated_columns;
        columns_for_dependencies.insert(patch_updated_columns.begin(), patch_updated_columns.end());
        columns_for_dependencies.insert(clear_column_names.begin(), clear_column_names.end());
        columns_for_dependencies.insert(all_affected_materialized.begin(), all_affected_materialized.end());
        dependencies = getAllColumnDependencies(metadata_snapshot, columns_for_dependencies, has_dependency);
    }

    bool need_rebuild_indexes = false;
    bool need_rebuild_indexes_for_update_delete = false;
    bool need_rebuild_projections = false;
    std::vector<String> read_columns;

    /// Cleared values are injected before rebuilding their dependencies.
    NameSet cleared_columns_with_dependencies;
    const bool need_recalculate_materialized_for_clear = !clear_affected_materialized.empty();
    if (has_lightweight_delete_materialization || has_rewrite_parts)
    {
        auto & stage = stages.emplace_back(context);
        stage.affects_all_columns = true;

        need_rebuild_indexes = true;
        need_rebuild_projections = true;
    }

    /// For a single command the prefilter checks the same condition, so do not
    /// wrap updated values into 'if (condition, ...)' again.
    bool condition_checked_by_prefilter = false;

    if (settings.return_mutated_rows)
    {
        ASTs all_filters;
        all_filters.reserve(commands.size());

        for (const auto & command : commands)
        {
            using enum MutationCommand::Type;
            if (command.type != UPDATE && command.type != DELETE && command.type != READ_COLUMN)
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Cannot apply command {} while returning mutated rows", command.type);
            }

            auto alter = command.ast();
            if (auto filter = getPartitionAndPredicateExpressionForMutationCommand(alter.get(), command.partition_ids))
                all_filters.push_back(std::move(filter));
        }

        condition_checked_by_prefilter = all_filters.size() == 1;

        ASTPtr filter;
        if (all_filters.size() > 1)
            filter = makeASTForLogicalOr(std::move(all_filters));
        else
            filter = std::move(all_filters.front());

        auto & stage = stages.emplace_back(context);
        stage.filters.push_back(std::move(filter));
    }

    const auto index_mode = source.getMergeTreeData()
        ? (*source.getMergeTreeData()->getSettings())[MergeTreeSetting::alter_column_secondary_index_mode]
        : AlterColumnSecondaryIndexMode::REBUILD;

    /// First, break a sequence of commands into stages.
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::DELETE)
        {
            mutation_kind.set(MutationKind::MUTATE_OTHER);
            addStageIfNeeded(command.mutation_version, true);
            stages.back().affects_all_columns = true;

            if (!settings.return_mutated_rows)
            {
                auto alter = command.ast();
                auto predicate = getPartitionAndPredicateExpressionForMutationCommand(alter.get(), command.partition_ids);
                predicate = makeASTFunction("isZeroOrNull", predicate);
                stages.back().filters.push_back(predicate);

                if (command.command_identifier)
                    stages.back().affected_rows_counting.addDeleteCommand(*command.command_identifier);
            }

            /// ALTER DELETE can change the number of rows in the part, so we need to rebuild indexes and projection
            need_rebuild_projections = true;
            need_rebuild_indexes_for_update_delete = true;
        }
        else if (command.type == MutationCommand::UPDATE)
        {
            mutation_kind.set(MutationKind::MUTATE_OTHER);
            addStageIfNeeded(command.mutation_version, false);

            NameSet affected_materialized;
            auto alter = command.ast();
            auto column_to_update = alter ? getColumnToUpdateExpression(*alter) : std::unordered_map<String, ASTPtr>{};

            if (settings.unite_row_mask_sets)
            {
                const auto it = column_to_update.find(RowExistsColumn::name);
                const auto * value = it == column_to_update.end() ? nullptr : it->second->as<ASTLiteral>();
                const bool clear_mask = alter && alter->predicate && !alter->partition && !alter->partitions
                    && column_to_update.size() == 1 && value && value->value == Field(UInt64(0));
                settings.unite_row_mask_sets &= clear_mask;
            }

            /// The assignment expressions were re-parsed from the serialized mutation command, so their
            /// set operations (UNION/INTERSECT/EXCEPT) are not normalized yet. Normalize them as `executeQuery` does.
            for (auto & [column_name, update_expr] : column_to_update)
                normalizeSetOperations(update_expr, context);

            /// Compute partition+predicate once per command (reusing the same parse); cloned per assignment below.
            /// For a single command with returned mutated rows it is already checked by the prefilter.
            ASTPtr base_condition = condition_checked_by_prefilter
                ? nullptr
                : getPartitionAndPredicateExpressionForMutationCommand(alter.get(), command.partition_ids);

            /// The stage has no other update commands: a stage with updated columns is followed by a new stage.
            if (!settings.return_mutated_rows && command.command_identifier)
                stages.back().affected_rows_counting.addUpdateCommand(*command.command_identifier, base_condition->clone());

            for (const auto & [column_name, update_expr] : column_to_update)
            {
                auto materialized_it = column_to_affected_materialized.find(column_name);
                if (materialized_it != column_to_affected_materialized.end())
                    for (const auto & mat_column : materialized_it->second)
                        affected_materialized.emplace(mat_column);
            }

            for (const auto & [column_name, update_expr] : column_to_update)
            {
                /// When doing UPDATE column = expression WHERE condition
                /// we will replace column to the result of the following expression:
                ///
                /// CAST(if(condition, CAST(expression, type), column), type)
                ///
                /// Inner CAST is needed to make 'if' work when branches have no common type,
                /// example: type is UInt64, UPDATE x = -1 or UPDATE x = x - 1.
                ///
                /// Outer CAST is added just in case if we don't trust the returning type of 'if'.

                DataTypePtr type;
                if (auto physical_column = columns_desc.tryGetPhysical(column_name))
                {
                    type = physical_column->type;
                }
                else if (column_name == RowExistsColumn::name)
                {
                    type = RowExistsColumn::type;
                    deleted_mask_updated = true;
                }
                else
                {
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown column {}", column_name);
                }

                auto type_literal = make_intrusive<ASTLiteral>(type->getName());
                ASTPtr condition = base_condition ? base_condition->clone() : nullptr;

                /// Nested validation still has to run for rows selected by the prefilter.
                ASTPtr validation_condition = condition_checked_by_prefilter
                    ? static_cast<ASTPtr>(make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1))))
                    : (condition ? condition->clone() : nullptr);

                /// And new check validateNestedArraySizes for Nested subcolumns.
                /// When share_nested_offsets is disabled, sibling Array columns are independent
                /// and their sizes don't need to match.
                bool skip_nested_validation = source.getMergeTreeData()
                    && !(*source.getMergeTreeData()->getSettings())[MergeTreeSetting::share_nested_offsets];

                if (!skip_nested_validation && isArray(type) && !Nested::splitName(column_name).second.empty())
                {
                    boost::intrusive_ptr<ASTFunction> function = nullptr;

                    auto nested_update_exprs = getExpressionsOfUpdatedNestedSubcolumns(column_name, affected_materialized, all_columns, column_to_update);
                    if (!nested_update_exprs)
                    {
                        function = makeASTFunction("validateNestedArraySizes",
                            validation_condition,
                            update_expr->clone(),
                            make_intrusive<ASTIdentifier>(column_name));
                    }
                    else if (nested_update_exprs->size() > 1)
                    {
                        function = makeASTFunction("validateNestedArraySizes", validation_condition);
                        for (const auto & it : *nested_update_exprs)
                            function->arguments->children.push_back(it->clone());
                    }

                    if (function)
                    {
                        condition = condition ? makeASTOperator("and", condition, function) : function;
                    }
                }

                ASTPtr updated_column;
                if (condition_checked_by_prefilter)
                {
                    if (condition)
                    {
                        /// Use validation result as the condition to keep its side effect.
                        updated_column = makeASTFunction("if",
                            condition,
                            makeASTFunction("_CAST",
                                update_expr->clone(),
                                type_literal),
                            make_intrusive<ASTIdentifier>(column_name));
                    }
                    else
                    {
                        updated_column = update_expr->clone();
                    }

                    updated_column = makeASTFunction("_CAST", std::move(updated_column), type_literal);
                }
                else
                {
                    updated_column = makeASTFunction("_CAST",
                        makeASTFunction("if",
                            condition,
                            makeASTFunction("_CAST",
                                update_expr->clone(),
                                type_literal),
                            make_intrusive<ASTIdentifier>(column_name)),
                        type_literal);
                }

                stages.back().column_to_updated.emplace(column_name, updated_column);
            }

            emit_materialized_recompute_stages(affected_materialized, command.mutation_version);

            /// If the part is compact and adaptive index granularity is enabled, modify data in one column via ALTER UPDATE can change
            /// the part granularity, so we need to rebuild indexes
            if (source.isCompactPart() && source.getMergeTreeData() && (*source.getMergeTreeData()->getSettings())[MergeTreeSetting::index_granularity_bytes] > 0)
                need_rebuild_indexes = true;
        }
        else if (command.type == MutationCommand::MATERIALIZE_COLUMN)
        {
            mutation_kind.set(MutationKind::MUTATE_OTHER);
            addStageIfNeeded(command.mutation_version, false);

            // Can't materialize a column in the sort key
            Names sort_columns = metadata_snapshot->getSortingKeyColumns();
            if (std::find(sort_columns.begin(), sort_columns.end(), command.column_name) != sort_columns.end())
            {
                throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN, "Refused to materialize column {} because it's in the sort key. Doing so could break the sort order", backQuote(command.column_name));
            }

            const auto & column = columns_desc.get(command.column_name);

            if (!column.default_desc.expression)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot materialize column `{}` because it doesn't have default expression", column.name);

            auto materialized_column = makeASTFunction(
                "_CAST", column.default_desc.expression->clone(), make_intrusive<ASTLiteral>(column.type->getName()));

            stages.back().column_to_updated.emplace(column.name, materialized_column);
        }
        else if (command.type == MutationCommand::MATERIALIZE_INDEX)
        {
            mutation_kind.set(MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION);
            auto it = std::find_if(
                    std::cbegin(indices_desc), std::end(indices_desc),
                    [&](const IndexDescription & index)
                    {
                        return index.name == command.index_name;
                    });
            if (it == std::cend(indices_desc))
            {
                LOG_WARNING(logger, "Index {} does not exist, skipping materialization", command.index_name);
                continue;
            }

            if (!source.hasSecondaryIndex(it->name, metadata_snapshot))
            {
                /// An index may be defined over a persistent virtual column (e.g. the implicit
                /// minmax index created by add_minmax_index_for_block_{number,offset}_column over
                /// _block_number/_block_offset). Freshly inserted 0-level parts do not materialize
                /// those columns on disk, so they are absent from the part's column list and hence
                /// from `all_columns`. Analyzing the index expression against `all_columns` would
                /// fail with UNKNOWN_IDENTIFIER. The read infrastructure can still synthesize these
                /// columns on the fly (_block_offset == _part_offset in MergeTreeRangeReader,
                /// _block_number == the part's min block in IMergeTreeReader), exactly as a merge
                /// does when it (re)builds the same index. Add the index's persistent virtual
                /// columns to the analysis set so the index is actually built rather than silently
                /// skipped.
                auto index_all_columns = all_columns;
                const auto index_all_column_names = all_columns.getNames();
                NameSet index_all_columns_set(index_all_column_names.begin(), index_all_column_names.end());
                for (const auto & column : it->column_names)
                {
                    if (index_all_columns_set.contains(column))
                        continue;
                    auto virtual_column = metadata_snapshot->virtuals.tryGet(
                        column, VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader);
                    if (virtual_column)
                    {
                        index_all_columns.emplace_back(virtual_column->name, virtual_column->type);
                        index_all_columns_set.insert(column);
                        /// Make the synthesized virtual available to the read pipeline too, so the
                        /// recalculation stage reads it (the reader fills it) and the index is built.
                        if (available_columns_set.emplace(column).second)
                            available_columns.push_back(column);
                    }
                }

                auto query = (*it).expression_list_ast->clone();
                auto syntax_result = TreeRewriter(context).analyze(query, index_all_columns);
                const auto required_columns = syntax_result->requiredSourceColumns();
                for (const auto & column : required_columns)
                    dependencies.emplace(column, ColumnDependency::SKIP_INDEX);
                materialized_indices.emplace(command.index_name);
            }
        }
        else if (command.type == MutationCommand::MATERIALIZE_STATISTICS)
        {
            /// `allow_statistics` gates the DDL: whether statistics may be declared on a table. Only
            /// the submitting session's value is meaningful for that, so the gate lives at submission
            /// time - `checkStatisticsMutationsAreAllowed` in `InterpreterAlterQuery`. Checking it here
            /// asked the background context that executes the mutation, which reads the server-default
            /// profile rather than the session that submitted the statement, so a mutation accepted
            /// with a session opt-in failed forever and wedged the table's mutation queue.

            mutation_kind.set(MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION);
            /// if we execute `ALTER TABLE ... MATERIALIZE STATISTICS ALL`, we materalize all the statistics in this table.
            if (command.statistics_columns.empty())
            {
                for (const auto & column_desc : columns_desc)
                {
                    if (!column_desc.statistics.empty() && columns_desc.hasPhysical(column_desc.name))
                    {
                        dependencies.emplace(column_desc.name, ColumnDependency::STATISTICS);
                        materialized_statistics.emplace(column_desc.name);
                    }
                }
            }
            for (const auto & stat_column_name: command.statistics_columns)
            {
                /// Skipped only while executing, so an already-queued mutation drains instead of
                /// retrying forever. Validation still reaches the throw below.
                if (!dry_run && columns_desc.has(stat_column_name) && !columns_desc.hasPhysical(stat_column_name))
                {
                    LOG_WARNING(logger, "Column {} is not physically stored, skipping statistics materialization", stat_column_name);
                    continue;
                }

                if (!columns_desc.has(stat_column_name) || columns_desc.get(stat_column_name).statistics.empty())
                    throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Unknown statistics column: {}", stat_column_name);

                dependencies.emplace(stat_column_name, ColumnDependency::STATISTICS);
                materialized_statistics.emplace(stat_column_name);
            }
        }
        else if (command.type == MutationCommand::MATERIALIZE_PROJECTION)
        {
            mutation_kind.set(MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION);
            if (!projections_desc.has(command.projection_name))
            {
                LOG_WARNING(logger, "Projection {} does not exist, skipping materialization", command.projection_name);
                continue;
            }
            const auto & projection = projections_desc.get(command.projection_name);
            if (!source.hasProjection(projection.name) || source.hasBrokenProjection(projection.name))
            {
                for (const auto & column : projection.required_columns)
                    dependencies.emplace(column, ColumnDependency::PROJECTION);
                materialized_projections.emplace(command.projection_name);
            }
        }
        else if (command.type == MutationCommand::DROP_INDEX)
        {
            mutation_kind.set(MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION);
            materialized_indices.erase(command.index_name);
        }
        else if (command.type == MutationCommand::DROP_STATISTICS)
        {
            /// See MATERIALIZE_STATISTICS above: gated at submission time, not under the background
            /// context that executes the mutation.

            mutation_kind.set(MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION);

            if (command.clear && command.statistics_columns.empty())
            {
                for (const auto & column_desc : columns_desc)
                {
                    if (!column_desc.statistics.empty())
                        materialized_statistics.erase(column_desc.name);
                }
            }
            else
            {
                for (const auto & stat_column_name: command.statistics_columns)
                    materialized_statistics.erase(stat_column_name);
            }
        }
        else if (command.type == MutationCommand::DROP_PROJECTION)
        {
            mutation_kind.set(MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION);
            materialized_projections.erase(command.projection_name);
        }
        else if (command.type == MutationCommand::MATERIALIZE_TTL)
        {
            if (!metadata_snapshot->hasAnyTTL())
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot MATERIALIZE TTL as there is no TTL set for table {}", source.getStorage()->getStorageID().getNameForLogs());

            mutation_kind.set(MutationKind::MUTATE_OTHER);
            const bool ttl_only_drop_parts = settings.merge_tree_settings
                ? (*settings.merge_tree_settings)[MergeTreeSetting::ttl_only_drop_parts]
                : source.getMergeTreeData() && (*source.getMergeTreeData()->getSettings())[MergeTreeSetting::ttl_only_drop_parts];
            const bool suitable_for_ttl_optimization = ttl_only_drop_parts && metadata_snapshot->hasOnlyRowsTTL();

            if (materialize_ttl_recalculate_only || suitable_for_ttl_optimization)
            {
                // just recalculate ttl_infos without remove expired data
                auto all_columns_vec = all_columns.getNames();
                auto all_columns_set = NameSet(all_columns_vec.begin(), all_columns_vec.end());
                auto new_dependencies = metadata_snapshot->getColumnDependencies(all_columns_set, false, has_dependency);

                for (const auto & dependency : new_dependencies)
                {
                    if (dependency.kind == ColumnDependency::TTL_EXPRESSION)
                        dependencies.insert(dependency);
                }
            }
            else if (metadata_snapshot->hasRowsTTL()
                || metadata_snapshot->hasAnyRowsWhereTTL()
                || metadata_snapshot->hasAnyGroupByTTL())
            {
                for (const auto & column : all_columns)
                    dependencies.emplace(column.name, ColumnDependency::TTL_TARGET);
            }
            else
            {
                NameSet new_updated_columns;
                auto column_ttls = metadata_snapshot->getColumns().getColumnTTLs();
                for (const auto & elem : column_ttls)
                {
                    dependencies.emplace(elem.first, ColumnDependency::TTL_TARGET);
                    new_updated_columns.insert(elem.first);
                }

                /// A column TTL resets its column to the default, which makes every `MATERIALIZED`
                /// column derived from it stale. `TTLTransform` recomputes those, but only the ones
                /// that are in the block, so they have to be read and written here - and this command
                /// is the one that repairs a part no later merge is going to touch.
                NameSet recomputed_columns;
                NameSet columns_read_to_recompute;
                for (const auto & column : columns_desc)
                {
                    if (!available_columns_set.contains(column.name))
                        continue;

                    const auto & columns_to_read
                        = materialized_dependencies.findColumnsToRecalculate(column.name, new_updated_columns);
                    if (columns_to_read.empty())
                        continue;

                    recomputed_columns.insert(column.name);
                    columns_read_to_recompute.insert(columns_to_read.begin(), columns_to_read.end());
                }

                for (const auto & name : recomputed_columns)
                    dependencies.emplace(name, ColumnDependency::TTL_TARGET);

                /// The expression of a recomputed column also reads columns no TTL touches - `y` of
                /// `m MATERIALIZED x + y`. Without them in the block `TTLTransform` cannot evaluate the
                /// expression and skips the column, so the command would rewrite it with the stale value.
                for (const auto & name : columns_read_to_recompute)
                    if (!recomputed_columns.contains(name) && !new_updated_columns.contains(name))
                        dependencies.emplace(name, ColumnDependency::TTL_EXPRESSION);

                /// The recompute changes these columns as surely as the TTL changes its own target, so
                /// the closure below has to be keyed on them too: a skip index, a projection or a
                /// statistic reading a recomputed column is rebuilt, and the columns it reads next to
                /// that one enter the block instead of being filled with a type default.
                new_updated_columns.insert(recomputed_columns.begin(), recomputed_columns.end());

                auto all_columns_vec = all_columns.getNames();
                auto all_columns_set = NameSet(all_columns_vec.begin(), all_columns_vec.end());
                auto all_dependencies = getAllColumnDependencies(metadata_snapshot, all_columns_set, has_dependency);

                for (const auto & dependency : all_dependencies)
                {
                    if (dependency.kind == ColumnDependency::TTL_EXPRESSION)
                        dependencies.insert(dependency);
                }

                /// Recalc only skip indices and projections of columns which could be updated by TTL.
                auto new_dependencies = metadata_snapshot->getColumnDependencies(new_updated_columns, true, has_dependency);
                for (const auto & dependency : new_dependencies)
                {
                    if (dependency.kind == ColumnDependency::SKIP_INDEX
                        || dependency.kind == ColumnDependency::PROJECTION
                        || dependency.kind == ColumnDependency::STATISTICS)
                        dependencies.insert(dependency);
                }
            }

            if (dependencies.empty())
            {
                /// Very rare case. It can happen if we have only one MOVE TTL with constant expression.
                /// But we still have to read at least one column.
                dependencies.emplace(all_columns.front().name, ColumnDependency::TTL_EXPRESSION);
            }
        }
        else if (command.type == MutationCommand::READ_COLUMN)
        {
            mutation_kind.set(MutationKind::MUTATE_OTHER);
            read_columns.emplace_back(command.column_name);
            materialized_statistics.insert(command.column_name);

            if (const auto & merge_tree_data_part = source.getMergeTreeDataPart())
            {
                /// Check if the type of this column is changed and there are projections that have this column in the primary key or indices
                /// that depend on it. We should rebuild such projections and indices
                DataTypePtr old_type;
                if (const auto column = merge_tree_data_part->tryGetColumn(command.column_name))
                    old_type = column->type;
                else
                {
                    const auto & infos = merge_tree_data_part->getSerializationInfos();
                    auto marker_name = command.column_name;
                    if (const auto & alter_conversions = source.getAlterConversions();
                        alter_conversions && alter_conversions->isColumnRenamed(marker_name))
                        marker_name = alter_conversions->getColumnOldName(marker_name);
                    if (const auto * missing = infos.getMissingColumnInfo(marker_name); missing && !missing->type_name.empty())
                        old_type = DataTypeFactory::instance().get(missing->type_name);
                }

                if (old_type && command.data_type && !old_type->equals(*command.data_type))
                {
                    for (const auto & projection : metadata_snapshot->getProjections())
                    {
                        const auto & pk_columns = projection.metadata->getPrimaryKeyColumns();
                        if (std::ranges::find(pk_columns, command.column_name) != pk_columns.end())
                        {
                            for (const auto & col : projection.required_columns)
                                dependencies.emplace(col, ColumnDependency::PROJECTION);
                            materialized_projections.insert(projection.name);
                        }
                    }

                    for (const auto & index : metadata_snapshot->getSecondaryIndices())
                    {
                        const auto & index_cols = index.expression->getRequiredColumns();
                        if (std::find(index_cols.begin(), index_cols.end(), command.column_name) != index_cols.end())
                        {
                            switch (index_mode)
                            {
                                case AlterColumnSecondaryIndexMode::THROW:
                                case AlterColumnSecondaryIndexMode::COMPATIBILITY:
                                    if (!index.isImplicitlyCreated())
                                    {
                                        /// The only way to reach this would be if the ALTER was created and then the table setting changed
                                        throw Exception(
                                            ErrorCodes::BAD_ARGUMENTS,
                                            "Cannot ALTER column `{}` because index `{}` depends on it", command.column_name, index.name);
                                    }
                                    /// For implicit indices we don't throw, we will rebuild them
                                    [[fallthrough]];
                                case AlterColumnSecondaryIndexMode::REBUILD:
                                {
                                    for (const auto & col : index_cols)
                                        dependencies.emplace(col, ColumnDependency::SKIP_INDEX);
                                    materialized_indices.insert(index.name);
                                    break;
                                }
                                case AlterColumnSecondaryIndexMode::DROP:
                                    dropped_indices.insert(index.name);
                            }
                        }
                    }
                }
            }
        }
        else if (command.isClearOfBlockColumns(*metadata_snapshot))
        {
            /// `MutateTask` removes `_block_number` and `_block_offset` from the part, together with the indices and
            /// projections that use them. Rebuilding them with the default value of the column, as below, would make
            /// them wrong: the part reads the columns as `min_block` and `_part_offset`.
            continue;
        }
        else if (command.type == MutationCommand::DROP_COLUMN && command.clear)
        {
            /// Rebuild indices that depend on the cleared column from its
            /// post-CLEAR DEFAULT value. Dropping them would make index
            /// availability depend on whether the value had physical files.
            for (const auto & index : metadata_snapshot->getSecondaryIndices())
            {
                const auto & index_cols = index.expression->getRequiredColumns();
                if (std::find(index_cols.begin(), index_cols.end(), command.column_name) == index_cols.end())
                    continue;

                switch (index_mode)
                {
                    case AlterColumnSecondaryIndexMode::THROW:
                    case AlterColumnSecondaryIndexMode::COMPATIBILITY:
                    case AlterColumnSecondaryIndexMode::REBUILD:
                        for (const auto & col : index_cols)
                            dependencies.emplace(col, ColumnDependency::SKIP_INDEX);
                        materialized_indices.insert(index.name);
                        break;
                    case AlterColumnSecondaryIndexMode::DROP:
                        dropped_indices.insert(index.name);
                }
            }
            /// When clearing a column, we also need to rebuild any projections that depend on it,
            /// otherwise stale projection data with outdated sort order will be hardlinked unchanged.
            /// We add the projection's required columns as dependencies so that they are available
            /// in the mutation pipeline for projection rebuild. The cleared column itself is tracked
            /// separately so the readonly stage can replace it with the type default value.
            for (const auto & projection : metadata_snapshot->getProjections())
            {
                const auto & projection_cols = projection.required_columns;
                if (std::find(projection_cols.begin(), projection_cols.end(), command.column_name) != projection_cols.end())
                {
                    for (const auto & col : projection_cols)
                        dependencies.emplace(col, ColumnDependency::PROJECTION);
                    cleared_columns_with_dependencies.insert(command.column_name);
                    materialized_projections.insert(projection.name);
                }
            }

            if (!clear_affected_materialized.empty())
            {
                cleared_columns_with_dependencies.insert(command.column_name);
                dependencies.emplace(command.column_name, ColumnDependency::PROJECTION);
            }
        }
        /// The following mutations handled separately:
        else if (command.type == MutationCommand::APPLY_DELETED_MASK
              || command.type == MutationCommand::APPLY_PATCHES
              || command.type == MutationCommand::REWRITE_PARTS)
        {
            continue;
        }
        else
        {
            String description;
            if (auto alter = command.ast())
                description = alter->formatForLogging();
            else
                description = fmt::to_string(command.type);
            throw Exception(
                ErrorCodes::UNKNOWN_MUTATION_COMMAND,
                "Unknown mutation command: {}",
                description);
        }
    }

    if (!read_columns.empty())
    {
        stages.emplace_back(context);
        for (auto & column_name : read_columns)
            stages.back().column_to_updated.emplace(column_name, make_intrusive<ASTIdentifier>(column_name));
    }

    /// Recompute MATERIALIZED columns derived from patch-updated columns that the patch part
    /// does not itself carry (old-shape patches). The patched values were just materialized by
    /// the read_columns stage above, so emitting these stages afterwards lets each level read
    /// the freshly written value of the column it depends on.
    emit_materialized_recompute_stages(patch_affected_materialized, std::nullopt);

    /// Without a TTL target the mutation only recalculates TTL infos (see `MutationHelpers::shouldExecuteTTL`),
    /// and `TTLCalcTransform` evaluates every TTL rule, so it needs the inputs of all of them.
    auto is_ttl_expression = [](const ColumnDependency & dependency) { return dependency.kind == ColumnDependency::TTL_EXPRESSION; };
    auto is_ttl_target = [](const ColumnDependency & dependency) { return dependency.kind == ColumnDependency::TTL_TARGET; };
    if (std::ranges::any_of(dependencies, is_ttl_expression) && std::ranges::none_of(dependencies, is_ttl_target))
    {
        for (const auto & name : getColumnsRequiredToRecalculateTTL(*metadata_snapshot))
            dependencies.emplace(name, ColumnDependency::TTL_EXPRESSION);
    }

    /// We care about affected indices and projections because we also need to rewrite them
    /// when one of index columns updated or filtered with delete.
    /// The same about columns, that are needed for calculation of TTL expressions.
    NameSet changed_columns;
    NameSet unchanged_columns;
    if (!dependencies.empty())
    {
        for (const auto & dependency : dependencies)
        {
            if (dependency.isReadOnly())
                unchanged_columns.insert(dependency.column_name);
            else
                changed_columns.insert(dependency.column_name);
        }

        if (!changed_columns.empty())
        {
            stages.emplace_back(context);
            for (const auto & column : changed_columns)
                stages.back().column_to_updated.emplace(column, make_intrusive<ASTIdentifier>(column));
        }

        if (!unchanged_columns.empty())
        {
            /// Special step to recalculate affected indices, projections and TTL expressions.
            stages.emplace_back(context);
            stages.back().is_readonly = true;
            for (const auto & column : unchanged_columns)
            {
                if (cleared_columns_with_dependencies.contains(column))
                {
                    /// For columns being cleared, provide the current column DEFAULT
                    /// expression (or the type default when no expression exists)
                    /// instead of the original value from the source part.
                    auto col_decl = metadata_snapshot->getColumns().getPhysical(column);
                    auto column_default = metadata_snapshot->getColumns().getDefault(column);
                    ASTPtr cleared_value = column_default && column_default->expression
                        ? column_default->expression->clone()
                        : make_intrusive<ASTLiteral>(col_decl.type->getDefault());
                    stages.back().column_to_updated.emplace(
                        column,
                        makeASTFunction("_CAST",
                            std::move(cleared_value),
                            make_intrusive<ASTLiteral>(col_decl.type->getName())));
                }
                else
                {
                    stages.back().column_to_updated.emplace(
                        column, make_intrusive<ASTIdentifier>(column));
                }
            }
        }
    }

    /// The cleared column entered the readonly stage above with its current DEFAULT value, so these
    /// level-ordered stages evaluate each hop against the freshly written value of the previous one.
    if (need_recalculate_materialized_for_clear)
        emit_materialized_recompute_stages(clear_affected_materialized, std::nullopt);

    for (const auto & index : metadata_snapshot->getSecondaryIndices())
    {
        if (!source.hasSecondaryIndex(index.name, metadata_snapshot) || dropped_indices.contains(index.name))
            continue;

        if (need_rebuild_indexes_for_update_delete || need_rebuild_indexes)
        {
            if (index_mode == AlterColumnSecondaryIndexMode::DROP)
                dropped_indices.insert(index.name);
            else
                materialized_indices.insert(index.name);
            continue;
        }

        const auto & index_cols = index.expression->getRequiredColumns();
        bool changed = std::any_of(
            index_cols.begin(),
            index_cols.end(),
            [&](const auto & col)
            {
                return updated_columns.contains(col) || changed_columns.contains(col)
                    || patch_updated_columns.contains(col) || all_affected_materialized.contains(col);
            });

        if (changed)
        {
            if (index_mode == AlterColumnSecondaryIndexMode::DROP)
                dropped_indices.insert(index.name);
            else
                materialized_indices.insert(index.name);
        }
    }

    for (const auto & projection : metadata_snapshot->getProjections())
    {
        if (!source.hasProjection(projection.name))
        {
            if (projection.with_block_number || projection.with_block_offset)
            {
                LOG_DEBUG(logger, "Will rebuild commit-order projection {}", projection.name);
                materialized_projections.insert(projection.name);
                continue;
            }

            if (!source.hasUnloadedProjection(projection.name))
                continue;
        }

        /// Always rebuild broken projections.
        if (source.hasBrokenProjection(projection.name))
        {
            LOG_DEBUG(logger, "Will rebuild broken projection {}", projection.name);
            materialized_projections.insert(projection.name);
            continue;
        }

        if (need_rebuild_projections)
        {
            materialized_projections.insert(projection.name);
            continue;
        }

        const auto & projection_cols = projection.required_columns;
        bool changed = std::any_of(
            projection_cols.begin(),
            projection_cols.end(),
            [&](const auto & col)
            {
                return updated_columns.contains(col) || changed_columns.contains(col)
                    || patch_updated_columns.contains(col) || all_affected_materialized.contains(col);
            });

        if (changed)
            materialized_projections.insert(projection.name);
    }

    /// A mutation that does not rewrite the whole part keeps the lightweight-deleted rows in it,
    /// so a rebuilt projection needs `_row_exists` to leave them out.
    const auto & source_part = source.getMergeTreeDataPart();
    const bool projections_see_deleted_mask = settings.return_all_columns
        || std::ranges::any_of(stages, [](const Stage & stage)
            { return stage.affects_all_columns || stage.column_to_updated.contains(RowExistsColumn::name); });
    if (!materialized_projections.empty() && source_part && source_part->hasLightweightDelete() && !projections_see_deleted_mask)
    {
        auto & stage = stages.emplace_back(context);
        stage.is_readonly = true;
        stage.column_to_updated.emplace(RowExistsColumn::name, make_intrusive<ASTIdentifier>(RowExistsColumn::name));
    }

    /// Every column emitted by a non-readonly stage is written into the new part at its current
    /// metadata type, so its statistics have to be recomputed rather than carried over from the
    /// source part. `updated_columns` and `changed_columns` do not cover all emitters: MATERIALIZE
    /// COLUMN, UPDATE's dependent MATERIALIZED columns and the MATERIALIZED recalculation caused
    /// by CLEAR COLUMN all write a column without registering it there. Collect the names from
    /// the stages themselves so that a newly added emitter cannot be missed here.
    NameSet columns_written_by_stages;
    for (const auto & stage : stages)
    {
        if (stage.is_readonly)
            continue;

        for (const auto & [column_name, _] : stage.column_to_updated)
            columns_written_by_stages.insert(column_name);
    }

    for (const auto & column : metadata_snapshot->getColumns())
    {
        if (column.statistics.empty())
            continue;

        /// A cleared column is excluded from the new part and its statistics are removed by the
        /// mutation. Registering it would recreate an empty statistics object for a column that
        /// the new part does not contain.
        bool written_by_stage = columns_written_by_stages.contains(column.name)
            && !cleared_columns_with_dependencies.contains(column.name);

        if (updated_columns.contains(column.name) || changed_columns.contains(column.name)
            || patch_updated_columns.contains(column.name) || written_by_stage
            || all_affected_materialized.contains(column.name))
            materialized_statistics.insert(column.name);
    }

    /// Stages might be empty when we materialize skip indices or projections which don't add any
    /// column dependencies.
    if (stages.empty())
        stages.emplace_back(context);

    is_prepared = true;
    prepareMutationStages(stages, dry_run);
}

void MutationsInterpreter::addStageIfNeeded(std::optional<UInt64> mutation_version, bool is_filter_stage)
{
    if (stages.empty() || !stages.back().column_to_updated.empty() || mutation_version != stages.back().mutation_version)
    {
        auto & stage = stages.emplace_back(context);
        stage.mutation_version = mutation_version;
    }

    /// First stage only supports filtering and can't update columns.
    if (stages.size() == 1 && !is_filter_stage)
    {
        auto & stage = stages.emplace_back(context);
        stage.mutation_version = mutation_version;
    }
}

namespace
{

/// The index of a command in a stage, from 0 to the number of commands.
QueryTreeNodePtr makeCommandIndexNode(size_t command_index)
{
    return std::make_shared<ConstantNode>(Field(static_cast<UInt64>(command_index)), std::make_shared<DataTypeUInt32>());
}

/// Returns `multiIf(NOT filter_1, 1, NOT filter_2, 2, ..., 0)`: the 1-based index of the first filter that deletes the row,
/// or 0 if the row is kept. `multiIf` may evaluate a filter only for the rows kept by the previous filters.
QueryTreeNodePtr makeDeletingCommandIndexNode(
    std::span<const QueryTreeNodePtr> filters, const ContextPtr & context)
{
    /// A filter equal to an earlier one deletes no row first, so it gets no branch: its index is never returned,
    /// and its count stays 0. This keeps the number of distinct constants within the number of distinct filters,
    /// e.g. many mutations with the same condition do not exceed `max_temporary_columns`.
    QueryTreeNodePtrWithHashSet seen_filters;
    QueryTreeNodes multi_if_arguments;
    for (size_t i = 0; i < filters.size(); ++i)
    {
        if (!seen_filters.emplace(filters[i]).second)
            continue;

        multi_if_arguments.push_back(createResolvedFunction(context, "not", {filters[i]}));
        multi_if_arguments.push_back(makeCommandIndexNode(i + 1));
    }
    multi_if_arguments.push_back(makeCommandIndexNode(0));
    return createResolvedFunction(context, "multiIf", std::move(multi_if_arguments));
}

}

void MutationsInterpreter::prepareMutationStages(std::vector<Stage> & prepared_stages, bool dry_run)
{
    auto storage_snapshot = source.getStorageSnapshot(metadata_snapshot, context, settings.can_execute);
    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);

    auto all_columns = storage_snapshot->getColumnsByNames(options, available_columns);

    bool has_filters = false;
    /// Next, for each stage calculate columns changed by this and previous stages.
    for (size_t i = 0; i < prepared_stages.size(); ++i)
    {
        if (settings.return_all_columns || prepared_stages[i].affects_all_columns)
        {
            for (const auto & column : all_columns)
            {
                if (column.name == RowExistsColumn::name && !deleted_mask_updated)
                    continue;

                prepared_stages[i].output_columns.insert(column.name);
            }

            has_filters = true;
            settings.apply_deleted_mask = true;
        }
        else
        {
            if (i > 0)
                prepared_stages[i].output_columns = prepared_stages[i - 1].output_columns;

            /// Make sure that all updated columns are included into output_columns set.
            /// This is important for a "hidden" column like _row_exists gets because it is a virtual column
            /// and so it is not in the list of AllPhysical columns.
            for (const auto & [column_name, _] : prepared_stages[i].column_to_updated)
            {
                /// If we rewrite the whole part in ALTER DELETE and mask is not updated
                /// do not write mask because it will be applied during execution of mutation.
                if (column_name == RowExistsColumn::name && has_filters && !deleted_mask_updated)
                    continue;

                prepared_stages[i].output_columns.insert(column_name);
            }
        }
    }

    auto storage_columns = metadata_snapshot->getColumns().getNamesOfPhysical();

    /// Add persistent virtual columns if the whole part is rewritten,
    /// because we should preserve them in parts after mutation.
    if (source.isMutatingDataPart() && prepared_stages.back().isAffectingAllColumns(storage_columns))
    {
        for (const auto & column_name : available_columns)
        {
            if (column_name == RowExistsColumn::name && has_filters && !deleted_mask_updated)
                continue;

            prepared_stages.back().output_columns.insert(column_name);
        }
    }

    /// Since stage loop goes backward, we find the first stage that applies a lightweight delete here
    std::optional<size_t> first_lightweight_delete_stage;
    for (size_t i = 0; i < prepared_stages.size(); ++i)
    {
        if (prepared_stages[i].column_to_updated.contains(RowExistsColumn::name))
        {
            first_lightweight_delete_stage = i;
            break;
        }
    }

    /// Now, calculate the chain of actions for each stage except the first.
    /// Do it backwards to propagate information about columns required as input for a stage to the previous stage.
    for (int64_t i = prepared_stages.size() - 1; i >= 0; --i)
    {
        auto & stage = prepared_stages[i];

        ASTPtr all_asts = make_intrusive<ASTExpressionList>();

        for (const auto & ast : stage.filters)
            all_asts->children.push_back(ast);

        for (const auto & kv : stage.column_to_updated)
            all_asts->children.push_back(kv.second);

        /// The condition for the rows counted as updated by the update command of the stage.
        const ASTPtr counted_update_condition = getCountedUpdateCondition(stage);

        /// Add it, so that resolving the expression list keeps the columns it uses among the source columns.
        if (counted_update_condition)
            all_asts->children.push_back(counted_update_condition);

        /// Add all output columns, so that resolving the expression list keeps them among the source columns.
        for (const auto & column : stage.output_columns)
            all_asts->children.push_back(make_intrusive<ASTIdentifier>(column));

        /// The rows deleted by a lightweight delete of a previous stage are still in this stage, because the deleted mask
        /// is applied only while reading the part. Such rows are deleted, but they are not counted, so `_row_exists`
        /// is added to be resolved with the expression list.
        std::optional<size_t> row_exists_position;
        if (stage.affected_rows_counting.needToCountDeletedRows() && first_lightweight_delete_stage
            && static_cast<size_t>(i) > *first_lightweight_delete_stage)
        {
            row_exists_position = all_asts->children.size();
            all_asts->children.push_back(make_intrusive<ASTIdentifier>(RowExistsColumn::name));
        }

        /// Executing scalar subquery on that stage can lead to deadlock
        /// e.g. ALTER referencing the same table in scalar subquery
        bool execute_scalar_subqueries = !dry_run;

        /// 1. Build query tree from AST expression list and resolve against storage.
        auto execution_context = Context::createCopy(context);
        auto expression = buildQueryTree(all_asts, execution_context);
        /// Use the real storage so that virtual columns (e.g. `_part`) are available,
        /// but pass an empty TableLockHolder to avoid calling lockForShare —
        /// the mutation background thread already holds a write lock on the storage.
        auto table_node = std::make_shared<TableNode>(
            source.getStorage(), TableLockHolder{}, storage_snapshot);

        QueryAnalyzer query_analyzer(/*only_analyze=*/!execute_scalar_subqueries);
        query_analyzer.resolve(expression, table_node, execution_context);
        createUniqueAliasesIfNecessary(expression, execution_context);

        /// 2. Set up PlannerContext, collect source columns and sets.
        auto global_planner_context = std::make_shared<GlobalPlannerContext>(
            nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
        auto planner_context = std::make_shared<PlannerContext>(
            execution_context, global_planner_context, SelectQueryOptions{});

        collectSetsAndSourceColumns(expression, planner_context, /*keep_alias_columns=*/true);

        /// 3. Build input columns from all available columns plus any
        /// virtual columns actually referenced by the expression
        /// (e.g. `_part`, `_partition_id`). The old analyzer path discovers
        /// these dynamically in TreeRewriterResult::collectUsedColumns.
        ColumnsWithTypeAndName input_columns;
        NameSet input_columns_set;
        for (const auto & col : all_columns)
        {
            input_columns.emplace_back(col.type, col.name);
            input_columns_set.insert(col.name);
        }
        /// collectSourceColumns recorded which columns the expression uses.
        /// Add any referenced virtual columns or subcolumns that are not
        /// already in the input.  The old analyzer path discovers these
        /// dynamically in TreeRewriterResult::collectUsedColumns.
        /// Note: the table may not be registered if the expression doesn't
        /// reference any columns (e.g. MATERIALIZE COLUMN with a constant default).
        const auto * table_expression_data = planner_context->getTableExpressionDataOrNull(table_node);
        if (table_expression_data)
        {
            for (const auto & selected_name : table_expression_data->getSelectedColumnsNames())
            {
                if (input_columns_set.contains(selected_name))
                    continue;

                /// Virtual column (e.g. `_part`, `_partition_id`).
                if (auto virtual_column = storage_snapshot->metadata->virtuals.tryGet(
                        selected_name, VirtualsKind::All, VirtualsMaterializationPlace::All))
                {
                    input_columns.emplace_back(virtual_column->type, virtual_column->name);
                    input_columns_set.insert(selected_name);
                    continue;
                }

                /// Subcolumn (e.g. `json.a` for a JSON/Dynamic parent column).
                /// The read infrastructure (MergeTreeSequentialSource, IMergeTreeReader)
                /// already supports reading subcolumns transparently.
                auto col_options = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns();
                if (auto column = storage_snapshot->tryGetColumn(col_options, selected_name))
                {
                    input_columns.emplace_back(column->type, column->name);
                    input_columns_set.insert(selected_name);
                }
            }
        }

        ColumnNodePtrWithHashSet empty_correlated_columns;

        /// Remember the boundary between filters and other expressions in all_asts.
        const size_t num_filters = stage.filters.size();

        stage.new_actions_chain = std::make_unique<ActionsChain>();
        auto & actions_chain = *stage.new_actions_chain;

        /// 4. Build filter step (combine all filter expressions with AND).
        if (!stage.filters.empty())
        {
            /// The resolved `expression` is a LIST node whose children
            /// correspond 1:1 to all_asts->children.
            /// First num_filters children are the filter expressions.
            QueryTreeNodePtr filter_node;
            QueryTreeNodePtr deleting_command_index_node;
            const auto & affected_rows_counting = stage.affected_rows_counting;
            if (affected_rows_counting.needToCount() && affected_rows_counting.getNumDeleteCommands() != num_filters)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The number of counted DELETE commands ({}) does not match the number of filters ({}) of a mutation stage",
                    affected_rows_counting.getNumDeleteCommands(), num_filters);

            if (affected_rows_counting.needToCountDeletedRows())
            {
                /// Keep the rows with `deleting_command_index = 0`. The index is 1-based to reserve 0 for the kept rows:
                /// the filter is a comparison with a constant, and the rows are counted into an array by the index
                /// without a branch.
                const auto zero = makeCommandIndexNode(0);
                const auto & expression_nodes = expression->getChildren();

                deleting_command_index_node
                    = makeDeletingCommandIndexNode({expression_nodes.data(), num_filters}, execution_context);
                filter_node = createResolvedFunction(execution_context, "equals", {deleting_command_index_node, zero});

                /// The rows deleted by a lightweight delete of a previous stage are not counted as deleted again,
                /// so the index is `if(_row_exists, multiIf(NOT filter_1, 1, ..., 0), 0)`. The filter still deletes them.
                if (row_exists_position)
                    deleting_command_index_node = createResolvedFunction(
                        execution_context, "if", {expression_nodes[*row_exists_position], deleting_command_index_node, zero});
            }
            else if (num_filters == 1)
            {
                filter_node = expression->getChildren()[0];
            }
            else
            {
                /// Combine already-resolved filter nodes with AND in the query tree.
                auto and_node = std::make_shared<FunctionNode>("and");
                auto & and_arguments = and_node->getArguments().getNodes();
                for (size_t fi = 0; fi < num_filters; ++fi)
                    and_arguments.push_back(expression->getChildren()[fi]);
                resolveOrdinaryFunctionNodeByName(*and_node, "and", execution_context);
                filter_node = std::move(and_node);
            }

            auto filter_actions = std::make_shared<ActionsAndProjectInputsFlag>();
            filter_actions->dag = ActionsDAG(input_columns);
            /// Use PlannerActionsVisitor directly instead of
            /// buildActionsDAGFromExpressionNode, because the latter
            /// replaces DAG outputs with only the expression results.
            /// We keep stage output columns + the filter expression as
            /// outputs, matching the old analyzer path (where the DAG
            /// outputs are output_columns + filter_col after finalize).
            /// This is important for on-fly mutation application where
            /// getReadTaskColumns uses getNames() to track which columns
            /// are already available from previous prewhere steps.
            PlannerActionsVisitor actions_visitor(planner_context, empty_correlated_columns, false);
            auto [expression_nodes, correlated_subtrees] = actions_visitor.visit(filter_actions->dag, filter_node);
            correlated_subtrees.assertEmpty("in mutation filter");
            chassert(expression_nodes.size() == 1);

            /// Retrieve the pointer to the node that contains the index of the first filter that deletes the row
            const ActionsDAG::Node * deleting_command_index_dag_node = nullptr;
            if (deleting_command_index_node)
            {
                /// The visitor reuses the nodes already added for the filter expression.
                auto [deleting_command_index_nodes, deleting_command_index_correlated_subtrees]
                    = actions_visitor.visit(filter_actions->dag, deleting_command_index_node);
                deleting_command_index_correlated_subtrees.assertEmpty("in mutation filter");
                chassert(deleting_command_index_nodes.size() == 1);
                deleting_command_index_dag_node = deleting_command_index_nodes[0];
            }

            /// Build a map from the current outputs for O(1) lookup,
            /// then keep only columns in stage.output_columns + the filter.
            /// Iterate all_columns (metadata order) instead of the unordered
            /// output_columns set so that the DAG output order is deterministic
            /// and matches the table column order.  Consumers like
            /// EmbeddedRocksDBSink expect columns in metadata order.
            std::unordered_map<std::string_view, const ActionsDAG::Node *> output_map;
            for (const auto * node : filter_actions->dag.getOutputs())
                output_map.emplace(node->result_name, node);

            auto & dag_outputs = filter_actions->dag.getOutputs();
            dag_outputs.clear();
            NameSet added_outputs;
            for (const auto & col : all_columns)
            {
                if (!stage.output_columns.contains(col.name))
                    continue;
                if (auto it = output_map.find(col.name); it != output_map.end())
                {
                    dag_outputs.push_back(it->second);
                    added_outputs.insert(col.name);
                }
            }
            /// Add any output columns not in all_columns (e.g. virtual columns).
            for (const auto & name : stage.output_columns)
            {
                if (!added_outputs.contains(name))
                    if (auto it = output_map.find(name); it != output_map.end())
                        dag_outputs.push_back(it->second);
            }

            if (deleting_command_index_dag_node)
            {
                dag_outputs.push_back(deleting_command_index_dag_node);
                stage.affected_rows_counting.deleting_command_index_column_name = deleting_command_index_dag_node->result_name;
            }

            dag_outputs.push_back(expression_nodes[0]);

            stage.filter_column_names.push_back(expression_nodes[0]->result_name);
            actions_chain.addStep(
                std::make_unique<ActionsChainStep>(std::move(filter_actions)));
        }

        /// 5. Build update step.
        if (!stage.column_to_updated.empty())
        {
            auto available_columns_for_step = actions_chain.getStepsSize() > 0
                ? actions_chain.getLastStepAvailableOutputColumns()
                : input_columns;

            /// Reuse the resolved expressions whose sets were collected above. Resolving the ASTs
            /// again produces unaliased subqueries with different set keys, registering and building
            /// a second copy of each set. The update expressions follow the filters in the expression list,
            /// and the condition of the counted update command, if any, follows them as the last child.
            const auto & expression_nodes = expression->getChildren();
            auto updates_begin = expression_nodes.begin() + num_filters;
            auto update_tree = std::make_shared<ListNode>(QueryTreeNodes(
                updates_begin, updates_begin + stage.column_to_updated.size() + (counted_update_condition ? 1 : 0)));
            auto update_actions = std::make_shared<ActionsAndProjectInputsFlag>();
            update_actions->dag = ActionsDAG(available_columns_for_step);
            PlannerActionsVisitor update_visitor(planner_context, empty_correlated_columns, false);
            auto [update_expression_nodes, update_correlated_subtrees] = update_visitor.visit(update_actions->dag, update_tree);
            update_correlated_subtrees.assertEmpty("in mutation update");

            /// Retrieve the pointer to the node that contains the index of the update command for the rows it updates.
            const ActionsDAG::Node * updating_command_index_dag_node = nullptr;
            if (counted_update_condition)
            {
                /// To count the updated rows, calculate `updating_command_index = if(condition, index, 0)`,
                /// where `index` is the 1-based index of the update command among the counted commands.
                const size_t num_commands = stage.affected_rows_counting.command_identifiers.size();
                const auto updating_command_index_node = createResolvedFunction(
                    execution_context,
                    "if",
                    {update_tree->getChildren().back(),
                     makeCommandIndexNode(num_commands),
                     makeCommandIndexNode(0)});

                /// The visitor reuses the nodes already added for the condition.
                auto [updating_command_index_nodes, updating_command_index_correlated_subtrees]
                    = update_visitor.visit(update_actions->dag, updating_command_index_node);
                updating_command_index_correlated_subtrees.assertEmpty("in mutation update");
                chassert(updating_command_index_nodes.size() == 1);
                updating_command_index_dag_node = updating_command_index_nodes[0];
            }

            /// Add aliases: expression result name -> target column name.
            size_t idx = 0;
            for (const auto & kv : stage.column_to_updated)
            {
                const auto & dag_node = *update_expression_nodes[idx];
                const auto & alias = update_actions->dag.addAlias(dag_node, kv.first);
                update_actions->dag.addOrReplaceInOutputs(alias);
                ++idx;
            }

            /// Keep only stage.output_columns + aliased update columns as
            /// outputs, matching the filter step pattern. See the comment
            /// in the filter step above for why this matters.
            std::unordered_map<std::string_view, const ActionsDAG::Node *> update_output_map;
            for (const auto * node : update_actions->dag.getOutputs())
                update_output_map.emplace(node->result_name, node);

            /// Iterate all_columns (metadata order) for deterministic output ordering.
            auto & update_dag_outputs = update_actions->dag.getOutputs();
            update_dag_outputs.clear();
            NameSet added_update_outputs;
            for (const auto & col : all_columns)
            {
                if (!stage.output_columns.contains(col.name))
                    continue;
                if (auto it = update_output_map.find(col.name); it != update_output_map.end())
                {
                    update_dag_outputs.push_back(it->second);
                    added_update_outputs.insert(col.name);
                }
            }
            /// Add any output columns not in all_columns (e.g. virtual columns).
            for (const auto & name : stage.output_columns)
            {
                if (!added_update_outputs.contains(name))
                    if (auto it = update_output_map.find(name); it != update_output_map.end())
                        update_dag_outputs.push_back(it->second);
            }
            /// Add updated columns that are NOT already in output_columns
            /// to avoid duplicates (updated columns are typically already
            /// in output_columns since they are physical table columns).
            for (const auto & kv : stage.column_to_updated)
            {
                if (stage.output_columns.contains(kv.first))
                    continue;
                if (auto it = update_output_map.find(kv.first); it != update_output_map.end())
                    update_dag_outputs.push_back(it->second);
            }

            if (updating_command_index_dag_node)
            {
                update_dag_outputs.push_back(updating_command_index_dag_node);
                stage.affected_rows_counting.updating_command_index_column_name = updating_command_index_dag_node->result_name;
            }

            actions_chain.addStep(
                std::make_unique<ActionsChainStep>(std::move(update_actions)));
        }

        /// 6. Build initial step if chain is empty (needed for first stage).
        ///    Use only the columns from output_columns (matching the old
        ///    path which uses syntax_result->required_source_columns).
        ///    Using all input_columns would prevent finalize from pruning
        ///    the identity DAG and cause reading unnecessary columns.
        if (i == 0 && actions_chain.getStepsSize() == 0)
        {
            ColumnsWithTypeAndName initial_columns;
            for (const auto & col : input_columns)
                if (stage.output_columns.contains(col.name))
                    initial_columns.push_back(col);

            auto initial_actions = std::make_shared<ActionsAndProjectInputsFlag>();
            initial_actions->dag = ActionsDAG(initial_columns);
            actions_chain.addStep(
                std::make_unique<ActionsChainStep>(std::move(initial_actions)));
        }

        /// 7. Build projection step - keep only output_columns.
        {
            auto available_columns_for_proj = actions_chain.getStepsSize() > 0
                ? actions_chain.getLastStepAvailableOutputColumns()
                : input_columns;

            ActionsDAG proj_dag(available_columns_for_proj);
            ActionsDAG::NodeRawConstPtrs proj_outputs;
            /// Iterate all_columns (metadata order) for deterministic output
            /// ordering.  Consumers like EmbeddedRocksDBSink expect columns
            /// in the table's metadata order.
            NameSet added_proj;
            for (const auto & col : all_columns)
            {
                if (stage.output_columns.contains(col.name))
                {
                    proj_outputs.push_back(&proj_dag.findInOutputs(col.name));
                    added_proj.insert(col.name);
                }
            }
            /// Add any output columns not in all_columns (e.g. virtual columns).
            for (const auto & name : stage.output_columns)
                if (!added_proj.contains(name))
                    proj_outputs.push_back(&proj_dag.findInOutputs(name));
            proj_dag.getOutputs() = std::move(proj_outputs);

            auto proj_actions = std::make_shared<ActionsAndProjectInputsFlag>();
            proj_actions->dag = std::move(proj_dag);
            proj_actions->project_input = true;
            actions_chain.addStep(
                std::make_unique<ActionsChainStep>(std::move(proj_actions)));
        }

        actions_chain.finalize();

        /// ActionsChain::finalize unconditionally sets project_input = true
        /// for every step. But for on-fly mutation application, input columns
        /// like _part_offset (added by addPatchPartsColumns to the first reader)
        /// must pass through the first step of the first stage.  The old
        /// analyzer path (ExpressionActionsChain::finalize) only calls
        /// prependProjectInput starting from step 1, so the first step
        /// never gets project_input.  For later stages, all steps should
        /// keep project_input to avoid duplicate columns when the same
        /// column is updated across multiple stages.
        if (i == 0 && actions_chain.getStepsSize() > 0)
            actions_chain[0]->getActions()->project_input = false;

        if (stage.affected_rows_counting.needToCount())
            stage.affected_rows_counting.counter
                = std::make_shared<AffectedRowsCounter>(stage.affected_rows_counting.command_identifiers.size());

        /// 8. Store prepared sets (aliasing shared_ptr keeps planner_context alive).
        stage.new_prepared_sets = std::shared_ptr<PreparedSets>(
            planner_context, &planner_context->getPreparedSets());

        /// 9. Propagate required columns to previous stage.
        if (i > 0)
        {
            const auto & first_step = actions_chain.getSteps().front();
            for (const auto & col_name : first_step->getInputColumnNames())
                prepared_stages[i - 1].output_columns.insert(col_name);
        }

        /// The next stage is resolved only after this one, so its subquery can see a newer source snapshot.
        if (!dry_run && i > 0 && stage.new_prepared_sets && stage.new_prepared_sets->hasSubqueries())
            FailPointInjection::pauseFailPoint(FailPoints::mt_mutations_interpreter_pause_after_stage_set_resolution);

    }
}

MutationsInterpreter::Stage::Stage(ContextPtr) {}
MutationsInterpreter::Stage::~Stage() = default;
MutationsInterpreter::Stage::Stage(Stage &&) noexcept = default;
MutationsInterpreter::Stage & MutationsInterpreter::Stage::operator=(Stage &&) noexcept = default;

/// Plan the subqueries of the sets (IN subqueries) of a stage and add the sets that are not built yet
/// to `subqueries`. The mutation plan does not build them: see `addStreamsForLaterStages`.
static void planSubqueriesForSets(
    const PreparedSetsPtr & prepared_sets,
    const ContextPtr & context_,
    PreparedSets::Subqueries & subqueries,
    std::unordered_set<const FutureSetFromSubquery *> & seen_subqueries)
{
    if (!prepared_sets)
        return;

    for (auto & subquery : prepared_sets->getSubqueries())
    {
        if (subquery->get() || !seen_subqueries.insert(subquery.get()).second)
            continue;

        subqueries.push_back(subquery);

        /// Without a query tree the subquery is planned already.
        auto query_tree = subquery->detachQueryTree();
        if (!query_tree)
            continue;

        /// The set subquery is planned standalone with its own `GlobalPlannerContext`, so its
        /// table expressions must carry unique aliases. Otherwise two distinct table expressions
        /// exposing a column with the same name (e.g. `dummy` from `system.one` in
        /// `1 IN (SELECT 1 FROM (SELECT * FROM system.one))`) would both produce a bare column
        /// identifier and `GlobalPlannerContext::createColumnIdentifier` would throw
        /// "Column identifier ... is already registered". The regular planner path collects sets
        /// from an already-aliased query tree; here we re-apply the aliasing on the detached tree.
        createUniqueAliasesIfNecessary(query_tree, context_);

        auto subquery_options = SelectQueryOptions{}.subquery();
        /// The set is built by a pipeline of its own, so its plan must materialize the CTEs it reads.
        subquery_options.forceMaterializeCTE();
        subquery_options.ignore_limits = false;
        Planner subquery_planner(
            query_tree,
            subquery_options,
            std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{}));
        subquery_planner.buildQueryPlanIfNeeded();
        subquery->setQueryPlan(std::make_unique<QueryPlan>(std::move(subquery_planner).extractQueryPlan()));
    }
}

void MutationsInterpreter::Stage::AffectedRowsCounting::addAffectedRowsTo(AffectedRowsByMutationCommandsMap & affected_rows) const
{
    if (!needToCount())
        return;

    /// The index 0 counts the rows not affected by any command.
    const auto & rows_by_command_index = counter->get();
    for (size_t i = 0; i < command_identifiers.size(); ++i)
        addAffectedRows(affected_rows, command_identifiers[i], rows_by_command_index[i + 1]);
}

AffectedRowsByMutationCommandsMap MutationsInterpreter::getAffectedRows() const
{
    AffectedRowsByMutationCommandsMap result;
    for (const auto & stage : stages)
        stage.affected_rows_counting.addAffectedRowsTo(result);
    return result;
}

ASTPtr MutationsInterpreter::getCountedUpdateCondition(const Stage & stage) const
{
    ASTPtr condition = stage.affected_rows_counting.update_condition;
    if (!condition)
        return nullptr;

    /// The rows deleted by a lightweight delete stay in the part with `_row_exists = 0`, unless the deleted mask
    /// is applied while reading the part. Such rows are updated, but they are not counted.
    /// The mask is either persisted in the part or stored in patch parts.
    const auto part = source.getMergeTreeDataPart();
    const auto & alter_conversions = source.getAlterConversions();
    const bool has_lightweight_delete = part
        && (part->hasLightweightDelete() || (alter_conversions && alter_conversions->hasLightweightDelete()));
    if (deleted_mask_updated || (!settings.apply_deleted_mask && has_lightweight_delete))
        condition = makeASTOperator("and", std::move(condition), make_intrusive<ASTIdentifier>(RowExistsColumn::name));

    return condition;
}

std::optional<ActionsDAG> MutationsInterpreter::createFilterDAGForStage(const Stage & stage)
{
    const auto & names = stage.filter_column_names;
    if (names.empty())
        return std::nullopt;

    ActionsDAG::NodeRawConstPtrs nodes(names.size());
    const auto & chain_steps = stage.new_actions_chain->getSteps();
    for (size_t i = 0; i < names.size(); ++i)
        nodes[i] = &chain_steps[i]->getActions()->dag.findInOutputs(names[i]);

    return ActionsDAG::buildFilterActionsDAG(nodes);
}

void MutationsInterpreter::Source::read(
    Stage & first_stage,
    QueryPlan & plan,
    const StorageMetadataPtr & snapshot_,
    const ContextPtr & context_,
    const Settings & mutation_settings) const
{
    Names required_columns;
    const auto & first_step = first_stage.new_actions_chain->getSteps().front();
    for (const auto & col_name : first_step->getInputColumnNames())
        required_columns.push_back(col_name);

    /// When all expressions are constants/scalar subqueries (e.g.
    /// UPDATE c0 = (), c1 = 2 WHERE EXISTS(SELECT 1)), no table
    /// columns are required.  We still need to read at least one
    /// column to determine the number of rows.  Pick the smallest
    /// column, as the query analysis that preceded the analyzer did
    /// (TreeRewriter::collectUsedColumns).
    if (required_columns.empty())
    {
        auto all_physical = snapshot_->getColumns().getAllPhysical();
        if (!all_physical.empty())
            required_columns.push_back(ExpressionActions::getSmallestColumn(all_physical).name);
    }

    auto storage_snapshot = getStorageSnapshot(snapshot_, context_, mutation_settings.can_execute);

    if (!mutation_settings.can_execute)
    {
        auto header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(required_columns));
        auto callback = []()
        {
            return DB::Exception(ErrorCodes::LOGICAL_ERROR, "Cannot execute a mutation because can_execute flag set to false");
        };

        Pipe pipe(std::make_shared<ThrowingExceptionSource>(header, callback));

        auto read_from_pipe = std::make_unique<ReadFromPreparedSource>(std::move(pipe));
        plan.addStep(std::move(read_from_pipe));
        return;
    }

    if (data)
    {
        createReadFromPartStep(
            MergeTreeSequentialSourceType::Mutation,
            plan,
            *data,
            storage_snapshot,
            RangesInDataPart(part),
            alter_conversions,
            nullptr,
            required_columns,
            nullptr,
            mutation_settings.apply_deleted_mask,
            createFilterDAGForStage(first_stage),
            false,
            /*allow_remote_fs_prefetch=*/ canPrefetchInMergeOrMutation(*data, {part}, required_columns, context_),
            context_,
            getLogger("MutationsInterpreter"));
    }
    else
    {
        auto select = make_intrusive<ASTSelectQuery>();
        std::shared_ptr<const ActionsDAG> filter_actions_dag;

        select->setExpression(ASTSelectQuery::Expression::SELECT, make_intrusive<ASTExpressionList>());
        for (const auto & column_name : first_stage.output_columns)
            select->select()->children.push_back(make_intrusive<ASTIdentifier>(column_name));

        /// Don't let select list be empty.
        if (select->select()->children.empty())
            select->select()->children.push_back(make_intrusive<ASTLiteral>(Field(0)));

        if (!first_stage.filters.empty())
        {
            ASTPtr where_expression;

            if (first_stage.filters.size() == 1)
            {
                where_expression = first_stage.filters[0];
            }
            else
            {
                auto coalesced_predicates = make_intrusive<ASTFunction>();
                coalesced_predicates->name = "and";
                coalesced_predicates->arguments = make_intrusive<ASTExpressionList>();
                coalesced_predicates->children.push_back(coalesced_predicates->arguments);
                coalesced_predicates->arguments->children = first_stage.filters;
                where_expression = std::move(coalesced_predicates);
            }

            select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where_expression));

            if (auto filter = createFilterDAGForStage(first_stage))
                filter_actions_dag = std::make_shared<ActionsDAG>(std::move(*filter));
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to create filter DAG for stage with non-empty filters");
        }

        SelectQueryInfo query_info;
        query_info.query = std::move(select);
        query_info.filter_actions_dag = std::move(filter_actions_dag);

        size_t max_block_size = context_->getSettingsRef()[Setting::max_block_size];
        storage->read(plan, required_columns, storage_snapshot, query_info, context_, QueryProcessingStage::FetchColumns, max_block_size, mutation_settings.max_threads);

        if (!plan.isInitialized())
        {
            /// It may be possible when there is nothing to read from storage.
            auto header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(required_columns));
            auto read_from_pipe = std::make_unique<ReadFromPreparedSource>(Pipe(std::make_shared<NullSource>(header)));
            plan.addStep(std::move(read_from_pipe));
        }
    }
}

void MutationsInterpreter::initQueryPlan(Stage & first_stage, QueryPlan & plan)
{
    // Mutations are not using concurrency control now. Queries, merges and mutations running together could lead to CPU overcommit.
    // TODO(serxa): Enable concurrency control for mutation queries and mutations. This should be done after CPU scheduler introduction.
    plan.setConcurrencyControl(false);

    source.read(first_stage, plan, metadata_snapshot, context, settings);
}

MutationsInterpreter::RowMaskSetUnion MutationsInterpreter::tryUniteRowMaskSets(
    const std::vector<Stage> & prepared_stages, const Block & input_header) const
{
    if (!settings.unite_row_mask_sets || !settings.can_execute || settings.apply_on_fly_for_read
        || settings.return_all_columns || settings.return_mutated_rows || settings.apply_deleted_mask
        || !source.isMutatingDataPart() || commands.size() < 2)
        return {};
    if (std::ranges::any_of(prepared_stages, [](const auto & stage) { return stage.affected_rows_counting.needToCount(); }))
        return {};

    const auto & query_settings = context->getSettingsRef();
    const ExpressionActionsSettings actions_settings(context);
    const size_t max_rows_in_set = query_settings[Setting::max_rows_in_set];
    const size_t max_bytes_in_set = query_settings[Setting::max_bytes_in_set];

    constexpr size_t max_actions = 8192;
    constexpr size_t max_nodes = 65536;
    constexpr size_t max_header_columns = 65536;
    constexpr size_t max_key_columns = 4;
    constexpr size_t max_key_bytes = 32;
    const size_t max_input_rows = settings.row_mask_set_union_source_rows;
    const size_t max_input_bytes = settings.row_mask_set_union_source_key_bytes;
    const size_t max_ready_set_groups = settings.row_mask_set_union_groups;
    if (!max_input_rows || !max_input_bytes || !max_ready_set_groups)
        return {};
    using Node = ActionsDAG::Node;
    using ActionType = ActionsDAG::ActionType;

    struct ReadySetGroup
    {
        ActionsDAG::NodeRawConstPtrs keys;
        const Node * in = nullptr;
        const Node * conditional = nullptr;
        const Node * tuple = nullptr;
        const Node * zero = nullptr;
        const Node * guard_and = nullptr;
        const Node * guard_equals = nullptr;
        const Node * guard_input = nullptr;
        const Node * guard_constant = nullptr;
        size_t key_bytes = 0;
        VectorWithMemoryTracking<FutureSetPtr> futures;
    };

    const auto is_function = [](const Node * node, std::string_view name, size_t arguments)
    {
        return node->type == ActionType::FUNCTION && node->function_base
            && node->function_base->getName() == name && node->children.size() == arguments;
    };
    const auto is_mask_input = [](const Node * node)
    {
        return node->type == ActionType::INPUT && node->result_name == RowExistsColumn::name
            && node->result_type->equals(*RowExistsColumn::type);
    };

    size_t actions = 0;
    size_t nodes = 0;
    size_t header_columns = 0;
    size_t current_columns = input_header.columns();
    size_t updates = 0;
    size_t input_rows = 0;
    size_t key_bytes = 0;
    ActionsDAG::NodeRawConstPtrs keys;
    const Node * first_in = nullptr;
    const Node * first_if = nullptr;
    const Node * first_tuple = nullptr;
    const Node * first_zero = nullptr;
    const Node * first_guard_and = nullptr;
    const Node * first_guard_equals = nullptr;
    const Node * first_guard_input = nullptr;
    const Node * first_guard_constant = nullptr;
    VectorWithMemoryTracking<const FutureSetFromTuple *> literal_sets;
    VectorWithMemoryTracking<FutureSetPtr> subquery_sets;
    std::vector<ReadySetGroup> ready_set_groups;
    const auto & physical_columns = source.getMergeTreeDataPart()->getColumns();

    for (size_t stage_index = 0; stage_index < prepared_stages.size(); ++stage_index)
    {
        const auto & stage = prepared_stages[stage_index];
        if (!stage.filters.empty() || !stage.filter_column_names.empty() || stage.is_readonly || stage.affects_all_columns
            || stage.mutation_version != commands.front().mutation_version)
            return {};
        std::unordered_set<const FutureSetFromSubquery *> prepared_subqueries;
        if (stage.new_prepared_sets)
        {
            for (const auto & subquery : stage.new_prepared_sets->getSubqueries())
            {
                if (!subquery || subquery->hasExternalTable() || subquery->isMutableDuringQuery())
                    return {};
                prepared_subqueries.insert(subquery.get());
            }
        }
        std::unordered_set<const FutureSetFromSubquery *> used_subqueries;
        if (!stage.column_to_updated.empty())
        {
            if (stage.column_to_updated.size() != 1 || !stage.column_to_updated.contains(RowExistsColumn::name))
                return {};
            ++updates;
        }
        else if (stage_index != 0)
            return {};

        size_t stage_updates = 0;
        for (const auto & step : stage.new_actions_chain->getSteps())
        {
            const auto & dag = step->getActions()->dag;
            if (++actions > max_actions || dag.hasArrayJoin() || dag.hasCorrelatedColumns()
                || dag.hasNonDeterministicOrStatefulFunctions())
                return {};
            const size_t extra_inputs = step->getActions()->project_input ? current_columns : 0;
            if (dag.getNodes().size() > max_nodes - nodes || extra_inputs > max_nodes - nodes - dag.getNodes().size())
                return {};
            nodes += dag.getNodes().size() + extra_inputs;
            const size_t next_columns = dag.getOutputs().size() + (step->getActions()->project_input ? 0 : current_columns);
            if (current_columns > max_header_columns - header_columns
                || next_columns > max_header_columns - header_columns - current_columns)
                return {};
            header_columns += current_columns + next_columns;
            current_columns = next_columns;

            UnorderedSetWithMemoryTracking<const Node *> covered;
            VectorWithMemoryTracking<const Node *> pending;
            const Node * subquery_rhs = nullptr;
            for (const auto * output : dag.getOutputs())
            {
                pending.push_back(output);
                const auto * value = output->getWithoutAlias();
                if (value->type == ActionType::INPUT && output->result_name == value->result_name
                    && output->result_type->equals(*value->result_type))
                    continue;
                if (stage.column_to_updated.empty() || output->result_name != RowExistsColumn::name
                    || !output->result_type->equals(*RowExistsColumn::type) || ++stage_updates != 1)
                    return {};

                /// Only the identity cast generated around the mask assignment is removable.
                if (is_function(value, "_CAST", 2))
                {
                    const auto * target = value->children[1]->getWithoutAlias();
                    if (!value->result_type->equals(*RowExistsColumn::type)
                        || !value->children[0]->result_type->equals(*RowExistsColumn::type)
                        || target->type != ActionType::COLUMN || !target->column
                        || !WhichDataType(target->result_type).isString() || target->column->getField() != Field("UInt8"))
                        return {};
                    value = value->children[0]->getWithoutAlias();
                }
                if (!is_function(value, "if", 3) || !value->result_type->equals(*RowExistsColumn::type))
                    return {};
                const auto * condition = value->children[0]->getWithoutAlias();
                const auto * zero = value->children[1]->getWithoutAlias();
                const auto * old_mask = value->children[2]->getWithoutAlias();
                const Node * in_condition = condition;
                const Node * guard_and = nullptr;
                const Node * guard_equals = nullptr;
                const Node * guard_input = nullptr;
                const Node * guard_constant = nullptr;
                if (is_function(condition, "and", 2))
                {
                    guard_and = condition;
                    guard_equals = condition->children[0]->getWithoutAlias();
                    in_condition = condition->children[1]->getWithoutAlias();
                    if (!is_function(guard_equals, "equals", 2)
                        || !guard_equals->result_type->equals(*RowExistsColumn::type)
                        || !guard_and->result_type->equals(*RowExistsColumn::type))
                        return {};
                    guard_input = guard_equals->children[0]->getWithoutAlias();
                    guard_constant = guard_equals->children[1]->getWithoutAlias();
                    if (guard_input->type != ActionType::INPUT || guard_input->result_name == RowExistsColumn::name
                        || !WhichDataType(guard_input->result_type).isInteger()
                        || guard_constant->type != ActionType::COLUMN || !guard_constant->column
                        || !guard_constant->column->isConst()
                        || !guard_constant->result_type->equals(*guard_input->result_type))
                        return {};
                    const auto physical = physical_columns.tryGetByName(guard_input->result_name);
                    const auto metadata_column = metadata_snapshot->getColumns().tryGetPhysical(guard_input->result_name);
                    if (!physical || !metadata_column || !physical->type->equals(*guard_input->result_type)
                        || !metadata_column->type->equals(*guard_input->result_type))
                        return {};
                }
                if (!is_function(in_condition, "in", 2) || !in_condition->result_type->equals(*RowExistsColumn::type)
                    || zero->type != ActionType::COLUMN || !zero->column
                    || !zero->result_type->equals(*RowExistsColumn::type) || zero->column->getField() != Field(UInt64(0))
                    || !is_mask_input(old_mask))
                    return {};

                const auto * lhs = in_condition->children[0]->getWithoutAlias();
                const Node * tuple = nullptr;
                ActionsDAG::NodeRawConstPtrs current_keys;
                if (is_function(lhs, "tuple", lhs->children.size()))
                {
                    tuple = lhs;
                    current_keys = lhs->children;
                }
                else
                    current_keys.push_back(lhs);
                if (current_keys.empty() || current_keys.size() > max_key_columns)
                    return {};
                size_t current_key_bytes = 0;
                for (auto *& key : current_keys)
                {
                    key = key->getWithoutAlias();
                    if (key->type != ActionType::INPUT || key->result_name == RowExistsColumn::name
                        || !WhichDataType(key->result_type).isInteger())
                        return {};
                    const auto physical = physical_columns.tryGetByName(key->result_name);
                    const auto metadata_column = metadata_snapshot->getColumns().tryGetPhysical(key->result_name);
                    if (!physical || !metadata_column || !physical->type->equals(*key->result_type)
                        || !metadata_column->type->equals(*key->result_type))
                        return {};
                    current_key_bytes += key->result_type->getSizeOfValueInMemory();
                }
                if (current_key_bytes > max_key_bytes)
                    return {};

                const auto * rhs = in_condition->children[1]->getWithoutAlias();
                const auto * set_column = rhs->column ? typeid_cast<const ColumnSet *>(&rhs->column->getDataColumn()) : nullptr;
                if (rhs->type != ActionType::COLUMN || !WhichDataType(rhs->result_type).isSet() || !set_column)
                    return {};
                const auto future = set_column->getData();
                const auto * literal = dynamic_cast<const FutureSetFromTuple *>(future.get());
                if (literal)
                {
                    if (!subquery_sets.empty() || (stage.new_prepared_sets && stage.new_prepared_sets->hasSubqueries()))
                        return {};
                    const auto set = literal->get();
                    if (!set || future->isMutableDuringQuery() || !set->isCreated() || set->isTruncated()
                        || set->getTotalRowCount() == 0 || set->getSpillScope()
                        || set->getDataTypes().size() != current_keys.size() || set->getElementsTypes().size() != current_keys.size())
                        return {};
                    for (size_t i = 0; i < current_keys.size(); ++i)
                    {
                        if (!current_keys[i]->result_type->equals(*set->getDataTypes()[i])
                            || !current_keys[i]->result_type->equals(*set->getElementsTypes()[i]))
                            return {};
                    }
                    const auto rows = literal->getInputRowCount();
                    if (rows > max_input_rows - input_rows)
                        return {};
                    input_rows += rows;
                    if (input_rows > max_input_bytes / current_key_bytes)
                        return {};
                    literal_sets.push_back(literal);
                }
                else
                {
                    const auto * subquery = dynamic_cast<const FutureSetFromSubquery *>(future.get());
                    if (!subquery || !prepared_subqueries.contains(subquery) || subquery->hasExternalTable()
                        || future->isMutableDuringQuery() || !literal_sets.empty() || (tuple && current_keys.size() < 2))
                        return {};
                    subquery_sets.push_back(future);
                    subquery_rhs = rhs;
                    used_subqueries.insert(subquery);

                    const auto same_group = [&](const ReadySetGroup & group)
                    {
                        if (group.keys.size() != current_keys.size() || bool(group.tuple) != bool(tuple)
                            || bool(group.guard_and) != bool(guard_and))
                            return false;
                        if (guard_and && (group.guard_input->result_name != guard_input->result_name
                            || !group.guard_input->result_type->equals(*guard_input->result_type)
                            || !group.guard_constant->result_type->equals(*guard_constant->result_type)
                            || group.guard_constant->column->getField() != guard_constant->column->getField()))
                            return false;
                        for (size_t i = 0; i < current_keys.size(); ++i)
                        {
                            if (group.keys[i]->result_name != current_keys[i]->result_name
                                || !group.keys[i]->result_type->equals(*current_keys[i]->result_type))
                                return false;
                        }
                        return true;
                    };
                    auto group = std::find_if(ready_set_groups.begin(), ready_set_groups.end(), same_group);
                    if (group == ready_set_groups.end())
                    {
                        if (ready_set_groups.size() == max_ready_set_groups)
                            return {};
                        ready_set_groups.emplace_back();
                        group = ready_set_groups.end() - 1;
                        group->keys = current_keys;
                        group->in = in_condition;
                        group->conditional = value;
                        group->tuple = tuple;
                        group->zero = zero;
                        group->guard_and = guard_and;
                        group->guard_equals = guard_equals;
                        group->guard_input = guard_input;
                        group->guard_constant = guard_constant;
                        group->key_bytes = current_key_bytes;
                    }
                    group->futures.push_back(future);
                }
                if (first_in)
                {
                    if (literal || ready_set_groups.size() == 1)
                    {
                        if (keys.size() != current_keys.size() || bool(first_tuple) != bool(tuple)
                            || bool(first_guard_and) != bool(guard_and))
                            return {};
                        if (guard_and && (first_guard_input->result_name != guard_input->result_name
                            || !first_guard_input->result_type->equals(*guard_input->result_type)
                            || !first_guard_constant->result_type->equals(*guard_constant->result_type)
                            || first_guard_constant->column->getField() != guard_constant->column->getField()))
                            return {};
                        for (size_t i = 0; i < keys.size(); ++i)
                        {
                            if (keys[i]->result_name != current_keys[i]->result_name
                                || !keys[i]->result_type->equals(*current_keys[i]->result_type))
                                return {};
                        }
                    }
                }
                else
                {
                    keys = std::move(current_keys);
                    key_bytes = current_key_bytes;
                    first_in = in_condition;
                    first_if = value;
                    first_tuple = tuple;
                    first_zero = zero;
                    first_guard_and = guard_and;
                    first_guard_equals = guard_equals;
                    first_guard_input = guard_input;
                    first_guard_constant = guard_constant;
                }
            }

            /// Every executable node must belong to a proven identity or canonical mask expression.
            while (!pending.empty())
            {
                const auto * node = pending.back();
                pending.pop_back();
                if (covered.insert(node).second)
                    pending.insert(pending.end(), node->children.begin(), node->children.end());
            }
            for (const auto & node : dag.getNodes())
            {
                /// The planner marks a subquery RHS as non-deterministic. Only its already
                /// matched Set may bypass this check. Its original subquery still executes.
                if ((!node.isDeterministic() && &node != subquery_rhs)
                    || (node.type != ActionType::INPUT && !covered.contains(&node)))
                    return {};
            }
        }
        if (stage_updates != (stage.column_to_updated.empty() ? 0 : 1))
            return {};
        if (used_subqueries.size() != prepared_subqueries.size())
            return {};
    }
    if (updates != commands.size() || literal_sets.size() + subquery_sets.size() != updates || !first_in)
        return {};
    /// The eager path omits the original expressions. The deferred path prepares them first
    /// and checks the limits of each ready `Set` and replacement expression before dispatch.
    if (subquery_sets.empty() && (max_rows_in_set || max_bytes_in_set
        || actions_settings.max_temporary_columns || actions_settings.max_temporary_non_const_columns))
        return {};
    /// The eager path owns no Set dependencies. The deferred path keeps all of them.
    if (subquery_sets.empty() && std::ranges::any_of(prepared_stages, [](const auto & stage)
        { return stage.new_prepared_sets && stage.new_prepared_sets->hasSubqueries(); }))
        return {};

    /// Preserve original header validation, including inputs consumed by intermediate projections.
    Block expected_header = input_header;
    for (const auto & stage : prepared_stages)
    {
        for (const auto & step : stage.new_actions_chain->getSteps())
        {
            auto dag = step->getActions()->dag.clone();
            if (step->getActions()->project_input)
                dag.appendInputsForUnusedColumns(expected_header);
            expected_header = dag.updateHeader(expected_header);
        }
    }

    UnorderedSetWithMemoryTracking<std::string_view> inputs;
    for (const auto & column : input_header)
    {
        if (!inputs.insert(column.name).second)
            return {};
    }
    if (!inputs.contains(RowExistsColumn::name))
        return {};
    for (const auto & column : expected_header)
    {
        const auto * input = input_header.findByName(column.name);
        if (!input || !input->type->equals(*column.type))
            return {};
    }

    /// All cheap admission checks precede materializing any original Set's explicit elements.
    ColumnsWithTypeAndName set_header;
    for (const auto * key : keys)
    {
        const auto * input = input_header.findByName(key->result_name);
        if (!input || !input->type->equals(*key->result_type))
            return {};
        set_header.emplace_back(key->result_type->createColumn(), key->result_type, key->result_name);
    }
    if (first_guard_input)
    {
        const auto * input = input_header.findByName(first_guard_input->result_name);
        if (!input || !input->type->equals(*first_guard_input->result_type))
            return {};
    }

    if (ready_set_groups.size() > 1)
    {
        if (std::ranges::none_of(ready_set_groups, [](const auto & group) { return group.futures.size() > 1; }))
            return {};

        struct ReadySetGroupPlan
        {
            ColumnsWithTypeAndName header;
            VectorWithMemoryTracking<FutureSetPtr> futures;
            FunctionBasePtr tuple_function;
            FunctionBasePtr in_function;
            FunctionBasePtr if_function;
            FunctionBasePtr guard_and_function;
            FunctionBasePtr guard_equals_function;
            String guard_name;
            ColumnConstPtr guard_column;
            DataTypePtr guard_type;
            ColumnConstPtr zero_column;
            DataTypePtr zero_type;
            size_t key_bytes = 0;
        };
        std::vector<ReadySetGroupPlan> plans;
        plans.reserve(ready_set_groups.size());
        for (auto & group : ready_set_groups)
        {
            ReadySetGroupPlan group_plan;
            for (const auto * key : group.keys)
            {
                const auto * input = input_header.findByName(key->result_name);
                if (!input || !input->type->equals(*key->result_type))
                    return {};
                group_plan.header.emplace_back(key->result_type->createColumn(), key->result_type, key->result_name);
            }
            if (group.guard_input)
            {
                const auto * input = input_header.findByName(group.guard_input->result_name);
                if (!input || !input->type->equals(*group.guard_input->result_type))
                    return {};
                group_plan.guard_name = group.guard_input->result_name;
                group_plan.guard_column = group.guard_constant->column;
                group_plan.guard_type = group.guard_constant->result_type;
                group_plan.guard_and_function = group.guard_and->function_base;
                group_plan.guard_equals_function = group.guard_equals->function_base;
            }
            group_plan.futures = std::move(group.futures);
            group_plan.tuple_function = group.tuple ? group.tuple->function_base : nullptr;
            group_plan.in_function = group.in->function_base;
            group_plan.if_function = group.conditional->function_base;
            group_plan.zero_column = group.zero->column;
            group_plan.zero_type = group.zero->result_type;
            group_plan.key_bytes = group.key_bytes;
            plans.push_back(std::move(group_plan));
        }

        return {.after_sets = [input_header, output_header = std::move(expected_header), group_plans = std::move(plans),
            max_rows = max_input_rows, max_bytes = max_input_bytes,
            max_set_rows = max_rows_in_set, max_set_bytes = max_bytes_in_set]() -> std::optional<ActionsDAG>
        {
            /// Preflight the aggregate source payload before copying any `Set`. Rejections use all original actions.
            std::vector<VectorWithMemoryTracking<SetPtr>> source_sets;
            std::vector<size_t> group_rows;
            source_sets.reserve(group_plans.size());
            group_rows.reserve(group_plans.size());
            size_t remaining_rows = max_rows;
            size_t remaining_bytes = max_bytes;
            for (const auto & group : group_plans)
            {
                auto & sets = source_sets.emplace_back();
                sets.reserve(group.futures.size());
                size_t rows_in_group = 0;
                for (const auto & future : group.futures)
                {
                    auto set = future->get();
                    if (!set)
                        return {};
                    const size_t rows = set->getTotalRowCount();
                    if (!rows || rows > remaining_rows || rows > remaining_bytes / group.key_bytes)
                        return {};
                    remaining_rows -= rows;
                    remaining_bytes -= rows * group.key_bytes;
                    rows_in_group += rows;
                    sets.push_back(std::move(set));
                }
                group_rows.push_back(rows_in_group);
            }

            std::vector<SetPtr> union_sets;
            union_sets.reserve(group_plans.size());
            remaining_rows = max_rows;
            for (size_t i = 0; i < group_plans.size(); ++i)
            {
                auto united = Set::tryUniteReadyFixedWidthSets(
                    source_sets[i], group_plans[i].header, remaining_rows, max_set_rows, max_set_bytes);
                if (!united)
                    return {};
                if ((max_set_rows && united->getTotalRowCount() > max_set_rows)
                    || (max_set_bytes && united->getTotalByteCount() > max_set_bytes))
                    return {};
                union_sets.push_back(std::move(united));
                remaining_rows -= group_rows[i];
            }

            ActionsDAG united;
            UnorderedMapWithMemoryTracking<std::string_view, const Node *> united_inputs;
            for (const auto & column : input_header)
                united_inputs.emplace(column.name, &united.addInput(column));

            size_t name_index = 0;
            const auto new_name = [&]()
            {
                String name;
                do
                {
                    name = "__row_mask_typed_union_" + std::to_string(name_index++);
                }
                while (united_inputs.contains(name));
                return name;
            };

            const Node * mask = united_inputs.at(RowExistsColumn::name);
            for (size_t i = 0; i < group_plans.size(); ++i)
            {
                const auto & group = group_plans[i];
                ActionsDAG::NodeRawConstPtrs united_keys;
                for (const auto & key : group.header)
                    united_keys.push_back(united_inputs.at(key.name));

                const Node * lhs = united_keys.front();
                if (group.tuple_function)
                    lhs = &united.addFunction(group.tuple_function, united_keys, new_name());

                /// A private hash prevents the serialized `Sets` registry from aliasing an original predicate.
                const auto uuid = UUIDHelpers::generateV4();
                const FutureSet::Hash hash(UUIDHelpers::getLowBytes(uuid), UUIDHelpers::getHighBytes(uuid));
                auto future = std::make_shared<FutureSetFromStorage>(hash, nullptr, std::move(union_sets[i]), std::nullopt, false);
                const auto & rhs = united.addColumn(ColumnConst::create(ColumnSet::create(1, std::move(future)), 0),
                    std::make_shared<DataTypeSet>(), new_name());
                const Node * condition = &united.addFunction(group.in_function, {lhs, &rhs}, new_name());
                if (group.guard_and_function)
                {
                    const auto & guard_value = united.addColumn(group.guard_column, group.guard_type, new_name());
                    const auto & guard = united.addFunction(group.guard_equals_function,
                        {united_inputs.at(group.guard_name), &guard_value}, new_name());
                    condition = &united.addFunction(group.guard_and_function, {&guard, condition}, new_name());
                }
                const auto & zero = united.addColumn(group.zero_column, group.zero_type, new_name());
                mask = &united.addFunction(group.if_function, {condition, &zero, mask}, new_name());
            }

            const auto & output_mask = united.addAlias(*mask, RowExistsColumn::name);
            for (const auto & column : output_header)
                united.getOutputs().push_back(column.name == RowExistsColumn::name ? &output_mask : united_inputs.at(column.name));

            const auto actual_header = united.updateHeader(input_header);
            if (!blocksHaveEqualStructure(actual_header, output_header))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Grouped row-mask expression changed the mutation header");
            for (size_t i = 0; i < actual_header.columns(); ++i)
            {
                const auto * actual = typeid_cast<const ColumnConst *>(actual_header.getByPosition(i).column.get());
                const auto * expected = typeid_cast<const ColumnConst *>(output_header.getByPosition(i).column.get());
                if (actual && expected && &actual->getDataColumn() != &expected->getDataColumn()
                    && (actual_header.getByPosition(i).name != RowExistsColumn::name || actual->getField() != expected->getField()))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Grouped row-mask expression changed a constant mutation output");
            }
            return united;
        }};
    }

    auto make_actions = [input_header, output_header = std::move(expected_header), set_header,
        tuple_function = first_tuple ? first_tuple->function_base : nullptr,
        in_function = first_in->function_base, if_function = first_if->function_base,
        zero_column = first_zero->column, zero_type = first_zero->result_type,
        guard_and_function = first_guard_and ? first_guard_and->function_base : nullptr,
        guard_equals_function = first_guard_equals ? first_guard_equals->function_base : nullptr,
        guard_name = first_guard_input ? first_guard_input->result_name : String{},
        guard_column = first_guard_constant ? first_guard_constant->column : nullptr,
        guard_type = first_guard_constant ? first_guard_constant->result_type : nullptr](SetPtr union_set)
    {
        ActionsDAG united;
        UnorderedMapWithMemoryTracking<std::string_view, const Node *> united_inputs;
        for (const auto & column : input_header)
            united_inputs.emplace(column.name, &united.addInput(column));

        ActionsDAG::NodeRawConstPtrs united_keys;
        for (const auto & key : set_header)
            united_keys.push_back(united_inputs.at(key.name));

        /// A private hash prevents the serialized Sets registry from aliasing an original predicate.
        const auto uuid = UUIDHelpers::generateV4();
        const FutureSet::Hash hash(UUIDHelpers::getLowBytes(uuid), UUIDHelpers::getHighBytes(uuid));
        auto future = std::make_shared<FutureSetFromStorage>(hash, nullptr, std::move(union_set), std::nullopt, false);
        size_t name_index = 0;
        const auto new_name = [&]()
        {
            String name;
            do
            {
                name = "__row_mask_typed_union_" + std::to_string(name_index++);
            }
            while (united_inputs.contains(name));
            return name;
        };
        const Node * lhs = united_keys.front();
        if (tuple_function)
            lhs = &united.addFunction(tuple_function, united_keys, new_name());
        const auto & rhs = united.addColumn(ColumnConst::create(ColumnSet::create(1, std::move(future)), 0),
            std::make_shared<DataTypeSet>(), new_name());
        const Node * condition = &united.addFunction(in_function, {lhs, &rhs}, new_name());
        if (guard_and_function)
        {
            const auto & guard_value = united.addColumn(guard_column, guard_type, new_name());
            const auto & guard = united.addFunction(
                guard_equals_function, {united_inputs.at(guard_name), &guard_value}, new_name());
            condition = &united.addFunction(guard_and_function, {&guard, condition}, new_name());
        }
        const auto & zero = united.addColumn(zero_column, zero_type, new_name());
        const auto & mask = united.addFunction(if_function, {condition, &zero, united_inputs.at(RowExistsColumn::name)}, new_name());
        const auto & output_mask = united.addAlias(mask, RowExistsColumn::name);
        for (const auto & column : output_header)
            united.getOutputs().push_back(column.name == RowExistsColumn::name ? &output_mask : united_inputs.at(column.name));

        const auto actual_header = united.updateHeader(input_header);
        if (!blocksHaveEqualStructure(actual_header, output_header))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "United row-mask expression changed the mutation header");
        for (size_t i = 0; i < actual_header.columns(); ++i)
        {
            const auto * actual = typeid_cast<const ColumnConst *>(actual_header.getByPosition(i).column.get());
            const auto * expected = typeid_cast<const ColumnConst *>(output_header.getByPosition(i).column.get());
            if (actual && expected && &actual->getDataColumn() != &expected->getDataColumn()
                && (actual_header.getByPosition(i).name != RowExistsColumn::name || actual->getField() != expected->getField()))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "United row-mask expression changed a constant mutation output");
        }
        return united;
    };

    if (!subquery_sets.empty())
    {
        return {.after_sets = [futures = std::move(subquery_sets), header = std::move(set_header),
            build_actions = std::move(make_actions), max_rows = max_input_rows,
            max_bytes = max_input_bytes, key_bytes,
            max_set_rows = max_rows_in_set, max_set_bytes = max_bytes_in_set]() -> std::optional<ActionsDAG>
        {
            VectorWithMemoryTracking<SetPtr> sets;
            sets.reserve(futures.size());
            size_t remaining_rows = max_rows;
            size_t remaining_bytes = max_bytes;
            for (const auto & future : futures)
            {
                auto set = future->get();
                if (!set)
                    return {};
                const size_t rows = set->getTotalRowCount();
                if (!rows || rows > remaining_rows || rows > remaining_bytes / key_bytes)
                    return {};
                remaining_rows -= rows;
                remaining_bytes -= rows * key_bytes;
                sets.push_back(std::move(set));
            }
            auto union_set = Set::tryUniteReadyFixedWidthSets(sets, header, max_rows, max_set_rows, max_set_bytes);
            if (!union_set)
                return {};
            if ((max_set_rows && union_set->getTotalRowCount() > max_set_rows)
                || (max_set_bytes && union_set->getTotalByteCount() > max_set_bytes))
                return {};
            return build_actions(std::move(union_set));
        }};
    }

    if (!hasRowMaskUnionHeadroom(input_rows * key_bytes))
        return {};

    auto union_set = std::make_shared<Set>(
        SizeLimits(max_input_rows, 0, OverflowMode::THROW), 0, literal_sets.front()->get()->transformNullIn());
    union_set->setHeader(set_header);
    if (!union_set->hasRoomForFixedWidthInsert(input_rows, input_rows * key_bytes, false))
        return {};
    for (const auto * literal : literal_sets)
        union_set->insertFromColumns(literal->getKeyColumns());
    union_set->finishInsert();
    return {.immediate = make_actions(std::move(union_set))};
}

QueryPipelineBuilder MutationsInterpreter::addStreamsForLaterStages(const std::vector<Stage> & prepared_stages, QueryPlan & plan) const
{
    /// Keep the original stage-specific Set gates even when the mutation actions are replaced.
    std::vector<PreparedSets::Subqueries> subqueries_per_stage;
    std::unordered_set<const FutureSetFromSubquery *> seen_subqueries;
    subqueries_per_stage.reserve(prepared_stages.size());
    for (const Stage & stage : prepared_stages)
    {
        for (const auto & step : stage.new_actions_chain->getSteps())
        {
            if (step->getActions()->dag.hasArrayJoin())
                throw Exception(ErrorCodes::UNEXPECTED_EXPRESSION, "arrayJoin is not allowed in mutations");
        }
        planSubqueriesForSets(stage.new_prepared_sets, context, subqueries_per_stage.emplace_back(), seen_subqueries);
    }

    auto united_sets = tryUniteRowMaskSets(prepared_stages, *plan.getCurrentHeader());
    const bool unite_sets = united_sets.immediate.has_value();
    const bool defer_union = bool(united_sets.after_sets);
    if (unite_sets)
        plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(*united_sets.immediate)));
    else if (defer_union)
    {
        VectorWithMemoryTracking<ActionsDAG> actions;
        auto header = plan.getCurrentHeader();
        for (const auto & stage : prepared_stages)
        {
            for (const auto & step : stage.new_actions_chain->getSteps())
            {
                auto dag = step->getActions()->dag.clone();
                if (step->getActions()->project_input)
                    dag.appendInputsForUnusedColumns(*header);
                header = std::make_shared<const Block>(dag.updateHeader(*header));
                actions.push_back(std::move(dag));
            }
        }
        plan.addStep(std::make_unique<RowMaskActionsBatchStep>(
            plan.getCurrentHeader(), std::move(actions), std::move(united_sets.after_sets)));
    }
    else
    {
        for (const Stage & stage : prepared_stages)
        {
            const auto & chain_steps = stage.new_actions_chain->getSteps();
            for (size_t i = 0; i < chain_steps.size(); ++i)
            {
                const auto & step = chain_steps[i];
                if (step->getActions()->dag.hasArrayJoin())
                    throw Exception(ErrorCodes::UNEXPECTED_EXPRESSION, "arrayJoin is not allowed in mutations");

                auto dag = step->getActions()->dag.clone();
                if (step->getActions()->project_input)
                    dag.appendInputsForUnusedColumns(*plan.getCurrentHeader());

                const auto & affected_rows_counting = stage.affected_rows_counting;
                if (i < stage.filter_column_names.size() && affected_rows_counting.needToCountDeletedRows())
                {
                    /// Calculate the filter, count the rows deleted by each filter, and only then remove them.
                    plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(dag)));
                    plan.addStep(std::make_unique<CountAffectedRowsStep>(
                        plan.getCurrentHeader(), affected_rows_counting.deleting_command_index_column_name, affected_rows_counting.counter));
                    plan.addStep(std::make_unique<FilterStep>(
                        plan.getCurrentHeader(), ActionsDAG(plan.getCurrentHeader()->getColumnsWithTypeAndName()),
                        stage.filter_column_names[i], false));
                }
                else if (i < stage.filter_column_names.size())
                    plan.addStep(std::make_unique<FilterStep>(
                        plan.getCurrentHeader(), std::move(dag),
                        stage.filter_column_names[i], false));
                else
                    plan.addStep(std::make_unique<ExpressionStep>(
                        plan.getCurrentHeader(), std::move(dag)));

                /// The update step follows the filter step, count the rows updated by it.
                if (i == stage.filter_column_names.size() && affected_rows_counting.needToCountUpdatedRows())
                    plan.addStep(std::make_unique<CountAffectedRowsStep>(
                        plan.getCurrentHeader(), affected_rows_counting.updating_command_index_column_name, affected_rows_counting.counter));
            }
        }
    }

    /// The stages of the mutation plan must keep their shape, so the plan is not optimized.
    QueryPlanOptimizationSettings do_not_optimize_plan_settings(context);
    do_not_optimize_plan_settings.optimize_plan = false;
    auto builder = plan.buildQueryPipeline(do_not_optimize_plan_settings, BuildQueryPipelineSettings(context));

    /// The set subqueries are ordinary reads, so they are not in the plan: each set is built by a pipeline
    /// of its own, from a fully optimized plan (e.g. its filter moves to `PREWHERE`), before any row reaches
    /// the stages. A set that the read has already built for index analysis is skipped.
    /// Each stage has sets of its own, so two stages can have different sets with the same key in the
    /// `PreparedSetsCache`. If they are built at the same time, the second one waits for the first in the
    /// same executor, which a mutation runs with one thread. So the sets of each stage get their own
    /// `CreatingSets`: an outer one builds its sets before the inner one starts.
    for (auto & subqueries : subqueries_per_stage)
        if (!subqueries.empty())
            builder = addCreatingSetsTransform(std::move(builder), std::move(subqueries), context);

    auto pipeline = std::move(*builder);

    if (unite_sets)
    {
        ProfileEvents::increment(ProfileEvents::RowMaskTypedSetUnionBatches);
        LOG_TRACE(logger, "United typed row-mask Sets for part {} (commands {})",
            source.getMergeTreeDataPart()->name, commands.size());
    }
    else if (defer_union)
    {
        LOG_TRACE(logger, "Prepared a ready-Set row-mask union candidate for part {} (commands {})",
            source.getMergeTreeDataPart()->name, commands.size());
    }

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<MaterializingTransform>(header);
    });

    return pipeline;
}

namespace
{

/// Collects the names of the columns read from `table_node` in the resolved `node`, including the ones read
/// by the definitions of `ALIAS` columns, which are computed on read. Subqueries are not entered: they are
/// refused separately.
void collectColumnsReadFromTable(const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_node, NameSet & column_names)
{
    if (!node || node->getNodeType() == QueryTreeNodeType::QUERY || node->getNodeType() == QueryTreeNodeType::UNION)
        return;

    if (const auto * column_node = node->as<ColumnNode>(); column_node && column_node->getColumnSourceOrNull() == table_node)
        column_names.insert(column_node->getColumnName());

    for (const auto & child : node->getChildren())
        collectColumnsReadFromTable(child, table_node, column_names);
}

}

/// Virtual columns declared with `deterministic = false` (`_table`, `_database`, `_disk_name`, ...)
/// are constants on one server, but replicas of the same table may have different local names or
/// disks, so a mutation that reads them would produce different parts on different replicas.
/// The expressions of the mutation are resolved by the analyzer the same way they are when the mutation
/// is executed, so a virtual column is found however it is reached: qualified with the table name, through
/// an `ALIAS` column or its subcolumn, or through a `Nested` prefix assembled from `ALIAS` columns.
std::optional<String> MutationsInterpreter::findNonDeterministicVirtualColumn(
    const StoragePtr & storage,
    const MutationCommands & commands,
    ContextPtr context,
    StorageMetadataHandle metadata_snapshot)
{
    /// A real column with the same name shadows the virtual one and is deterministic.
    /// `_sample_factor` is non-deterministic only because of the `SAMPLE` clause of a `SELECT`; no `SAMPLE`
    /// reaches a mutation, so there it is always 1 on every replica. `_part_index` and `_part_starting_offset`
    /// depend on the set of parts read by a query, but a mutation reads every part on its own, so they are
    /// always 0.
    static const NameSet deterministic_in_mutations = {"_sample_factor", "_part_index", "_part_starting_offset"};

    if (!metadata_snapshot)
        metadata_snapshot = storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
    const auto & real_columns = metadata_snapshot->getColumns();
    NameSet nondeterministic_virtual_columns;
    for (const auto & virtual_column : metadata_snapshot->virtuals)
    {
        if (!virtual_column.deterministic && !deterministic_in_mutations.contains(virtual_column.name) && !real_columns.has(virtual_column.name))
            nondeterministic_virtual_columns.insert(virtual_column.name);
    }

    if (nondeterministic_virtual_columns.empty())
        return {};

    /// A mutation builds or rebuilds projections: the one named in `MATERIALIZE PROJECTION`, but also the ones that
    /// depend on the updated columns, the broken ones, or all of them with `lightweight_mutation_projection_mode =
    /// 'rebuild'`. A projection is calculated from the block read by the mutation, which carries the virtual columns
    /// as well, so a projection that reads a non-deterministic virtual column would differ between replicas. Which
    /// projections are rebuilt depends on the state of each part, so every projection is checked, unless the
    /// mutation only drops projections.
    NameSet dropped_projections;
    bool only_drops_projections = true;
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::DROP_PROJECTION)
            dropped_projections.insert(command.projection_name);
        else
            only_drops_projections = false;
    }

    if (!only_drops_projections)
    {
        for (const auto & projection : metadata_snapshot->getProjections())
        {
            if (dropped_projections.contains(projection.name))
                continue;
            for (const auto & column_name : projection.required_columns)
                if (nondeterministic_virtual_columns.contains(column_name))
                    return column_name;
        }
    }

    /// Each command is resolved in its own scope, the same way the commands are analyzed in separate stages
    /// when the mutation is executed, so an alias defined in one command cannot hide a virtual column read
    /// in another one.
    std::vector<ASTPtr> scopes;
    for (const auto & command : commands)
    {
        /// `MATERIALIZE COLUMN` evaluates the default expression of the column (`DEFAULT`, `MATERIALIZED`,
        /// or `EPHEMERAL`) inside the mutation and writes the result into the new part.
        if (command.type == MutationCommand::MATERIALIZE_COLUMN)
        {
            if (const auto * column = real_columns.tryGet(command.column_name); column && column->default_desc.expression)
            {
                ASTPtr expressions = make_intrusive<ASTExpressionList>();
                expressions->children.push_back(column->default_desc.expression->clone());
                scopes.push_back(std::move(expressions));
            }
            continue;
        }

        if (command.type != MutationCommand::UPDATE && command.type != MutationCommand::DELETE)
            continue;

        ASTPtr expressions = make_intrusive<ASTExpressionList>();
        auto alter = command.ast();
        if (alter->predicate)
            expressions->children.push_back(alter->predicate->clone());
        if (command.type == MutationCommand::UPDATE && alter->update_assignments)
            for (const auto & assignment : alter->update_assignments->children)
                expressions->children.push_back(assignment->as<ASTAssignment &>().expression()->clone());

        if (!expressions->children.empty())
            scopes.push_back(std::move(expressions));
    }

    auto storage_snapshot = storage->getStorageSnapshot(metadata_snapshot, context);

    /// How an identifier is resolved depends on the settings of name resolution: a compound identifier such as
    /// `t._table` on `analyzer_compatibility_prefer_alias_over_subcolumn`, and a bare identifier that is both
    /// an alias and a column (`UPDATE value = ('safe' AS _table) WHERE _table != ''`) on
    /// `prefer_column_name_to_alias`. The mutation is validated with the settings of the query, but executed
    /// with the settings of the background context, which may be different, so the interpretations of both
    /// are checked. An interpretation which is not used by either of them is not required to be well-typed.
    struct NameResolutionSettings
    {
        bool prefer_alias_over_subcolumn;
        bool prefer_column_name_to_alias;

        auto operator<=>(const NameResolutionSettings &) const = default;
    };

    auto get_name_resolution_settings = [](const ContextPtr & settings_context)
    {
        const auto & context_settings = settings_context->getSettingsRef();
        return NameResolutionSettings{
            .prefer_alias_over_subcolumn = context_settings[Setting::analyzer_compatibility_prefer_alias_over_subcolumn],
            .prefer_column_name_to_alias = context_settings[Setting::prefer_column_name_to_alias]};
    };

    std::set<NameResolutionSettings> name_resolution_settings_variants = {
        get_name_resolution_settings(context),
        get_name_resolution_settings(context->getBackgroundContext())};

    /// `EPHEMERAL` columns are not expanded by the analyzer, but their definitions may read virtual columns
    /// as well (`e String EPHEMERAL _database`), so they are resolved in turn, each one in its own scope.
    /// Column definitions cannot reference each other cyclically, and each one is resolved once.
    NameSet followed_ephemeral_columns;
    while (!scopes.empty())
    {
        NameSet read_columns;

        for (const auto & expressions : scopes)
        {
            for (const auto & name_resolution_settings : name_resolution_settings_variants)
            {
                auto analysis_context = Context::createCopy(context);
                /// Read table names in the mutation as written, like its execution does.
                analysis_context->setAllowCompoundTableIdentifierQualification(false);
                analysis_context->setSetting("analyzer_compatibility_prefer_alias_over_subcolumn", name_resolution_settings.prefer_alias_over_subcolumn);
                analysis_context->setSetting("prefer_column_name_to_alias", name_resolution_settings.prefer_column_name_to_alias);

                auto expression = buildQueryTree(expressions->clone(), analysis_context);
                /// The expressions are only analyzed, nothing is read, so the table is not locked.
                auto table_node = std::make_shared<TableNode>(storage, TableLockHolder{}, storage_snapshot);

                QueryAnalyzer query_analyzer(/*only_analyze=*/ true);
                query_analyzer.resolve(expression, table_node, analysis_context);

                collectColumnsReadFromTable(expression, table_node, read_columns);
            }
        }

        scopes.clear();
        for (const auto & name : read_columns)
        {
            if (nondeterministic_virtual_columns.contains(name))
                return name;

            auto column = real_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::Ephemeral, name);
            if (!column)
                continue;
            const auto * description = real_columns.tryGet(column->getNameInStorage());
            if (description && description->default_desc.expression && followed_ephemeral_columns.insert(description->name).second)
            {
                ASTPtr expressions = make_intrusive<ASTExpressionList>();
                expressions->children.push_back(description->default_desc.expression->clone());
                scopes.push_back(std::move(expressions));
            }
        }
    }

    return {};
}

void MutationsInterpreter::validateNonDeterministicMutationsForStorage(
    const StoragePtr & storage,
    const MutationCommands & commands,
    ContextPtr context)
{
    /// For Replicated* storages mutations cannot employ non-deterministic functions
    /// because that produces inconsistencies between replicas.
    if (!startsWith(storage->getName(), "Replicated") || context->getSettingsRef()[Setting::allow_nondeterministic_mutations])
        return;

    for (const auto & command : commands)
    {
        const auto nondeterministic_func_data = findFirstNonDeterministicFunction(command, context);
        if (nondeterministic_func_data.subquery)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "ALTER UPDATE/ALTER DELETE statement with subquery may be nondeterministic, "
                                                       "see allow_nondeterministic_mutations setting");

        if (nondeterministic_func_data.nondeterministic_function_name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The source storage is replicated so ALTER UPDATE/ALTER DELETE statements must use only deterministic functions. "
                "Function '{}' is non-deterministic", *nondeterministic_func_data.nondeterministic_function_name);
    }

    if (auto virtual_column_name = findNonDeterministicVirtualColumn(storage, commands, context))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The source storage is replicated so ALTER UPDATE/ALTER DELETE statements must use only deterministic expressions. "
            "Virtual column '{}', read by the mutation or by a projection it may rebuild, is non-deterministic: "
            "its value may differ between replicas, see allow_nondeterministic_mutations setting", *virtual_column_name);
}

void MutationsInterpreter::validate()
{
    validateNonDeterministicMutationsForStorage(source.getStorage(), commands, context);

    prepareQueryAffectedQueryTree(commands, source.getStorage(), context);

    QueryPlan plan;

    initQueryPlan(stages.front(), plan);
    auto pipeline = addStreamsForLaterStages(stages, plan);
}

QueryPipelineBuilder MutationsInterpreter::execute()
{
    if (!settings.can_execute)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot execute mutations interpreter because can_execute flag set to false");

    QueryPlan plan;
    initQueryPlan(stages.front(), plan);
    auto builder = addStreamsForLaterStages(stages, plan);

    /// Sometimes we update just part of columns (for example UPDATE mutation)
    /// in this case we don't read sorting key, so just we don't check anything.
    ///
    /// Check sort order only when mutating a single MergeTree part, which is read sequentially and is
    /// physically sorted by the sorting key. Other entry points (lightweight updates reading via
    /// `readFromPool`, `Iceberg` reading independently sorted files) aren't monotonic and skip the check.
    if (source.isMutatingDataPart())
    {
        if (auto sort_desc = getStorageSortDescriptionIfPossible(builder.getHeader()))
        {
            builder.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<CheckSortedTransform>(header, *sort_desc);
            });
        }
    }

    Block header = builder.getHeader();

    const bool rewrites_whole_part = settings.return_all_columns
        || std::any_of(
            stages.begin(),
            stages.end(),
            [](const Stage & stage) { return !stage.is_readonly && stage.affects_all_columns; });

    if (!rewrites_whole_part)
    {
        NameSet write_stage_columns;
        for (const auto & stage : stages)
        {
            if (stage.is_readonly)
                continue;

            for (const auto & [column_name, _] : stage.column_to_updated)
                write_stage_columns.insert(column_name);
        }

        /// Keep only write stage columns to avoid rewriting readonly stage columns whose data the
        /// mutation does not touch. A readonly stage only reads unchanged columns, so that indices,
        /// projections and TTL expressions can be recalculated.
        Block kept;
        for (const auto & column : header)
        {
            if (write_stage_columns.contains(column.name))
                kept.insert(column);
        }
        header = std::move(kept);
    }

    updated_header = std::make_unique<Block>(std::move(header));

    return builder;
}

std::vector<MutationActions> MutationsInterpreter::getMutationActions() const
{
    std::vector<MutationActions> result;
    for (const auto & stage : stages)
    {
        const auto & chain_steps = stage.new_actions_chain->getSteps();
        for (size_t i = 0; i < chain_steps.size(); ++i)
        {
            const auto & step = chain_steps[i];
            bool project_input = step->getActions()->project_input;
            if (i < stage.filter_column_names.size())
                result.push_back({step->getActions()->dag.clone(), stage.filter_column_names[i], project_input, stage.mutation_version});
            else
                result.push_back({step->getActions()->dag.clone(), "", project_input, stage.mutation_version});
        }
    }

    return result;
}

Block MutationsInterpreter::getUpdatedHeader() const
{
    // If it's an index/projection materialization, we don't write any data columns, thus empty header is used
    if (mutation_kind.mutation_kind == MutationKind::MUTATE_INDEX_STATISTICS_PROJECTION)
        return Block{};

    /// Not an empty header like the branch above: that would silently hardlink every column instead
    /// of writing the ones the mutation changed.
    if (!updated_header)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "getUpdatedHeader called before execute. It is a bug");

    return *updated_header;
}

const ColumnDependencies & MutationsInterpreter::getColumnDependencies() const
{
    return dependencies;
}

size_t evaluateMutationCommandsSize(
    const std::vector<MutationCommand> & commands, const StoragePtr & storage, ContextPtr context)
{
    return prepareQueryAffectedAST(commands, storage, context)->size();
}

std::optional<SortDescription> MutationsInterpreter::getStorageSortDescriptionIfPossible(const Block & header) const
{
    Names sort_columns = metadata_snapshot->getSortingKeyColumns();
    std::vector<bool> reverse_flags = metadata_snapshot->getSortingKeyReverseFlags();
    SortDescription sort_description;
    size_t sort_columns_size = sort_columns.size();
    sort_description.reserve(sort_columns_size);

    for (size_t i = 0; i < sort_columns_size; ++i)
    {
        if (header.has(sort_columns[i]))
        {
            if (!reverse_flags.empty() && reverse_flags[i])
                sort_description.emplace_back(sort_columns[i], -1, 1);
            else
                sort_description.emplace_back(sort_columns[i], 1, 1);
        }
        else
        {
            return {};
        }
    }

    return sort_description;
}

ASTPtr MutationsInterpreter::getPartitionAndPredicateExpressionForMutationCommand(
    const ASTAlterCommand * alter, const std::optional<NameSet> & resolved_partition_ids) const
{
    return DB::getPartitionAndPredicateExpressionForMutationCommand(alter, resolved_partition_ids, source.getStorage(), context);
}

bool MutationsInterpreter::Stage::isAffectingAllColumns(const Names & storage_columns) const
{
    if (affects_all_columns)
        return true;

    /// Is subset
    for (const auto & storage_column : storage_columns)
        if (!output_columns.contains(storage_column))
            return false;

    return true;
}

bool MutationsInterpreter::isAffectingAllColumns() const
{
    auto storage_columns = metadata_snapshot->getColumns().getNamesOfPhysical();
    if (stages.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mutation interpreter has no stages");

    /// Find first not readonly stage from the end.
    for (auto it = stages.rbegin(); it != stages.rend(); ++it)
    {
        if (!it->is_readonly)
            return it->isAffectingAllColumns(storage_columns);
    }

    return false;
}

void MutationsInterpreter::MutationKind::set(const MutationKindEnum & kind)
{
    mutation_kind = std::max(mutation_kind, kind);
}

}
