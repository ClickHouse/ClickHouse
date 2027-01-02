#include <Analyzer/QueryTreePassManager.h>

#include <algorithm>
#include <memory>

#include <Common/Exception.h>

#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <Interpreters/Context.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Passes/AggregateFunctionOfGroupByKeysPass.h>
#include <Analyzer/Passes/AggregateFunctionsArithmeticOperationsPass.h>
#include <Analyzer/Passes/ArrayExistsToHasPass.h>
#include <Analyzer/Passes/RewriteArrayFilterLengthToArrayCountPass.h>
#include <Analyzer/Passes/AutoFinalOnQueryPass.h>
#include <Analyzer/Passes/ComparisonTupleEliminationPass.h>
#include <Analyzer/Passes/HasToInPass.h>
#include <Analyzer/Passes/ConvertEmptyStringComparisonToFunctionPass.h>
#include <Analyzer/Passes/ConvertOrLikeChainPass.h>
#include <Analyzer/Passes/ConvertQueryToCNFPass.h>
#include <Analyzer/Passes/CrossToInnerJoinPass.h>
#include <Analyzer/Passes/DisableParallelReplicasPass.h>
#include <Analyzer/Passes/FunctionToSubcolumnsPass.h>
#include <Analyzer/Passes/FuseFunctionsPass.h>
#include <Analyzer/Passes/GroupingFunctionsResolvePass.h>
#include <Analyzer/Passes/IfChainToMultiIfPass.h>
#include <Analyzer/Passes/IfConstantConditionPass.h>
#include <Analyzer/Passes/IfTransformStringsToEnumPass.h>
#include <Analyzer/Passes/InjectRandomOrderIfNoOrderByPass.h>
#include <Analyzer/Passes/DictGetTupleElementPass.h>
#include <Analyzer/Passes/InverseDictionaryLookupPass.h>
#include <Analyzer/Passes/DistanceTransposedPartialReadsPass.h>
#include <Analyzer/Passes/LikePerfectAffixRewritePass.h>
#include <Analyzer/Passes/LogicalExpressionOptimizerPass.h>
#include <Analyzer/Passes/MultiIfToIfPass.h>
#include <Analyzer/Passes/NormalizeCountVariantsPass.h>
#include <Analyzer/Passes/OptimizeComparisonsOfMonotonicFunctionsPass.h>
#include <Analyzer/Passes/OptimizeDateOrDateTimeConverterWithPreimagePass.h>
#include <Analyzer/Passes/OptimizeGroupByFunctionKeysPass.h>
#include <Analyzer/Passes/OptimizeGroupByInjectiveFunctionsPass.h>
#include <Analyzer/Passes/OptimizeLimitByFunctionKeysPass.h>
#include <Analyzer/Passes/OptimizeRedundantFunctionsInOrderByPass.h>
#include <Analyzer/Passes/OrderByLimitByDuplicateEliminationPass.h>
#include <Analyzer/Passes/OrderByTupleEliminationPass.h>
#include <Analyzer/Passes/PruneArrayJoinColumnsPass.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/Passes/RegexpFunctionRewritePass.h>
#include <Analyzer/Passes/RemoveUnusedProjectionColumnsPass.h>
#include <Analyzer/Passes/RewriteAggregateFunctionOrNullPass.h>
#include <Analyzer/Passes/RewriteAggregateFunctionWithIfPass.h>
#include <Analyzer/Passes/SubcolumnPushdownPass.h>
#include <Analyzer/Passes/RewriteSumFunctionWithSumAndCountPass.h>
#include <Analyzer/Passes/ShardNumColumnToFunctionPass.h>
#include <Analyzer/Passes/SumIfToCountIfPass.h>
#include <Analyzer/Passes/TruncateOrderByAfterGroupByKeysPass.h>
#include <Analyzer/Passes/UniqInjectiveFunctionsEliminationPass.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool convert_query_to_cnf;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

#if defined(DEBUG_OR_SANITIZER_BUILD)

/** This visitor checks if Query Tree structure is valid after each pass
  * in debug build.
  */
class ValidationChecker : public InDepthQueryTreeVisitor<ValidationChecker>
{
public:
    explicit ValidationChecker(String pass_name_)
        : pass_name(std::move(pass_name_))
    {}

    static bool needChildVisit(VisitQueryTreeNodeType & parent, VisitQueryTreeNodeType &)
    {
        if (parent->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
            return false;

        return true;
    }

    void visitImpl(QueryTreeNodePtr & node) const
    {
        if (auto * column = node->as<ColumnNode>())
            visitColumn(column);
        else if (auto * function = node->as<FunctionNode>())
            visitFunction(function);
    }
private:
    void visitColumn(ColumnNode * column) const
    {
        if (column->getColumnSourceOrNull() == nullptr && !column->mayHaveNoSource())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} {} query tree node does not have valid source node after running {} pass",
                column->getColumnName(), column->getColumnType(), pass_name);
    }

    void visitFunction(FunctionNode * function) const
    {
        if (!function->isResolved())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Function {} is not resolved after running {} pass",
                function->toAST()->formatForErrorMessage(), pass_name);

        if (isNameOfInFunction(function->getFunctionName()))
            return;

        if (function->getFunctionName() == "exists")
            return;

        const auto & expected_argument_types = function->getArgumentTypes();
        size_t expected_argument_types_size = expected_argument_types.size();
        auto actual_argument_columns = function->getArgumentColumns();

        if (expected_argument_types_size != actual_argument_columns.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Function {} expects {} arguments but has {} after running {} pass",
                function->toAST()->formatForErrorMessage(),
                expected_argument_types_size,
                actual_argument_columns.size(),
                pass_name);

        for (size_t i = 0; i < expected_argument_types_size; ++i)
        {
            const auto & expected_argument_type = expected_argument_types[i];
            const auto & actual_argument_type = actual_argument_columns[i].type;

            if (!expected_argument_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function {} expected argument {} type is not set after running {} pass",
                    function->toAST()->formatForErrorMessage(),
                    i + 1,
                    pass_name);

            if (!actual_argument_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function {} actual argument {} type is not set after running {} pass",
                    function->toAST()->formatForErrorMessage(),
                    i + 1,
                    pass_name);

            if (!expected_argument_type->equals(*actual_argument_type))
            {
                /// Aggregate functions remove low cardinality for their argument types
                if ((function->isAggregationCall() || function->isWindowCall()) &&
                    expected_argument_type->equals(*recursiveRemoveLowCardinality(actual_argument_type)))
                    continue;

                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function {} expects argument {} to have {} type but receives {} after running {} pass",
                    function->toAST()->formatForErrorMessage(),
                    i + 1,
                    expected_argument_type->getName(),
                    actual_argument_type->getName(),
                    pass_name);
            }
        }
    }

    String pass_name;
};
#endif

}

/** ClickHouse query tree pass manager.
  *
  * TODO: Add optimizations based on function semantics. Example: SELECT * FROM test_table WHERE id != id. (id is not nullable column).
  */

QueryTreePassManager::QueryTreePassManager(ContextPtr context_) : WithContext(context_) {}

void QueryTreePassManager::addPass(QueryTreePassPtr pass)
{
    passes.push_back(std::move(pass));
}

void QueryTreePassManager::run(QueryTreeNodePtr & query_tree_node)
{
    auto current_context = getContext();
    size_t passes_size = passes.size();

    for (size_t i = 0; i < passes_size; ++i)
    {
        passes[i]->run(query_tree_node, current_context);
#if defined(DEBUG_OR_SANITIZER_BUILD)
        ValidationChecker(passes[i]->getName()).visit(query_tree_node);
#endif
    }
}

void QueryTreePassManager::runOnlyResolve(QueryTreeNodePtr & query_tree_node)
{
    // Run only query tree passes that doesn't affect output header:
    // 1. QueryAnalysisPass
    // 2. GroupingFunctionsResolvePass
    // 3. AutoFinalOnQueryPass
    // 4. RemoveUnusedProjectionColumnsPass (if the passes are added with `header_must_not_change`,
    //    otherwise it can change the name of a set that is built from a subquery)
    run(query_tree_node, resolve_passes_count);
}

void QueryTreePassManager::runFrom(QueryTreeNodePtr & query_tree_node, size_t from_pass_index)
{
    size_t passes_size = passes.size();
    if (from_pass_index > passes_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Requested to run passes from {} pass. There are only {} passes",
            from_pass_index,
            passes_size);

    auto current_context = getContext();
    for (size_t i = from_pass_index; i < passes_size; ++i)
    {
        passes[i]->run(query_tree_node, current_context);
#if defined(DEBUG_OR_SANITIZER_BUILD)
        ValidationChecker(passes[i]->getName()).visit(query_tree_node);
#endif
    }
}

void QueryTreePassManager::run(QueryTreeNodePtr & query_tree_node, size_t up_to_pass_index)
{
    size_t passes_size = passes.size();
    if (up_to_pass_index > passes_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Requested to run passes up to {} pass. There are only {} passes",
            up_to_pass_index,
            passes_size);

    auto current_context = getContext();
    for (size_t i = 0; i < up_to_pass_index; ++i)
    {
        passes[i]->run(query_tree_node, current_context);
#if defined(DEBUG_OR_SANITIZER_BUILD)
        ValidationChecker(passes[i]->getName()).visit(query_tree_node);
#endif
    }
}

void QueryTreePassManager::dump(WriteBuffer & buffer)
{
    size_t passes_size = passes.size();

    for (size_t i = 0; i < passes_size; ++i)
    {
        auto & pass = passes[i];
        buffer << "Pass " << (i + 1) << ' ' << pass->getName() << " - " << pass->getDescription();
        if (i + 1 != passes_size)
            buffer << '\n';
    }
}

void QueryTreePassManager::dump(WriteBuffer & buffer, size_t up_to_pass_index)
{
    size_t passes_size = passes.size();
    if (up_to_pass_index > passes_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Requested to dump passes up to {} pass. There are only {} passes",
            up_to_pass_index,
            passes_size);

    for (size_t i = 0; i < up_to_pass_index; ++i)
    {
        auto & pass = passes[i];
        buffer << "Pass " << (i + 1) << " " << pass->getName() << " - " << pass->getDescription();
        if (i + 1 != up_to_pass_index)
            buffer << '\n';
    }
}

void addQueryTreeResolvePasses(
    QueryTreePassManager & manager,
    bool only_analyze,
    bool positional_arguments_already_resolved,
    StoragePtr replaced_storage,
    bool view_source_in_subqueries,
    bool allow_compound_table_identifier_qualification,
    bool header_must_not_change)
{
    manager.addPass(std::make_unique<QueryAnalysisPass>(
        only_analyze,
        positional_arguments_already_resolved,
        std::move(replaced_storage),
        view_source_in_subqueries,
        allow_compound_table_identifier_qualification));
    manager.addPass(std::make_unique<GroupingFunctionsResolvePass>());
    manager.addPass(std::make_unique<AutoFinalOnQueryPass>());

    /// This pass should be run for the secondary queries
    /// to ensure that the only required columns are read from VIEWs on the shards.
    manager.addPass(std::make_unique<RemoveUnusedProjectionColumnsPass>(header_must_not_change));
}

namespace
{

bool isPlainColumn(const QueryTreeNodePtr & node)
{
    const auto * column = node->as<ColumnNode>();
    return column && !column->hasExpression();
}

bool isSimpleComparison(const QueryTreeNodePtr & node)
{
    const auto * function = node->as<FunctionNode>();
    if (!function || !function->isOrdinaryCall() || !function->getParameters().getNodes().empty())
        return false;

    const auto & name = function->getFunctionName();
    if (name != "equals" && name != "notEquals" && name != "less" && name != "greater"
        && name != "lessOrEquals" && name != "greaterOrEquals")
        return false;

    /// Neither side can match a rewrite of a tuple, an empty string or a function of a column.
    const auto & arguments = function->getArguments().getNodes();
    return arguments.size() == 2 && isPlainColumn(arguments[0]) && isNumber(arguments[0]->getResultType())
        && arguments[1]->getNodeType() == QueryTreeNodeType::CONSTANT && isNumber(arguments[1]->getResultType());
}

/// On the resolved tree, aliases have been substituted and constants folded. A column with an
/// expression and a materialized `CTE` can still hide arbitrary functions or a nested query.
bool canSkipQueryTreeRewrites(const QueryNode & query, const Settings & settings)
{
    const auto & source = query.getJoinTreeNode();
    const auto * table = source ? source->as<TableNode>() : nullptr;
    if (!table || table->isMaterializedCTE())
        return false;

    /// Only the projection, the table and an optional `WHERE` may be present.
    for (const auto & child : query.getChildren())
    {
        if (!child || child == query.getProjectionNode() || child == source || child == query.getWhere())
            continue;
        const auto * list = child->as<ListNode>();
        if (!list || !list->getNodes().empty())
            return false;
    }

    for (const auto & expression : query.getProjection().getNodes())
    {
        if (expression->getNodeType() == QueryTreeNodeType::CONSTANT || isPlainColumn(expression))
            continue;
        const auto * function = expression->as<FunctionNode>();
        if (!function || !function->isAggregationCall() || function->getFunctionName() != "count"
            || !function->getArguments().getNodes().empty() || !function->getParameters().getNodes().empty())
            return false;
    }

    if (!query.hasWhere())
        return true;

    /// Even a single comparison can be rewritten using table constraints during conversion to CNF.
    if (settings[Setting::convert_query_to_cnf])
        return false;

    const auto * filter = query.getWhere()->as<FunctionNode>();
    if (filter && filter->isOrdinaryCall() && filter->getFunctionName() == "and" && filter->getParameters().getNodes().empty())
        return std::ranges::all_of(filter->getArguments().getNodes(), isSimpleComparison);
    return isSimpleComparison(query.getWhere());
}

/// Only include passes here that cannot change a query accepted by `canSkipQueryTreeRewrites`.
void addQueryTreeRewritePasses(QueryTreePassManager & manager)
{
    manager.addPass(std::make_unique<PruneArrayJoinColumnsPass>());

    manager.addPass(std::make_unique<DictGetTupleElementPass>());
    manager.addPass(std::make_unique<ConvertEmptyStringComparisonToFunctionPass>());
    /// Before the passes that match the aggregate functions by name.
    manager.addPass(std::make_unique<AggregateFunctionIfConstantConditionPass>());
    manager.addPass(std::make_unique<FunctionToSubcolumnsPass>());

    /// Push subcolumn access into subqueries to enable subcolumn pruning.
    /// Must run after FunctionToSubcolumnsPass which creates getSubcolumn calls.
    /// This pass also removes the original base columns that become unused after optimization.
    manager.addPass(std::make_unique<SubcolumnPushdownPass>());

    manager.addPass(std::make_unique<ConvertLogicalExpressionToCNFPass>());
    manager.addPass(std::make_unique<RegexpFunctionRewritePass>());

    manager.addPass(std::make_unique<RewriteSumFunctionWithSumAndCountPass>());
    manager.addPass(std::make_unique<RewriteArrayExistsToHasPass>());
    manager.addPass(std::make_unique<RewriteArrayFilterLengthToArrayCountPass>());
    manager.addPass(std::make_unique<RewriteHasToInPass>());
    manager.addPass(std::make_unique<NormalizeCountVariantsPass>());
    manager.addPass(std::make_unique<DistanceTransposedPartialReadsPass>());

    /// should before AggregateFunctionsArithmeticOperationsPass
    manager.addPass(std::make_unique<AggregateFunctionOfGroupByKeysPass>());

    manager.addPass(std::make_unique<AggregateFunctionsArithmeticOperationsPass>());
    manager.addPass(std::make_unique<UniqInjectiveFunctionsEliminationPass>());

    // Should run before optimization of GROUP BY keys to allow the removal of
    // toString function.
    manager.addPass(std::make_unique<IfTransformStringsToEnumPass>());

    /// These passes can rewrite a predicate so that it depends on base columns instead of
    /// the derived expression that appears in `GROUP BY`. They must run before
    /// `OptimizeGroupByFunctionKeysPass` and `OptimizeGroupByInjectiveFunctionsPass`,
    /// because those passes remove grouping keys based on the current expression tree.
    /// For example, `SELECT toYear(d), toYear(d) = 2024, count() FROM ... GROUP BY ALL`:
    /// `OptimizeGroupByFunctionKeysPass` can keep only `toYear(d)` as the grouping key,
    /// and if `OptimizeDateOrDateTimeConverterWithPreimagePass` runs later it rewrites
    /// `toYear(d) = 2024` to a range on raw `d`. After aggregation only `toYear(d)` and
    /// `count()` remain, so the final projection would need `d` that is no longer present.
    manager.addPass(std::make_unique<InverseDictionaryLookupPass>());
    manager.addPass(std::make_unique<OptimizeDateOrDateTimeConverterWithPreimagePass>());
    manager.addPass(std::make_unique<OptimizeComparisonsOfMonotonicFunctionsPass>());
    manager.addPass(std::make_unique<ComparisonTupleEliminationPass>());

    manager.addPass(std::make_unique<OptimizeGroupByFunctionKeysPass>());
    manager.addPass(std::make_unique<OptimizeGroupByInjectiveFunctionsPass>());

    /// The order here is important as we want to keep collapsing in order
    manager.addPass(std::make_unique<MultiIfToIfPass>());
    manager.addPass(std::make_unique<IfConstantConditionPass>());
    manager.addPass(std::make_unique<IfChainToMultiIfPass>());
    manager.addPass(std::make_unique<RewriteAggregateFunctionWithIfPass>());
    manager.addPass(std::make_unique<SumIfToCountIfPass>());

    manager.addPass(std::make_unique<OptimizeRedundantFunctionsInOrderByPass>());

    manager.addPass(std::make_unique<OrderByTupleEliminationPass>());

    manager.addPass(std::make_unique<OptimizeLimitByFunctionKeysPass>());

    manager.addPass(std::make_unique<OrderByLimitByDuplicateEliminationPass>());

    manager.addPass(std::make_unique<TruncateOrderByAfterGroupByKeysPass>());

    manager.addPass(std::make_unique<FuseFunctionsPass>());

    manager.addPass(std::make_unique<ConvertOrLikeChainPass>());

    manager.addPass(std::make_unique<LikePerfectAffixRewritePass>());
}

}

void addQueryTreeOptimizationPasses(QueryTreePassManager & manager, const QueryTreeNodePtr & resolved_query)
{
    const auto * query = resolved_query ? resolved_query->as<QueryNode>() : nullptr;
    const bool simple = query && canSkipQueryTreeRewrites(*query, manager.getContext()->getSettingsRef());
    if (!simple)
        addQueryTreeRewritePasses(manager);

    /// Even comparisons of columns to constants can be redundant or contradict one another.
    if (!simple || query->hasWhere())
        manager.addPass(std::make_unique<LogicalExpressionOptimizerPass>());

    if (!simple)
    {
        /// After the passes that match the plain aggregate functions by name: they keep seeing the `-OrNull` forms,
        /// and the plain functions that this pass makes are for the projections and statistics in the query plan.
        manager.addPass(std::make_unique<RewriteAggregateFunctionOrNullPass>());
        manager.addPass(std::make_unique<CrossToInnerJoinPass>());
    }

    /// These passes can apply even to a single column or constant.
    manager.addPass(std::make_unique<ShardNumColumnToFunctionPass>());

    manager.addPass(std::make_unique<InjectRandomOrderIfNoOrderByPass>());

    manager.addPass(std::make_unique<DisableParallelReplicasPass>());
}

void addQueryTreePasses(
    QueryTreePassManager & manager,
    bool only_analyze,
    bool positional_arguments_already_resolved,
    StoragePtr replaced_storage,
    bool view_source_in_subqueries,
    bool allow_compound_table_identifier_qualification,
    bool header_must_not_change)
{
    addQueryTreeResolvePasses(
        manager, only_analyze, positional_arguments_already_resolved, std::move(replaced_storage),
        view_source_in_subqueries, allow_compound_table_identifier_qualification, header_must_not_change);
    addQueryTreeOptimizationPasses(manager, nullptr);
}

}
