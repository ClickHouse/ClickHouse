#include <Analyzer/Passes/CorrelatedSubqueryToWindowFunctionPass.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Analyzer/WindowNode.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/Context.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool apply_mutations_on_fly;
    extern const SettingsBool correlated_subqueries_rewrite_to_window_functions;
    extern const SettingsBool enable_shared_storage_snapshot_in_query;
    extern const SettingsBool make_distributed_plan;
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsUInt64 max_bytes_to_read_leaf;
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsUInt64 max_rows_to_sort;
    extern const SettingsBool optimize_read_in_order;
    extern const SettingsBool query_plan_enable_optimizations;
    extern const SettingsBool query_plan_reuse_storage_ordering_for_window_functions;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
}

namespace
{

/// `(SELECT <aggregate> FROM t AS i WHERE i.k = o.k AND i.x <comparison> o.x)` over the outer table `o`.
struct Candidate
{
    VectorWithMemoryTracking<QueryTreeNodePtr> outer_partition_columns;
    QueryTreeNodePtr outer_order_column;
    SortDirection direction = SortDirection::ASCENDING;
    bool strict = false;
    const FunctionNode * aggregate = nullptr;
};

struct Occurrence
{
    QueryTreeNodePtr subquery;
    /// False under a lambda and in the argument of `IN` or `EXISTS`, where the subquery is not a scalar.
    bool scalar = true;
};

using Occurrences = VectorWithMemoryTracking<Occurrence>;
using Replacements = UnorderedMapWithMemoryTracking<const IQueryTreeNode *, QueryTreeNodePtr>;

/// For these types `equals` is the equality that `PARTITION BY` groups by and `less` is the order that `ORDER BY` sorts by.
bool isAdmittedKeyType(const DataTypePtr & type)
{
    const auto & stripped = removeLowCardinality(*type);
    if (stripped.isNullable())
        return false;

    WhichDataType which(stripped);
    return which.isNativeInteger() || which.isDate() || which.isDate32() || which.isDateTime() || which.isDateTime64()
        || which.isDecimal() || which.isString() || which.isFixedString() || which.isEnum8() || which.isEnum16();
}

bool settingsAllowRewrite(const Settings & settings)
{
    bool read_limit_breaks = (settings[Setting::read_overflow_mode] == OverflowMode::BREAK
            && (settings[Setting::max_rows_to_read] || settings[Setting::max_bytes_to_read]))
        || (settings[Setting::read_overflow_mode_leaf] == OverflowMode::BREAK
            && (settings[Setting::max_rows_to_read_leaf] || settings[Setting::max_bytes_to_read_leaf]));

    return settings[Setting::correlated_subqueries_rewrite_to_window_functions]
        && !settings[Setting::max_rows_to_sort]
        && !settings[Setting::max_bytes_to_sort]
        && !settings[Setting::max_rows_to_group_by]
        && settings[Setting::additional_table_filters].value.empty()
        && !read_limit_breaks
        && !settings[Setting::apply_mutations_on_fly]
        && settings[Setting::enable_shared_storage_snapshot_in_query];
}

/// The settings under which the planner turns a window sort into finishing the order the table is read in.
bool readsInStorageOrder(const Settings & settings)
{
    return settings[Setting::query_plan_enable_optimizations]
        && settings[Setting::optimize_read_in_order]
        && settings[Setting::query_plan_reuse_storage_ordering_for_window_functions]
        && !settings[Setting::make_distributed_plan]
        && !settings[Setting::allow_experimental_parallel_reading_from_replicas];
}

/// Reorders the partition columns to the sorting key order. False unless the sorting key starts with exactly these
/// columns, ascending, and the partition key does not read only them (then every table partition is sorted on its own).
bool orderByStorageOrder(VectorWithMemoryTracking<QueryTreeNodePtr> & partition_columns, const StorageInMemoryMetadata & metadata)
{
    const auto & sorting_key = metadata.getSortingKey();
    if (sorting_key.column_names.size() < partition_columns.size())
        return false;

    VectorWithMemoryTracking<QueryTreeNodePtr> ordered;
    for (size_t i = 0; i < partition_columns.size(); ++i)
    {
        if (i < sorting_key.reverse_flags.size() && sorting_key.reverse_flags[i])
            return false;

        auto it = std::ranges::find_if(partition_columns, [&](const QueryTreeNodePtr & column)
            { return column->as<const ColumnNode &>().getColumnName() == sorting_key.column_names[i]; });
        if (it == partition_columns.end() || std::ranges::find(ordered, *it) != ordered.end())
            return false;
        ordered.push_back(*it);
    }

    auto is_partition_column = [&](const String & name)
    {
        return std::ranges::any_of(ordered, [&](const QueryTreeNodePtr & column) { return column->as<const ColumnNode &>().getColumnName() == name; });
    };
    auto partition_key_columns = metadata.getColumnsRequiredForPartitionKey();
    if (!partition_key_columns.empty() && std::ranges::all_of(partition_key_columns, is_partition_column))
        return false;

    partition_columns = std::move(ordered);
    return true;
}

/// Whether two reads of the table within one query return the same rows with the same values of `used_columns`.
bool readsSameRows(const TableNode & table_node, const Names & used_columns, const ContextPtr & context)
{
    const auto & storage = table_node.getStorage();
    const auto merge_tree_data = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    if (!merge_tree_data)
        return false;

    /// The view source replaces the table only after the passes.
    if (auto view_source = context->getViewSource();
        view_source && view_source->getStorageID().getFullNameNotQuoted() == storage->getStorageID().getFullNameNotQuoted())
        return false;

    if (getEffectiveRowPolicyFilter(*storage, context) || merge_tree_data->hasEnabledMaskingPolicies(context))
        return false;

    const auto & columns = table_node.getStorageSnapshot()->metadata->getColumns();
    return getNonDeterministicDefaults(used_columns, columns, [](const String &) { return true; }, context).empty();
}

void flattenConjunction(const QueryTreeNodePtr & node, VectorWithMemoryTracking<QueryTreeNodePtr> & conjuncts)
{
    const auto * function_node = node->as<FunctionNode>();
    if (function_node && function_node->getFunctionName() == "and")
    {
        for (const auto & argument : function_node->getArguments().getNodes())
            flattenConjunction(argument, conjuncts);
        return;
    }

    conjuncts.push_back(node);
}

/// Collects the correlated subqueries of an expression, without descending into subqueries.
void collectCorrelatedSubqueries(const QueryTreeNodePtr & node, bool scalar, Occurrences & occurrences)
{
    if (!node)
        return;

    if (isQueryOrUnionNode(node))
    {
        if (isCorrelatedQueryOrUnionNode(node))
            occurrences.push_back({node, scalar && node->getNodeType() == QueryTreeNodeType::QUERY});
        return;
    }

    if (node->getNodeType() == QueryTreeNodeType::LAMBDA)
        scalar = false;
    else if (const auto * function_node = node->as<FunctionNode>();
        function_node && (isNameOfInFunction(function_node->getFunctionName()) || function_node->getFunctionName() == "exists"))
        scalar = false;

    for (const auto & child : node->getChildren())
        collectCorrelatedSubqueries(child, scalar, occurrences);
}

std::optional<Candidate> tryMatchCandidate(const QueryNode & subquery, const QueryTreeNodePtr & outer_table, const ContextPtr & context)
{
    for (const auto & correlated_column : subquery.getCorrelatedColumns().getNodes())
    {
        const auto * column_node = correlated_column->as<ColumnNode>();
        if (!column_node || column_node->getColumnSourceOrNull().get() != outer_table.get())
            return {};
    }

    const auto & inner_table = subquery.getJoinTreeNode();
    const auto * inner_table_node = inner_table->as<TableNode>();
    if (!inner_table_node || inner_table_node->hasTableExpressionModifiers()
        || inner_table_node->getStorage() != outer_table->as<const TableNode &>().getStorage())
        return {};

    if (subquery.hasSettingsChanges() || subquery.hasPrewhere() || !subquery.hasWhere() || subquery.hasGroupBy()
        || subquery.isGroupByAll() || subquery.isGroupByWithTotals() || subquery.isGroupByWithRollup()
        || subquery.isGroupByWithCube() || subquery.isGroupByWithGroupingSets() || subquery.hasHaving()
        || subquery.hasWindow() || subquery.hasQualify() || subquery.hasOrderBy() || subquery.isOrderByAll()
        || subquery.isShuffle() || subquery.hasInterpolate() || subquery.hasLimitBy() || subquery.hasLimitByLimit()
        || subquery.isLimitByAll() || subquery.hasLimit() || subquery.hasLimitAfter() || subquery.hasLimitUntil()
        || subquery.isLimitAfterAll() || subquery.hasOffset() || subquery.isDistinct() || subquery.isLimitWithTies())
        return {};

    const auto & projection = subquery.getProjection().getNodes();
    if (projection.size() != 1)
        return {};

    const auto * aggregate = projection.front()->as<FunctionNode>();
    if (!aggregate || !aggregate->isAggregationCall() || !aggregate->getParameters().getNodes().empty())
        return {};

    const auto & aggregate_arguments = aggregate->getArguments().getNodes();
    bool is_count = aggregate->getFunctionName() == "count" && aggregate_arguments.empty();
    bool is_sum = aggregate->getFunctionName() == "sum" && aggregate_arguments.size() == 1;
    if (!is_count && !is_sum)
        return {};

    Names used_columns;
    for (const auto & argument : aggregate_arguments)
    {
        const auto * column_node = argument->as<ColumnNode>();
        if (!column_node || column_node->hasExpression() || column_node->getColumnSourceOrNull().get() != inner_table.get())
            return {};
        used_columns.push_back(column_node->getColumnName());
    }

    Candidate candidate;
    candidate.aggregate = aggregate;

    VectorWithMemoryTracking<QueryTreeNodePtr> atoms;
    flattenConjunction(subquery.getWhere(), atoms);

    for (const auto & atom : atoms)
    {
        const auto * function_node = atom->as<FunctionNode>();
        if (!function_node || !function_node->isOrdinaryCall() || function_node->getArguments().getNodes().size() != 2)
            return {};

        const auto & lhs = function_node->getArguments().getNodes()[0];
        const auto & rhs = function_node->getArguments().getNodes()[1];
        const auto * lhs_column = lhs->as<ColumnNode>();
        const auto * rhs_column = rhs->as<ColumnNode>();
        if (!lhs_column || !rhs_column || lhs_column->hasExpression() || rhs_column->hasExpression()
            || lhs_column->getColumnName() != rhs_column->getColumnName())
            return {};

        /// Normalized to `inner <comparison> outer`.
        std::string_view comparison = function_node->getFunctionName();
        QueryTreeNodePtr outer_column;
        auto lhs_source = lhs_column->getColumnSourceOrNull();
        auto rhs_source = rhs_column->getColumnSourceOrNull();
        if (lhs_source.get() == inner_table.get() && rhs_source.get() == outer_table.get())
        {
            outer_column = rhs;
        }
        else if (lhs_source.get() == outer_table.get() && rhs_source.get() == inner_table.get())
        {
            outer_column = lhs;
            if (comparison == "less")
                comparison = "greater";
            else if (comparison == "greater")
                comparison = "less";
            else if (comparison == "lessOrEquals")
                comparison = "greaterOrEquals";
            else if (comparison == "greaterOrEquals")
                comparison = "lessOrEquals";
        }
        else
        {
            return {};
        }

        if (!isAdmittedKeyType(outer_column->getResultType()))
            return {};

        const auto & column_name = outer_column->as<const ColumnNode &>().getColumnName();
        if (comparison == "equals")
        {
            bool is_duplicate = false;
            for (const auto & partition_column : candidate.outer_partition_columns)
                is_duplicate |= partition_column->as<const ColumnNode &>().getColumnName() == column_name;
            if (!is_duplicate)
            {
                candidate.outer_partition_columns.push_back(outer_column);
                used_columns.push_back(column_name);
            }
        }
        else if (comparison == "less" || comparison == "lessOrEquals" || comparison == "greater" || comparison == "greaterOrEquals")
        {
            if (candidate.outer_order_column)
                return {};
            candidate.outer_order_column = outer_column;
            candidate.strict = comparison == "less" || comparison == "greater";
            candidate.direction = comparison.starts_with("greater") ? SortDirection::DESCENDING : SortDirection::ASCENDING;
            used_columns.push_back(column_name);
        }
        else
        {
            return {};
        }
    }

    if (!candidate.outer_order_column || candidate.outer_partition_columns.empty() || (candidate.strict && !is_count))
        return {};

    const auto & order_column_name = candidate.outer_order_column->as<const ColumnNode &>().getColumnName();
    for (const auto & partition_column : candidate.outer_partition_columns)
        if (partition_column->as<const ColumnNode &>().getColumnName() == order_column_name)
            return {};

    /// The window must only finish the order the table is read in: sorting the whole table can cost more than today's plan.
    if (!orderByStorageOrder(candidate.outer_partition_columns, *outer_table->as<const TableNode &>().getStorageSnapshot()->metadata))
        return {};

    if (!readsSameRows(*inner_table_node, used_columns, context))
        return {};

    return candidate;
}

QueryTreeNodePtr buildReplacement(const Candidate & candidate, const QueryNode & subquery, const QueryTreeNodePtr & outer_table, const ContextPtr & context)
{
    WindowFrame frame;
    if (candidate.strict)
    {
        /// The peer groups before the one of the current row: the rows for which the strict comparison holds.
        frame.is_default = false;
        frame.type = WindowFrame::FrameType::GROUPS;
        frame.end_type = WindowFrame::BoundaryType::Offset;
        frame.end_offset = static_cast<UInt64>(1);
        frame.end_preceding = true;
    }

    auto window_node = std::make_shared<WindowNode>(std::move(frame));
    for (const auto & partition_column : candidate.outer_partition_columns)
        window_node->getPartitionBy().getNodes().push_back(partition_column->clone());
    window_node->getOrderBy().getNodes().push_back(std::make_shared<SortNode>(candidate.outer_order_column->clone(), candidate.direction));
    if (candidate.strict)
        window_node->getFrameEndOffsetNode() = std::make_shared<ConstantNode>(Field(static_cast<UInt64>(1)));

    auto function = candidate.aggregate->clone();
    auto & function_node = function->as<FunctionNode &>();
    for (auto & argument : function_node.getArguments().getNodes())
        argument->as<ColumnNode &>().setColumnSource(std::static_pointer_cast<ITableExpressionNode>(outer_table));
    function_node.getWindowNode() = std::move(window_node);

    QueryTreeNodePtr result = std::move(function);

    /// The frame is empty only for the first peer group of a partition, where the subquery returns NULL.
    if (candidate.strict)
        result = createResolvedFunction(context, "nullIf", {std::move(result), std::make_shared<ConstantNode>(Field(static_cast<UInt64>(0)))});

    const auto & result_type = subquery.getResultType();
    if (!result->getResultType()->equals(*result_type))
        result = createCastFunction(std::move(result), result_type, context);

    return result;
}

void replaceSubqueries(QueryTreeNodePtr & node, const Replacements & replacements, UnorderedSetWithMemoryTracking<const IQueryTreeNode *> & used)
{
    if (auto it = replacements.find(node.get()); it != replacements.end())
    {
        node = used.insert(it->first).second ? it->second : it->second->clone();
        return;
    }

    if (isQueryOrUnionNode(node))
        return;

    for (auto & child : node->getChildren())
        if (child)
            replaceSubqueries(child, replacements, used);
}

/// Builds the replacements of the occurrences. Returns false if one of them is not a candidate.
bool buildReplacements(
    const Occurrences & occurrences,
    const QueryTreeNodePtr & outer_table,
    const ContextPtr & context,
    Replacements & replacements,
    VectorWithMemoryTracking<QueryTreeNodePtr> & built)
{
    for (const auto & occurrence : occurrences)
    {
        if (!occurrence.scalar)
            return false;

        if (auto it = replacements.find(occurrence.subquery.get()); it != replacements.end())
        {
            built.push_back(it->second);
            continue;
        }

        const auto & subquery = occurrence.subquery->as<const QueryNode &>();
        auto candidate = tryMatchCandidate(subquery, outer_table, context);
        if (!candidate)
            return false;

        auto replacement = buildReplacement(*candidate, subquery, outer_table, context);
        replacements.emplace(occurrence.subquery.get(), replacement);
        built.push_back(std::move(replacement));
    }

    return true;
}

void tryRewrite(QueryTreeNodePtr & query_tree_node)
{
    auto & query = query_tree_node->as<QueryNode &>();
    const auto & context = query.getContext();

    /// Only a query that no other query filters: no filter passes a window, while it reaches the reads of the decorrelated plan.
    const auto & settings = context->getSettingsRef();
    if (context->isViewInnerQuery() || query.isCorrelated() || !settingsAllowRewrite(settings) || !readsInStorageOrder(settings))
        return;

    const auto & table = query.getJoinTreeNode();
    const auto * table_node = table->as<TableNode>();
    if (!table_node || table_node->hasTableExpressionModifiers())
        return;

    if (query.hasPrewhere() || query.hasGroupBy() || query.isGroupByAll() || query.isGroupByWithTotals()
        || query.isGroupByWithRollup() || query.isGroupByWithCube() || query.isGroupByWithGroupingSets()
        || query.hasHaving() || query.hasWindow() || query.hasQualify())
        return;

    Occurrences projection_occurrences;
    collectCorrelatedSubqueries(query.getProjectionNode(), true, projection_occurrences);
    Occurrences where_occurrences;
    if (query.hasWhere())
        collectCorrelatedSubqueries(query.getWhere(), true, where_occurrences);
    if (projection_occurrences.empty() && where_occurrences.empty())
        return;

    Occurrences other_occurrences;
    for (const auto & child : query.getChildren())
        if (child && child != query.getProjectionNode() && child != query.getWhere() && child != table)
            collectCorrelatedSubqueries(child, true, other_occurrences);
    if (!other_occurrences.empty())
        return;

    if (hasAggregateFunctionNodes(query_tree_node) || hasWindowFunctionNodes(query_tree_node) || hasFunctionNode(query_tree_node, "arrayJoin"))
        return;

    Replacements replacements;
    VectorWithMemoryTracking<QueryTreeNodePtr> projection_replacements;
    VectorWithMemoryTracking<QueryTreeNodePtr> where_replacements;
    if (!buildReplacements(projection_occurrences, table, context, replacements, projection_replacements)
        || !buildReplacements(where_occurrences, table, context, replacements, where_replacements))
        return;

    /// With other conditions in `WHERE`, or with a subquery that `WHERE` does not compute, today's plan computes the subqueries
    /// only for the rows that pass `WHERE`, which can be cheaper than a window over the whole table.
    if (query.hasWhere())
    {
        VectorWithMemoryTracking<QueryTreeNodePtr> conjuncts;
        flattenConjunction(query.getWhere(), conjuncts);
        for (const auto & conjunct : conjuncts)
        {
            Occurrences conjunct_occurrences;
            collectCorrelatedSubqueries(conjunct, true, conjunct_occurrences);
            if (conjunct_occurrences.empty())
                return;
        }

        for (const auto & projection_replacement : projection_replacements)
        {
            bool computed_in_where = false;
            for (const auto & where_replacement : where_replacements)
                computed_in_where |= projection_replacement->isEqual(*where_replacement, {.compare_aliases = false});
            if (!computed_in_where)
                return;
        }
    }

    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> used;
    replaceSubqueries(query.getProjectionNode(), replacements, used);
    if (query.hasWhere())
    {
        replaceSubqueries(query.getWhere(), replacements, used);
        query.getQualify() = std::move(query.getWhere());
        query.getWhere() = nullptr;
    }
}

void rewriteTopLevelQueries(QueryTreeNodePtr & node)
{
    if (node->getNodeType() == QueryTreeNodeType::QUERY)
    {
        tryRewrite(node);
    }
    else if (auto * union_node = node->as<UnionNode>())
    {
        for (auto & query : union_node->getQueries().getNodes())
            rewriteTopLevelQueries(query);
    }
}

}

void CorrelatedSubqueryToWindowFunctionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr)
{
    rewriteTopLevelQueries(query_tree_node);
}

}
