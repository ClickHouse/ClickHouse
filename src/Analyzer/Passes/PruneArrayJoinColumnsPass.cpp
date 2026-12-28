#include <Analyzer/Passes/PruneArrayJoinColumnsPass.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/Context.h>

namespace DB
{

namespace Setting
{

extern const SettingsBool enable_unaligned_array_join;

}

namespace
{

/// Per-expression usage state inside a single ARRAY JOIN node.
struct ExpressionUsage
{
    /// True when the expression is referenced directly (not via tupleElement or getSubcolumn),
    /// meaning all subcolumns are needed, or it has no nested() inner function.
    bool fully_used = false;

    /// Used subcolumn names (only meaningful for nested() expressions).
    std::unordered_set<std::string> used_subcolumns;

    /// Subcolumn names from the nested() first argument, or the element names of an `Array(Tuple)` table column. Empty otherwise.
    std::vector<std::string> nested_subcolumn_names;

    /// Set only if pruning changed the ARRAY JOIN expression: its new column type. References adopt it, keeping their own Nullable.
    DataTypePtr pruned_type;

    /// Filled after pruning: old 1-based tupleElement index -> new 1-based index.
    std::unordered_map<UInt64, UInt64> index_remap;

    [[nodiscard]] bool hasNested() const { return !nested_subcolumn_names.empty(); }

    /// `type` resolves the name to a substream path, as `getSubcolumn` does. The first tuple element of the path is the used subcolumn.
    void markUsedBySubcolumn(const IDataType & type, const String & subcolumn_name)
    {
        if (auto info = type.tryGetSubcolumnInfo(subcolumn_name))
        {
            auto element = std::ranges::find(info->substreams_path, ISerialization::Substream::TupleElement, &ISerialization::Substream::type);
            if (element != info->substreams_path.end() && std::ranges::contains(nested_subcolumn_names, element->name_of_substream))
            {
                used_subcolumns.insert(element->name_of_substream);
                return;
            }
        }

        fully_used = true;
    }

    [[nodiscard]] bool isUsed() const { return fully_used || !used_subcolumns.empty(); }
};

struct ArrayJoinUsage
{
    /// owned: pruning one node can free a subquery that has other collected nodes
    std::shared_ptr<ArrayJoinNode> array_join_node;

    /// Keyed by the ARRAY JOIN column name.
    std::unordered_map<std::string, ExpressionUsage> expressions;
};

/// Keyed by ArrayJoinNode raw pointer.
using ArrayJoinUsageMap = std::unordered_map<const IQueryTreeNode *, ArrayJoinUsage>;

/// Returns the usage entry of a ColumnNode that references a tracked ARRAY JOIN expression, or nullptr.
ExpressionUsage * findReferencedExpression(const ColumnNode & column_node, ArrayJoinUsageMap & usage_map)
{
    auto source = column_node.getColumnSourceOrNull();
    if (!source)
        return nullptr;

    auto usage_it = usage_map.find(source.get());
    if (usage_it == usage_map.end())
        return nullptr;

    auto expr_it = usage_it->second.expressions.find(column_node.getColumnName());
    if (expr_it == usage_it->second.expressions.end())
        return nullptr;

    return &expr_it->second;
}

/// The element type of a table column `Array(Tuple(...))` with named elements: the pass splits such a column like `nested()`.
/// An `ALIAS` column is not split. Its elements are not subcolumns that the storage can read, and for `z ALIAS arr`
/// the elements would be read as `arr.a`, which needs a grant on `arr`, while a grant on `z` is enough to read `z`.
const DataTypeTuple * getSplittableTupleType(const QueryTreeNodePtr & expression)
{
    const auto * column_node = expression->as<ColumnNode>();
    if (!column_node || column_node->hasExpression())
        return nullptr;

    auto source = column_node->getColumnSourceOrNull();
    if (!source || (!source->as<TableNode>() && !source->as<TableFunctionNode>()))
        return nullptr;

    const auto * array_type = typeid_cast<const DataTypeArray *>(column_node->getColumnType().get());
    const auto * tuple_type = array_type ? typeid_cast<const DataTypeTuple *>(array_type->getNestedType().get()) : nullptr;
    return tuple_type && tuple_type->hasExplicitNames() ? tuple_type : nullptr;
}

/// `x.a` resolves to `tupleElement(x, 'a')` or to `getSubcolumn(x, 'a')`.
bool isSubcolumnFunction(const FunctionNode & function_node)
{
    return function_node.getFunctionName() == "tupleElement" || function_node.getFunctionName() == "getSubcolumn";
}

/// Collects every ARRAY JOIN node of the tree, including those inside subqueries, CTEs and UNION branches.
class CollectArrayJoinNodesVisitor : public InDepthQueryTreeVisitorWithContext<CollectArrayJoinNodesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<CollectArrayJoinNodesVisitor>;

    CollectArrayJoinNodesVisitor(ContextPtr context_, ArrayJoinUsageMap & usage_map_, std::unordered_set<const IQueryTreeNode *> & definition_nodes_)
        : Base(std::move(context_))
        , usage_map(usage_map_)
        , definition_nodes(definition_nodes_)
    {
    }

    void enterImpl(const QueryTreeNodePtr & node)
    {
        auto * array_join_node = node->as<ArrayJoinNode>();
        if (!array_join_node)
            return;

        /// Unaligned ARRAY JOIN pads shorter arrays, so removing an array can change the number of result rows.
        if (getSettings()[Setting::enable_unaligned_array_join])
            return;

        ArrayJoinUsage usage;
        usage.array_join_node = std::static_pointer_cast<ArrayJoinNode>(node);

        for (const auto & join_expr : array_join_node->getJoinExpressions().getNodes())
        {
            auto * column_node = join_expr->as<ColumnNode>();
            if (!column_node || !column_node->hasExpression())
                continue;

            ExpressionUsage expr_usage;
            /// arrayJoin multiplies rows even when its result is unused
            expr_usage.fully_used = hasFunctionNode(column_node->getExpression(), "arrayJoin");

            auto * function_node = column_node->getExpression()->as<FunctionNode>();
            /// names of several dimensions give an array of tuples: no element to prune
            if (function_node && function_node->getFunctionName() == "nested" && isTuple(column_node->getColumnType()))
            {
                const auto & args = function_node->getArguments().getNodes();
                if (args.size() >= 2)
                {
                    if (auto * names_constant = args[0]->as<ConstantNode>())
                    {
                        const auto & names_array = names_constant->getValue().safeGet<Array>();
                        for (const auto & name : names_array)
                            expr_usage.nested_subcolumn_names.push_back(name.safeGet<String>());
                    }
                }
            }
            else if (const auto * tuple_type = getSplittableTupleType(column_node->getExpression()))
            {
                expr_usage.nested_subcolumn_names = tuple_type->getElementNames();
            }

            definition_nodes.insert(join_expr.get());
            usage.expressions[column_node->getColumnName()] = std::move(expr_usage);
        }

        if (!usage.expressions.empty())
            usage_map[node.get()] = std::move(usage);
    }

private:
    ArrayJoinUsageMap & usage_map;
    std::unordered_set<const IQueryTreeNode *> & definition_nodes;
};

/// Marks which ARRAY JOIN expressions and nested subcolumns are referenced anywhere in the tree.
class MarkUsedArrayJoinColumnsVisitor : public InDepthQueryTreeVisitorWithContext<MarkUsedArrayJoinColumnsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<MarkUsedArrayJoinColumnsVisitor>;

    MarkUsedArrayJoinColumnsVisitor(ContextPtr context_, ArrayJoinUsageMap & usage_map_, const std::unordered_set<const IQueryTreeNode *> & definition_nodes_)
        : Base(std::move(context_))
        , usage_map(usage_map_)
        , definition_nodes(definition_nodes_)
    {
    }

    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child [[maybe_unused]])
    {
        /// tupleElement(array_join_column, ...) and getSubcolumn(array_join_column, ...) are handled as a whole in enterImpl:
        /// visiting the column child would mark the expression as fully used.
        auto * function_node = parent->as<FunctionNode>();
        if (function_node && isSubcolumnFunction(*function_node))
        {
            const auto & arguments = function_node->getArguments().getNodes();
            if (arguments.size() >= 2)
            {
                if (auto * column_node = arguments[0]->as<ColumnNode>())
                {
                    if (findReferencedExpression(*column_node, usage_map))
                        return false;
                }
            }
        }

        return true;
    }

    void enterImpl(const QueryTreeNodePtr & node)
    {
        /// Case 1: tupleElement(array_join_col, 'subcolumn_name') or getSubcolumn(array_join_col, 'subcolumn_name') — mark specific subcolumn.
        if (auto * function_node = node->as<FunctionNode>())
        {
            if (!isSubcolumnFunction(*function_node))
                return;

            auto & arguments = function_node->getArguments().getNodes();
            if (arguments.size() < 2)
                return;

            auto * column_node = arguments[0]->as<ColumnNode>();
            if (!column_node)
                return;

            auto * expr_usage = findReferencedExpression(*column_node, usage_map);
            if (!expr_usage)
                return;

            /// needChildVisit skips all arguments, but the default argument may reference ARRAY JOIN columns too.
            for (size_t i = 1; i < arguments.size(); ++i)
                visit(arguments[i]);

            auto * constant_node = arguments[1]->as<ConstantNode>();
            if (!constant_node || expr_usage->fully_used)
                return;

            if (expr_usage->hasNested())
            {
                const auto & value = constant_node->getValue();
                if (function_node->getFunctionName() == "getSubcolumn")
                {
                    expr_usage->markUsedBySubcolumn(*column_node->getColumnType(), value.safeGet<String>());
                }
                else if (value.getType() == Field::Types::String)
                {
                    expr_usage->used_subcolumns.insert(value.safeGet<String>());
                }
                else if (value.getType() == Field::Types::UInt64)
                {
                    /// tupleElement uses 1-based indexing.
                    UInt64 index = value.safeGet<UInt64>();
                    if (index >= 1 && index <= expr_usage->nested_subcolumn_names.size())
                        expr_usage->used_subcolumns.insert(expr_usage->nested_subcolumn_names[index - 1]);
                    else
                        expr_usage->fully_used = true;
                }
                else
                {
                    expr_usage->fully_used = true;
                }
            }
            else
                expr_usage->fully_used = true;

            return;
        }

        /// Case 2: direct reference to an ARRAY JOIN column — mark fully used.
        /// The ARRAY JOIN expression itself is a ColumnNode with the same name and source, but it is
        /// the definition, not a reference. Its expression is still visited, because it may reference
        /// columns of a preceding ARRAY JOIN or contain a subquery with its own ARRAY JOIN.
        if (definition_nodes.contains(node.get()))
            return;

        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        if (auto * expr_usage = findReferencedExpression(*column_node, usage_map))
            expr_usage->fully_used = true;
    }

private:
    ArrayJoinUsageMap & usage_map;
    const std::unordered_set<const IQueryTreeNode *> & definition_nodes;
};

/// `arr` becomes `nested(['a', 'b'], tupleElement(arr, 'a'), tupleElement(arr, 'b'))`, which the pruning below handles,
/// and `FunctionToSubcolumnsPass` then reads `arr.a` instead of `arr`.
FunctionNode & splitTupleArrayColumn(ColumnNode & column_node, const Strings & element_names, const ContextPtr & context)
{
    auto & column_expression = column_node.getExpression();

    Array names_array;
    for (const auto & element_name : element_names)
        names_array.push_back(element_name);

    auto nested_function = std::make_shared<FunctionNode>("nested");
    auto & nested_arguments = nested_function->getArguments().getNodes();
    nested_arguments.push_back(std::make_shared<ConstantNode>(std::move(names_array), make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())));

    for (const auto & element_name : element_names)
    {
        auto element_function = std::make_shared<FunctionNode>("tupleElement");
        element_function->getArguments().getNodes() = {column_expression->clone(), std::make_shared<ConstantNode>(element_name)};
        resolveOrdinaryFunctionNodeByName(*element_function, "tupleElement", context);
        nested_arguments.push_back(std::move(element_function));
    }

    resolveOrdinaryFunctionNodeByName(*nested_function, "nested", context);
    column_expression = nested_function;
    return *nested_function;
}

/// Prune unused subcolumn arguments from a nested() function and build an index remap
/// so that numeric tupleElement indices can be updated to reflect the new positions.
void pruneNestedFunctionArguments(
    ColumnNode & column_node,
    FunctionNode & function_node,
    ExpressionUsage & expr_usage,
    const ContextPtr & context)
{
    /// `resolveArrayJoin` already typed this array-join column using the effective per-query
    /// `array_join_use_nulls`: for `LEFT ARRAY JOIN` with the setting enabled it is `Nullable(...)`
    /// (empty arrays yield NULL). Re-resolving `nested()` below always yields a plain non-nullable
    /// type, so remember whether the analyzer made the column nullable and re-apply that at the end.
    /// Reading the column type (rather than the pass-manager settings) keeps pruning consistent even
    /// when a subquery carries its own `SETTINGS array_join_use_nulls` that differs from the outer query.
    const bool preserve_nullable = isNullableOrLowCardinalityNullable(column_node.getColumnType());

    auto & nested_args = function_node.getArguments().getNodes();
    const auto & subcolumn_names = expr_usage.nested_subcolumn_names;
    size_t num_subcolumns = subcolumn_names.size();

    /// Find which indices to keep.
    std::vector<size_t> indices_to_keep;
    for (size_t i = 0; i < num_subcolumns; ++i)
    {
        if (expr_usage.used_subcolumns.contains(subcolumn_names[i]))
            indices_to_keep.push_back(i);
    }

    /// Nothing to prune.
    if (indices_to_keep.size() == num_subcolumns)
        return;

    /// Keep at least one subcolumn so the expression remains valid.
    if (indices_to_keep.empty())
        indices_to_keep.push_back(0);

    /// Build old 1-based index → new 1-based index remap.
    for (size_t new_idx = 0; new_idx < indices_to_keep.size(); ++new_idx)
        expr_usage.index_remap[indices_to_keep[new_idx] + 1] = new_idx + 1;

    /// Build pruned names array and arguments.
    Array pruned_names_array;
    QueryTreeNodes pruned_args;
    pruned_names_array.reserve(indices_to_keep.size());
    pruned_args.reserve(indices_to_keep.size() + 1);

    for (size_t idx : indices_to_keep)
        pruned_names_array.push_back(subcolumn_names[idx]);

    auto pruned_names_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
    pruned_args.push_back(std::make_shared<ConstantNode>(std::move(pruned_names_array), std::move(pruned_names_type)));

    for (size_t idx : indices_to_keep)
        pruned_args.push_back(nested_args[idx + 1]); /// +1: first arg is the names array.

    nested_args = std::move(pruned_args);

    /// Re-resolve the function to update its return type.
    auto nested_function = FunctionFactory::instance().get("nested", context);
    function_node.resolveAsFunction(nested_function->build(function_node.getArgumentColumns()));

    /// Update the ARRAY JOIN column node's type to match the new result.
    auto new_result_type = function_node.getResultType();
    auto new_column_type = assert_cast<const DataTypeArray &>(*new_result_type).getNestedType();

    /// Re-apply the analyzer's nullable decision captured above (see the note at the top of this
    /// function): pruning must keep the `array_join_use_nulls` nullable contract instead of silently
    /// dropping it.
    if (preserve_nullable)
        new_column_type = makeNullableOrLowCardinalityNullableSafe(new_column_type);

    column_node.setColumnType(std::move(new_column_type));
    expr_usage.pruned_type = column_node.getColumnType();
}

/// Updates reference ColumnNode types, rewrites stale numeric tupleElement
/// indices, and re-resolves tupleElement and getSubcolumn functions after nested() arguments have been pruned.
class UpdateArrayJoinReferenceTypesVisitor : public InDepthQueryTreeVisitorWithContext<UpdateArrayJoinReferenceTypesVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<UpdateArrayJoinReferenceTypesVisitor>;

    UpdateArrayJoinReferenceTypesVisitor(ContextPtr context_, ArrayJoinUsageMap & usage_map_)
        : Base(std::move(context_))
        , usage_map(usage_map_)
    {
    }

    void enterImpl(const QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !isSubcolumnFunction(*function_node))
            return;

        auto & arguments = function_node->getArguments().getNodes();
        if (arguments.size() < 2)
            return;

        auto * column_node = arguments[0]->as<ColumnNode>();
        if (!column_node)
            return;

        auto * expr_usage = findReferencedExpression(*column_node, usage_map);
        if (!expr_usage || !expr_usage->pruned_type)
            return;

        /// The same node can be reached from several clauses (e.g. ORDER BY ALL shares the projection node),
        /// and the index remap must be applied to it once.
        if (!processed_nodes.insert(function_node).second)
            return;

        /// Rewrite numeric tupleElement index if pruning changed positions.
        auto * constant_node = arguments[1]->as<ConstantNode>();
        if (constant_node)
        {
            const auto & value = constant_node->getValue();
            if (value.getType() == Field::Types::UInt64)
            {
                UInt64 old_index = value.safeGet<UInt64>();
                auto remap_it = expr_usage->index_remap.find(old_index);
                if (remap_it != expr_usage->index_remap.end() && remap_it->second != old_index)
                    arguments[1] = std::make_shared<ConstantNode>(remap_it->second);
            }
        }

        /// `join_use_nulls` makes a reference `Nullable` while the ARRAY JOIN expression is not.
        auto new_column_type = expr_usage->pruned_type;
        if (isNullableOrLowCardinalityNullable(column_node->getColumnType()))
            new_column_type = makeNullableOrLowCardinalityNullableSafe(new_column_type);

        if (column_node->getColumnType()->equals(*new_column_type))
            return;

        column_node->setColumnType(std::move(new_column_type));

        auto function = FunctionFactory::instance().get(function_node->getFunctionName(), getContext());
        function_node->resolveAsFunction(function->build(function_node->getArgumentColumns()));
    }

private:
    ArrayJoinUsageMap & usage_map;
    std::unordered_set<const FunctionNode *> processed_nodes;
};

}

void PruneArrayJoinColumnsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    /// Step 1: Find all ARRAY JOIN nodes and build the usage map.
    ArrayJoinUsageMap usage_map;
    std::unordered_set<const IQueryTreeNode *> definition_nodes;

    CollectArrayJoinNodesVisitor collector(context, usage_map, definition_nodes);
    collector.visit(query_tree_node);

    if (usage_map.empty())
        return;

    /// Step 2: Mark used expressions and subcolumns.
    MarkUsedArrayJoinColumnsVisitor visitor(context, usage_map, definition_nodes);
    visitor.visit(query_tree_node);

    /// Step 3: Prune.
    for (auto & [_, usage] : usage_map)
    {
        auto & expressions_usage = usage.expressions;
        auto & join_expressions = usage.array_join_node->getJoinExpressions().getNodes();

        /// 3a: Remove entire unused ARRAY JOIN expressions.
        {
            QueryTreeNodes kept;
            kept.reserve(join_expressions.size());

            for (auto & join_expr : join_expressions)
            {
                auto * column_node = join_expr->as<ColumnNode>();
                if (!column_node)
                {
                    kept.push_back(std::move(join_expr));
                    continue;
                }

                auto expr_it = expressions_usage.find(column_node->getColumnName());
                if (expr_it == expressions_usage.end() || expr_it->second.isUsed())
                    kept.push_back(std::move(join_expr));
            }

            /// Keep at least one expression to preserve row multiplication.
            if (kept.empty() && !join_expressions.empty())
                kept.push_back(std::move(join_expressions[0]));

            join_expressions = std::move(kept);
        }

        /// 3b: Prune unused nested() subcolumn arguments.
        for (auto & join_expr : join_expressions)
        {
            auto * column_node = join_expr->as<ColumnNode>();
            if (!column_node || !column_node->hasExpression())
                continue;

            auto expr_it = expressions_usage.find(column_node->getColumnName());
            if (expr_it == expressions_usage.end())
                continue;

            auto & expr_usage = expr_it->second;
            if (expr_usage.fully_used || !expr_usage.hasNested())
                continue;

            auto * function_node = column_node->getExpression()->as<FunctionNode>();
            if (!function_node)
            {
                const auto & names = expr_usage.nested_subcolumn_names;
                if (std::ranges::all_of(names, [&](const auto & name) { return expr_usage.used_subcolumns.contains(name); }))
                    continue;

                function_node = &splitTupleArrayColumn(*column_node, names, context);
            }

            pruneNestedFunctionArguments(*column_node, *function_node, expr_usage, context);
        }
    }

    /// 3c: Update types of reference ColumnNodes, rewrite numeric indices, and re-resolve tupleElement and getSubcolumn functions.
    UpdateArrayJoinReferenceTypesVisitor type_updater(context, usage_map);
    type_updater.visit(query_tree_node);
}

}
