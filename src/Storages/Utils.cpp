#include <algorithm>
#include <vector>
#include <Storages/Utils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/Context.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/StorageReplicatedMergeTree.h>


namespace CurrentMetrics
{
    extern const Metric AttachedTable;
    extern const Metric AttachedReplicatedTable;
    extern const Metric AttachedView;
    extern const Metric AttachedDictionary;
}


namespace DB
{
    std::vector<CurrentMetrics::Metric> getAttachedCountersForStorage(const StoragePtr & storage)
    {
        if (storage->isView())
        {
            return {CurrentMetrics::AttachedView};
        }
        if (storage->isDictionary())
        {
            return {CurrentMetrics::AttachedDictionary};
        }
        /// NOLINT(storage-cast): runs under the database lock, and attach and detach must count a proxy alike.
        if (typeid_cast<StorageReplicatedMergeTree *>(storage.get()) != nullptr)
        {
            return {CurrentMetrics::AttachedTable, CurrentMetrics::AttachedReplicatedTable};
        }
        return {CurrentMetrics::AttachedTable};
    }
}


namespace DB
{

namespace Setting
{
    extern const SettingsBool join_use_nulls;
}

namespace
{

/// Integers, floats and their tuples and arrays: an exact widening keeps how they compare with each other. Not a `Decimal`: it
/// compares with an integer in its own native width, so a bound can overflow in the source type only.
bool isNumberValueType(const DataTypePtr & type)
{
    const auto value_type = removeNullable(recursiveRemoveLowCardinality(type));
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(value_type.get()))
        return !tuple->getElements().empty() && std::ranges::all_of(tuple->getElements(), isNumberValueType);
    if (const auto * array = typeid_cast<const DataTypeArray *>(value_type.get()))
        return isNumberValueType(array->getNestedType());
    const WhichDataType which(value_type);
    return which.isInteger() || which.isFloat();
}

/// The column of `types` and the subcolumn name when `name` is a subcolumn that only the declared type of that column has,
/// so it must be taken from the cast column. A column of `declared_columns` named `name` is not a subcolumn.
std::optional<std::pair<DriftedColumnTypes::const_iterator, String>>
findSubcolumnOfDeclaredType(const String & name, const DriftedColumnTypes & types, const ColumnsDescription & declared_columns)
{
    if (declared_columns.has(name))
        return {};
    for (auto [name_in_storage, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
        if (auto it = types.find(String(name_in_storage));
            it != types.end() && !it->second.first->hasSubcolumn(subcolumn_name) && it->second.second->hasSubcolumn(subcolumn_name))
            return std::pair{it, String(subcolumn_name)};
    return {};
}

/// The subcolumn `subcolumn_name` of the column `drifted` cast to its declared type.
QueryTreeNodePtr buildSubcolumnOfCast(
    DriftedColumnTypes::const_iterator drifted, const String & subcolumn_name, const TableExpressionNodePtr & table_expression, const ContextPtr & context)
{
    auto source_column = std::make_shared<ColumnNode>(NameAndTypePair{drifted->first, drifted->second.first}, table_expression);
    return createResolvedFunction(
        context, "getSubcolumn", {buildCastFunction(source_column, drifted->second.second, context), std::make_shared<ConstantNode>(subcolumn_name)});
}

/// Whether `node` compares columns and constants of number types, which gives the same values over the source and the declared types.
bool isNumberComparison(
    const QueryTreeNodePtr & node, const QueryTreeNodePtr & table_expression, const DriftedColumnTypes & types, const ColumnsDescription & declared_columns)
{
    const auto * function = node->as<FunctionNode>();
    if (!function || !function->isOrdinaryCall())
        return false;

    const auto & name = function->getFunctionName();
    if (name != "equals" && name != "notEquals" && name != "less" && name != "greater" && name != "lessOrEquals"
        && name != "greaterOrEquals" && !isNameOfInFunction(name))
        return false;

    const auto & arguments = function->getArguments().getNodes();
    if (arguments.empty())
        return false;

    for (const auto & argument : arguments)
    {
        const auto * column = argument->as<ColumnNode>();
        if ((!column && !argument->as<ConstantNode>()) || !isNumberValueType(argument->getResultType()))
            return false;
        if (column && column->getColumnSourceOrNull() == table_expression)
        {
            auto it = types.find(column->getColumnName());
            if (it != types.end() ? !isNumberValueType(it->second.first)
                                  : findSubcolumnOfDeclaredType(column->getColumnName(), types, declared_columns).has_value())
                return false;
        }
    }
    return true;
}

/// Adds the nodes of the tree to `nodes`. Subqueries are other scopes.
void collectNodes(const QueryTreeNodePtr & node, UnorderedSetWithMemoryTracking<const IQueryTreeNode *> & nodes)
{
    if (node->getNodeType() == QueryTreeNodeType::QUERY || node->getNodeType() == QueryTreeNodeType::UNION
        || !nodes.insert(node.get()).second)
        return;
    for (const auto & child : node->getChildren())
        if (child)
            collectNodes(child, nodes);
}

/// Marks the number comparisons of a filter condition, which select the same rows over the source types. A node in `shared`
/// is also used by another clause (an alias), which needs it in the declared types.
void keepNumberComparisons(
    const QueryTreeNodePtr & condition,
    const QueryTreeNodePtr & table_expression,
    const DriftedColumnTypes & types,
    const ColumnsDescription & declared_columns,
    const UnorderedSetWithMemoryTracking<const IQueryTreeNode *> & shared,
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> & kept)
{
    if (shared.contains(condition.get()))
        return;

    if (isNumberComparison(condition, table_expression, types, declared_columns))
    {
        kept.insert(condition.get());
        return;
    }

    if (const auto * function = condition->as<FunctionNode>(); function
        && (function->getFunctionName() == "and" || function->getFunctionName() == "or" || function->getFunctionName() == "not"))
        for (const auto & argument : function->getArguments().getNodes())
            keepNumberComparisons(argument, table_expression, types, declared_columns, shared, kept);
}

/// Empty when `node` does not hold `table_expression`; else whether a JOIN on the way makes its columns Nullable under `join_use_nulls`.
std::optional<bool> isNullSuppliedByJoin(const QueryTreeNodePtr & node, const IQueryTreeNode * table_expression)
{
    if (node.get() == table_expression)
        return false;
    if (const auto * join = node->as<JoinNode>())
    {
        if (auto left = isNullSuppliedByJoin(join->getLeftTableExpressionNode(), table_expression))
            return *left || isRightOrFull(join->getKind());
        if (auto right = isNullSuppliedByJoin(join->getRightTableExpressionNode(), table_expression))
            return *right || isLeftOrFull(join->getKind());
        return {};
    }
    if (const auto * array_join = node->as<ArrayJoinNode>())
        return isNullSuppliedByJoin(array_join->getTableExpressionNode(), table_expression);
    if (const auto * cross_join = node->as<CrossJoinNode>())
        for (const auto & child : cross_join->getTableExpressions())
            if (auto found = isNullSuppliedByJoin(child, table_expression))
                return found;
    return {};
}

/// A column that a `JOIN ... USING` key takes its value from; references to it have the type of the key.
struct UsingKeyColumn
{
    const IQueryTreeNode * source;
    String name;
    DataTypePtr key_type;
    bool keep_nullable;
};

/// Adds the columns in `node`. Subqueries are other scopes.
void collectColumns(const QueryTreeNodePtr & node, VectorWithMemoryTracking<const ColumnNode *> & columns)
{
    if (node->getNodeType() == QueryTreeNodeType::QUERY || node->getNodeType() == QueryTreeNodeType::UNION)
        return;
    if (const auto * column = node->as<ColumnNode>())
    {
        columns.push_back(column);
        return;
    }
    for (const auto & child : node->getChildren())
        if (child)
            collectColumns(child, columns);
}

/// Adds the columns of each `USING` key in `node` that takes a value from a column of `table_expression` named in `types`,
/// or from a column of such a key of an inner `JOIN`.
void collectUsingKeyColumns(
    const QueryTreeNodePtr & node,
    const QueryTreeNodePtr & join_tree,
    const IQueryTreeNode * table_expression,
    const DriftedColumnTypes & types,
    bool join_use_nulls,
    VectorWithMemoryTracking<UsingKeyColumn> & key_columns)
{
    if (const auto * array_join = node->as<ArrayJoinNode>())
    {
        collectUsingKeyColumns(array_join->getTableExpressionNode(), join_tree, table_expression, types, join_use_nulls, key_columns);
        return;
    }
    if (const auto * cross_join = node->as<CrossJoinNode>())
    {
        for (const auto & child : cross_join->getTableExpressions())
            collectUsingKeyColumns(child, join_tree, table_expression, types, join_use_nulls, key_columns);
        return;
    }
    const auto * join = node->as<JoinNode>();
    if (!join)
        return;

    collectUsingKeyColumns(join->getLeftTableExpressionNode(), join_tree, table_expression, types, join_use_nulls, key_columns);
    collectUsingKeyColumns(join->getRightTableExpressionNode(), join_tree, table_expression, types, join_use_nulls, key_columns);
    if (!join->isUsingJoinExpression())
        return;

    for (const auto & key : join->getJoinExpression()->as<const ListNode &>().getNodes())
    {
        const auto * key_column = key->as<ColumnNode>();
        if (!key_column || !key_column->hasExpression())
            continue;
        VectorWithMemoryTracking<const ColumnNode *> columns;
        collectColumns(key_column->getExpression(), columns);
        if (std::ranges::none_of(columns, [&](const ColumnNode * column)
                {
                    const auto * source = column->getColumnSourceOrNull().get();
                    return (source == table_expression && types.contains(column->getColumnName()))
                        || std::ranges::any_of(key_columns, [&](const UsingKeyColumn & inner_key)
                               { return inner_key.source == source && inner_key.name == column->getColumnName(); });
                }))
            continue;
        for (const auto * column : columns)
        {
            const auto * source = column->getColumnSourceOrNull().get();
            key_columns.push_back(
                {source, column->getColumnName(), key_column->getColumnType(), join_use_nulls && isNullSuppliedByJoin(join_tree, source).value_or(false)});
        }
    }
}

using NamedCasts = VectorWithMemoryTracking<std::pair<String, QueryTreeNodePtr>>;

/// Wraps every reference to a column of `table_expression` named in `types` into a cast to its declared type, and every reference
/// to a column of `using_key_columns` into a cast to the type of its key, and adds the casts to `named_casts` with the names of
/// their columns, unless it is null. Subqueries are other scopes.
void castColumnsToTypes(
    QueryTreeNodePtr & node,
    const TableExpressionNodePtr & table_expression,
    const DriftedColumnTypes & types,
    const ColumnsDescription & declared_columns,
    const ContextPtr & context,
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> & casts,
    bool keep_nullable,
    const VectorWithMemoryTracking<UsingKeyColumn> & using_key_columns,
    NamedCasts * named_casts)
{
    if (casts.contains(node.get()))
        return;

    if (auto * column = node->as<ColumnNode>())
    {
        const auto source = column->getColumnSourceOrNull();
        /// An `ARRAY JOIN` column holds the expression it expands.
        if (source && source->getNodeType() == QueryTreeNodeType::ARRAY_JOIN && column->hasExpression())
            castColumnsToTypes(
                column->getExpressionOrThrow(), table_expression, types, declared_columns, context, casts, keep_nullable, using_key_columns, named_casts);

        auto it = source == table_expression ? types.find(column->getColumnName()) : types.end();
        /// A reference of another type comes from a storage that reads this one through its own types.
        if (it != types.end()
            && removeNullableOrLowCardinalityNullable(column->getColumnType())->equals(*removeNullableOrLowCardinalityNullable(it->second.second)))
        {
            auto source_column = std::make_shared<ColumnNode>(NameAndTypePair{it->first, it->second.first}, table_expression);
            const auto & declared_type = it->second.second;
            node = buildCastFunction(
                source_column,
                keep_nullable && isNullableOrLowCardinalityNullable(column->getColumnType()) ? makeNullableOrLowCardinalityNullable(declared_type)
                                                                                             : declared_type,
                context);
            casts.insert(node.get());
            if (named_casts)
                named_casts->emplace_back(it->first, node);
        }
        else if (auto subcolumn = it == types.end() && source == table_expression
                     ? findSubcolumnOfDeclaredType(column->getColumnName(), types, declared_columns)
                     : std::nullopt)
        {
            const auto & type = column->getColumnType();
            const auto subcolumn_type = subcolumn->first->second.second->getSubcolumnType(subcolumn->second);
            /// `group_by_use_nulls` wraps the rewritten reference again. Not where `join_use_nulls` made it Nullable: the cast of a
            /// column that a shard stores as Nullable cannot tell a row added by the JOIN from a stored NULL.
            if (removeNullableOrLowCardinalityNullable(type)->equals(*removeNullableOrLowCardinalityNullable(subcolumn_type))
                && !(keep_nullable && !type->equals(*subcolumn_type)))
            {
                /// Replacing `node` can destroy `column`.
                auto column_name = column->getColumnName();
                node = buildSubcolumnOfCast(subcolumn->first, subcolumn->second, table_expression, context);
                casts.insert(node.get());
                if (named_casts)
                    named_casts->emplace_back(std::move(column_name), node);
            }
        }
        else if (auto key_column = std::ranges::find_if(
                     using_key_columns,
                     [&](const UsingKeyColumn & key)
                     {
                         return key.source == source.get() && key.name == column->getColumnName()
                             && removeNullableOrLowCardinalityNullable(key.key_type)->equals(*removeNullableOrLowCardinalityNullable(column->getColumnType()));
                     });
                 key_column != using_key_columns.end())
        {
            const auto & key_type = key_column->key_type;
            node = buildCastFunction(
                std::make_shared<ColumnNode>(NameAndTypePair{column->getColumnName(), key_type}, source),
                key_column->keep_nullable && isNullableOrLowCardinalityNullable(column->getColumnType()) ? makeNullableOrLowCardinalityNullable(key_type)
                                                                                                       : key_type,
                context);
            casts.insert(node.get());
            if (named_casts)
                named_casts->emplace_back(key_column->name, node);
        }
        return;
    }

    const auto * lambda = node->as<LambdaNode>();
    NamedCasts lambda_casts;
    auto * child_named_casts = lambda && named_casts ? &lambda_casts : named_casts;
    for (auto & child : node->getChildren())
        if (child && child->getNodeType() != QueryTreeNodeType::QUERY && child->getNodeType() != QueryTreeNodeType::UNION)
            castColumnsToTypes(child, table_expression, types, declared_columns, context, casts, keep_nullable, using_key_columns, child_named_casts);

    /// An alias in a lambda must not have the name of its argument.
    if (lambda && named_casts)
        for (auto & named_cast : lambda_casts)
            if (!std::ranges::contains(lambda->getArguments().getNames(), named_cast.first))
                named_casts->push_back(std::move(named_cast));
}

/// A shard re-analyzes the query and names function arguments (`formatRow`, a named `tuple`) by their text. A cast gets the name
/// of its column as an alias, unless the query has another expression with that name.
void nameCastsLikeColumns(const QueryNode & query_node, const NamedCasts & named_casts)
{
    UnorderedMapWithMemoryTracking<std::string_view, const IQueryTreeNode *> expressions;
    UnorderedSetWithMemoryTracking<std::string_view> conflicting;
    auto add = [&](std::string_view name, const IQueryTreeNode & expression)
    {
        if (auto [it, inserted] = expressions.emplace(name, &expression); !inserted && !it->second->isEqual(expression))
            conflicting.insert(name);
    };

    for (const auto & [name, cast] : named_casts)
        add(name, *cast);
    const auto & projection = query_node.getProjection().getNodes();
    const auto & projection_columns = query_node.getProjectionColumns();
    for (size_t i = 0; i < projection.size() && i < projection_columns.size(); ++i)
        if (expressions.contains(projection_columns[i].name))
            add(projection_columns[i].name, *projection[i]);

    for (const auto & [name, cast] : named_casts)
        if (!conflicting.contains(name))
            cast->setAlias(name);
}

}

DriftedColumnTypes getDriftedColumns(
    const ColumnsDescription & source_columns, const ColumnsDescription & declared_columns, const Names * names, GetColumnsOptions::Kind source_kinds)
{
    DriftedColumnTypes drifted;
    auto add_if_drifted = [&](const NameAndTypePair & source_column)
    {
        if (auto declared_column = declared_columns.tryGetColumn(GetColumnsOptions::AllPhysical, source_column.name); declared_column
            && !recursiveRemoveLowCardinality(source_column.type)->equals(*recursiveRemoveLowCardinality(declared_column->type)))
            drifted.emplace(source_column.name, std::pair{source_column.type, declared_column->type});
    };

    if (names)
    {
        for (const auto & name : *names)
            if (auto source_column = source_columns.tryGetColumn(source_kinds, name))
                add_if_drifted(*source_column);
    }
    else
    {
        for (const auto & source_column : source_columns.get(source_kinds))
            add_if_drifted(source_column);
    }
    return drifted;
}

void castDriftedColumns(
    QueryTreeNodePtr & query_tree,
    const TableExpressionNodePtr & table_expression,
    const DriftedColumnTypes & types,
    const ColumnsDescription & declared_columns,
    const ContextPtr & context)
{
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> casts;
    bool keep_nullable = false;
    VectorWithMemoryTracking<UsingKeyColumn> using_key_columns;
    NamedCasts named_casts;
    const auto * query_node = query_tree->as<QueryNode>();
    if (query_node)
    {
        const bool join_use_nulls = query_node->getContext()->getSettingsRef()[Setting::join_use_nulls];
        const auto & join_tree = query_node->getJoinTreeNode();
        keep_nullable = join_use_nulls && isNullSuppliedByJoin(join_tree, table_expression.get()).value_or(false);
        collectUsingKeyColumns(join_tree, join_tree, table_expression.get(), types, join_use_nulls, using_key_columns);
        UnorderedSetWithMemoryTracking<const IQueryTreeNode *> outside_filters;
        for (const auto & child : query_node->getChildren())
            if (child && &child != &query_node->getWhere() && &child != &query_node->getPrewhere())
                collectNodes(child, outside_filters);
        if (query_node->hasWhere())
            keepNumberComparisons(query_node->getWhere(), table_expression, types, declared_columns, outside_filters, casts);
        if (query_node->hasPrewhere())
            keepNumberComparisons(query_node->getPrewhere(), table_expression, types, declared_columns, outside_filters, casts);
    }
    castColumnsToTypes(query_tree, table_expression, types, declared_columns, context, casts, keep_nullable, using_key_columns, &named_casts);
    if (query_node)
        nameCastsLikeColumns(*query_node, named_casts);
}

}
