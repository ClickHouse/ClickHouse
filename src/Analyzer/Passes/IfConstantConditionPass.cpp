#include <Analyzer/Passes/IfConstantConditionPass.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <Common/checkStackSize.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/Utils.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool cast_string_to_dynamic_use_inference;
    extern const SettingsBool cast_string_to_variant_use_inference;
    extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
}

namespace
{

bool canCastPreserveIfSemantics(const DataTypePtr & from_type, const DataTypePtr & to_type, const Settings & settings)
{
    checkStackSize();

    /// `castColumn` keeps a `UInt8` or `Bool` byte for a `Bool` result, whereas `_CAST` normalizes non-zero bytes to `1`.
    /// `_CAST` removes `LowCardinality` and `Nullable` first and normalizes even `Bool` to `Bool`, also as an element of a container.
    const auto from_leaf_type = removeNullable(removeLowCardinality(from_type));
    const auto to_leaf_type = removeNullable(removeLowCardinality(to_type));
    if (isUInt8(from_leaf_type) && (isBool(to_leaf_type) || isSimpleAggregateFunctionOfBool(*to_leaf_type)))
        return false;

    if (isSameType(*from_type, *to_type))
        return true;

    if (isNothing(from_type))
        return true;

    if (from_type->onlyNull())
        return canContainNull(*to_type);

    /// `if` and `multiIf` strip `LowCardinality` recursively before converting to `Variant` or `Dynamic`,
    /// whereas `_CAST` rejects `LowCardinality` to `Variant` and keeps `LowCardinality` inside `Dynamic`.
    /// `_CAST` also honors string-inference settings that `castColumn` leaves disabled.
    if (isVariant(to_type) || isDynamic(to_type))
    {
        if (recursiveRemoveLowCardinality(from_type).get() != from_type.get())
            return false;

        if (isStringOrFixedString(removeNullable(from_type)))
        {
            if (isVariant(to_type) && settings[Setting::cast_string_to_variant_use_inference])
                return false;
            if (isDynamic(to_type) && settings[Setting::cast_string_to_dynamic_use_inference])
                return false;
        }

        return true;
    }

    if (const auto * from_lc = typeid_cast<const DataTypeLowCardinality *>(from_type.get()))
        return canCastPreserveIfSemantics(from_lc->getDictionaryType(), removeLowCardinality(to_type), settings);
    if (const auto * to_lc = typeid_cast<const DataTypeLowCardinality *>(to_type.get()))
        return canCastPreserveIfSemantics(from_type, to_lc->getDictionaryType(), settings);

    if (from_type->isNullable())
    {
        if (!to_type->isNullable())
            return false;
        return canCastPreserveIfSemantics(removeNullable(from_type), removeNullable(to_type), settings);
    }
    if (to_type->isNullable())
        return canCastPreserveIfSemantics(from_type, removeNullable(to_type), settings);

    if (const auto * from_array = typeid_cast<const DataTypeArray *>(from_type.get()))
    {
        const auto * to_array = typeid_cast<const DataTypeArray *>(to_type.get());
        return to_array && canCastPreserveIfSemantics(from_array->getNestedType(), to_array->getNestedType(), settings);
    }
    if (const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from_type.get()))
    {
        const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to_type.get());
        if (!to_tuple || from_tuple->getElements().size() != to_tuple->getElements().size())
            return false;
        for (size_t i = 0; i < from_tuple->getElements().size(); ++i)
        {
            if (!canCastPreserveIfSemantics(from_tuple->getElements()[i], to_tuple->getElements()[i], settings))
                return false;
        }
        return true;
    }
    if (const auto * from_map = typeid_cast<const DataTypeMap *>(from_type.get()))
    {
        const auto * to_map = typeid_cast<const DataTypeMap *>(to_type.get());
        return to_map
            && canCastPreserveIfSemantics(from_map->getKeyType(), to_map->getKeyType(), settings)
            && canCastPreserveIfSemantics(from_map->getValueType(), to_map->getValueType(), settings);
    }

    /// `FunctionIf::castForIf` preserves trailing NUL padding on `FixedString` to `String`, whereas `_CAST` trims it.
    if (isFixedString(from_type) && isString(to_type))
        return false;

    /// `Object` (`JSON`) casts in `_CAST` read session format settings that `castColumn` ignores.
    if (isObject(to_type))
        return false;

    /// `AggregateFunction` states may differ in ways `_CAST` rejects.
    if (WhichDataType(to_type).isAggregateFunction())
        return false;

    /// `castColumn` uses `DateTimeOverflowBehavior::Saturate`, while `_CAST` uses the session setting.
    if (isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(to_type))
    {
        if (settings[Setting::date_time_overflow_behavior].value == FormatSettings::DateTimeOverflowBehavior::Saturate)
            return true;

        if (from_type->getTypeId() == to_type->getTypeId())
        {
            if (isDateTime64(from_type) || isTime64(from_type))
                return getDecimalScale(*from_type) == getDecimalScale(*to_type);
            return true;
        }

        if (isDate(from_type) && (isDate32(to_type) || isDateTime64(to_type)))
            return true;
        if (isDateTime(from_type) && isDateTime64(to_type))
            return true;

        return false;
    }

    return true;
}

/// The planner tells GROUP BY keys apart by expression and by column source, not by the aliases in the expression.
/// A column is named after the unique alias of its source instead, so that comparing keys does not compare sources.
QueryTreeNodePtr cloneForComparison(const QueryTreeNodePtr & node)
{
    auto name_after_source = [](QueryTreeNodePtr & current)
    {
        const auto * column_node = current->as<ColumnNode>();
        if (!column_node)
            return;
        auto source = column_node->getColumnSourceOrNull();
        if (source && source->hasAlias())
            current = std::make_shared<ColumnNode>(
                NameAndTypePair{source->getAlias() + "." + column_node->getColumnName(), column_node->getColumnType()},
                TableExpressionNodeWeakPtr{});
    };

    auto result = node->clone();
    name_after_source(result);
    std::vector<IQueryTreeNode *> nodes{result.get()};
    while (!nodes.empty())
    {
        auto * current = nodes.back();
        nodes.pop_back();
        current->removeAlias();
        for (auto & child : current->getChildren())
        {
            if (!child || child->getNodeType() == QueryTreeNodeType::QUERY || child->getNodeType() == QueryTreeNodeType::UNION)
                continue;
            name_after_source(child);
            nodes.push_back(child.get());
        }
    }
    return result;
}

std::optional<bool> tryGetConstantCondition(const ConstantNode & constant_node)
{
    const auto & value = constant_node.getValue();
    switch (value.getType())
    {
        case Field::Types::Int64:
            return value.safeGet<Int64>() != 0;
        case Field::Types::UInt64:
            return value.safeGet<UInt64>() != 0;
        case Field::Types::Bool:
            return value.safeGet<bool>();
        default:
            return {};
    }
}

class IfConstantConditionVisitor : public InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * query_node = node->as<QueryNode>())
            skip_query_folding.push_back(ifConstantConditionFoldingMergesGroupingKeys(*query_node, getContext()));
    }

    /// After the arguments, so that a chain collapses in one visit and visiting a shared node again is a no-op.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            skip_query_folding.pop_back();
            return;
        }

        if (!skip_query_folding.empty() && skip_query_folding.back())
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || (function_node->getFunctionName() != "if" && function_node->getFunctionName() != "multiIf"))
            return;

        if (function_node->getArguments().getNodes().size() != 3)
            return;

        auto & first_argument = function_node->getArguments().getNodes()[0];
        const auto * first_argument_constant_node = first_argument->as<ConstantNode>();
        if (!first_argument_constant_node)
            return;

        const auto condition = tryGetConstantCondition(*first_argument_constant_node);
        if (!condition)
            return;
        const bool condition_boolean_value = *condition;

        const auto & arguments = function_node->getArguments().getNodes();
        QueryTreeNodePtr argument_node = arguments[condition_boolean_value ? 1 : 2];
        const auto & dropped_node = arguments[condition_boolean_value ? 2 : 1];

        /// Aggregate functions and `arrayJoin` decide the number of rows, so a branch with them must not be dropped.
        if (!isQueryOrUnionNode(dropped_node) && (hasAggregateFunctionNodes(dropped_node) || hasFunctionNode(dropped_node, "arrayJoin")))
            return;

        const auto function_result_type = function_node->getFunctionOrThrow()->getResultType();
        const auto argument_result_type = argument_node->getResultType();

        /// `equals` does not tell `Bool` from `UInt8`: `if(0, x, b)` is `UInt8` for `x UInt8, b Bool`.
        if (isSameType(*node->getResultType(), *argument_result_type))
        {
            node = argument_node;
            return;
        }

        /// A `group_by_use_nulls` copy of a GROUP BY key is the key made Nullable: fold it like the key and keep it Nullable.
        if (isSameType(*function_result_type, *argument_result_type))
        {
            const auto argument_node_type = argument_node->getNodeType();
            const bool argument_can_be_nullable = argument_node_type == QueryTreeNodeType::COLUMN
                || (argument_node_type == QueryTreeNodeType::FUNCTION && argument_node->as<FunctionNode &>().isOrdinaryCall());
            if (argument_can_be_nullable)
            {
                auto nullable_argument_node = argument_node->clone();
                nullable_argument_node->convertToNullable();
                node = std::move(nullable_argument_node);
            }
            return;
        }

        if (!canCastPreserveIfSemantics(argument_result_type, function_result_type, getSettings()))
            return;

        auto cast_node = foldConstantCast(createCastFunction(argument_node, function_result_type, getContext()));
        if (function_node->isConvertedToNullable())
            cast_node->convertToNullable();
        node = std::move(cast_node);
    }

private:
    /// Whether folding is skipped in the expressions of each enclosing query; nested queries decide for themselves.
    std::vector<bool> skip_query_folding;
};

class AggregateFunctionIfConstantConditionVisitor : public InDepthQueryTreeVisitorWithContext<AggregateFunctionIfConstantConditionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<AggregateFunctionIfConstantConditionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isAggregationCall())
            return;

        auto & arguments = function_node->getArguments().getNodes();
        if (arguments.empty())
            return;

        /// Only the outermost combinator takes the condition as the last argument. It is checked first, because the last
        /// argument of another function can be a constant too large to be a `Field`.
        const auto & function_name = function_node->getFunctionName();
        auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(function_name);
        if (!combinator || combinator->getName() != "If")
            return;

        const auto * condition_node = arguments.back()->as<ConstantNode>();
        if (!condition_node || tryGetConstantCondition(*condition_node) != true)
            return;

        DataTypes argument_types;
        for (size_t i = 0; i + 1 < arguments.size(); ++i)
            argument_types.push_back(arguments[i]->getResultType());

        const auto & if_function = function_node->getAggregateFunction();
        const auto & parameters = if_function->getParameters();
        const auto name = function_name.substr(0, function_name.size() - combinator->getName().size());
        /// The shards of a distributed query resolve the name again, and a renamed function is another one:
        /// `countDistinct` is `count_distinct_implementation`, but `countDistinctIf` may be the exact `count` with -Distinct.
        /// A user defined function of that name is resolved before an aggregate function.
        if (QueryAnalyzer::rewriteAggregateFunctionNameIfNeeded(name, NullsAction::EMPTY, argument_types, parameters, getContext()) != name
            || UserDefinedSQLFunctionFactory::instance().has(name)
            || UserDefinedExecutableFunctionFactory::has(name, getContext())) /// NOLINT(readability-static-accessed-through-instance)
            return;

        AggregateFunctionProperties properties;
        auto function = AggregateFunctionFactory::instance().get(name, NullsAction::EMPTY, argument_types, parameters, properties);

        /// Not the same for a few functions with `Nullable` arguments, for example returning a `Tuple` or a state.
        if (!isSameType(*function->getResultType(), *if_function->getResultType()))
            return;

        arguments.pop_back();
        function_node->resolveAsAggregateFunction(std::move(function));
    }
};

}

/// ROLLUP, CUBE and GROUPING SETS take their grouping sets from the distinct keys, so folding may make two keys
/// equal only if they are in the same grouping sets; a ROLLUP or CUBE key is told apart by its position.
bool ifConstantConditionFoldingMergesGroupingKeys(const QueryNode & query_node, const ContextPtr & context)
{
    if (!query_node.isGroupByWithRollup() && !query_node.isGroupByWithCube() && !query_node.isGroupByWithGroupingSets())
        return false;

    QueryTreeNodePtrWithLocalHashMap<std::vector<size_t>> key_grouping_sets;
    auto add_key = [&](const QueryTreeNodePtr & key, size_t grouping_set)
    {
        auto & grouping_sets = key_grouping_sets[cloneForComparison(key)];
        if (grouping_sets.empty() || grouping_sets.back() != grouping_set)
            grouping_sets.push_back(grouping_set);
    };

    const auto & group_by_nodes = query_node.getGroupBy().getNodes();
    for (size_t i = 0; i < group_by_nodes.size(); ++i)
    {
        if (query_node.isGroupByWithGroupingSets())
        {
            for (const auto & key : group_by_nodes[i]->as<ListNode &>().getNodes())
                add_key(key, i);
        }
        else
        {
            add_key(group_by_nodes[i], i);
        }
    }

    QueryTreeNodePtrWithLocalHashMap<const std::vector<size_t> *> folded_key_grouping_sets;
    for (const auto & [key, grouping_sets] : key_grouping_sets)
    {
        auto folded_key = key.node->clone();
        IfConstantConditionVisitor(context).visit(folded_key);
        auto [it, inserted] = folded_key_grouping_sets.emplace(std::move(folded_key), &grouping_sets);
        if (!inserted && *it->second != grouping_sets)
            return true;
    }

    return false;
}

void IfConstantConditionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    IfConstantConditionVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

void AggregateFunctionIfConstantConditionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    AggregateFunctionIfConstantConditionVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
