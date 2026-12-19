#include <Analyzer/Passes/FuseFunctionsPass.h>

#include <Common/FieldVisitorConvertToNumber.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/TableNode.h>

#include <Storages/IStorage.h>
#include <Storages/ProjectionsDescription.h>

#include <ranges>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_syntax_fuse_functions;
    extern const SettingsBool optimize_use_projections;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

bool canFuseToSumCount(const DataTypePtr & type)
{
    WhichDataType t(type);
    return t.isInt() || t.isUInt() || t.isFloat() || t.isDecimal();
}

bool sourceHasAggregateProjections(const QueryTreeNodePtr & source, const ContextPtr & context)
{
    auto * table_node = source->as<TableNode>();
    if (!table_node)
        return false;

    if (!context->getSettingsRef()[Setting::optimize_use_projections])
        return false;

    auto metadata = table_node->getStorage()->getInMemoryMetadataPtr(context, false);
    for (const auto & projection : metadata->projections)
    {
        if (projection.type == ProjectionDescription::Type::Aggregate)
            return true;
    }
    return false;
}

class CollectColumnSourcesVisitor : public InDepthQueryTreeVisitor<CollectColumnSourcesVisitor, true>
{
public:

    void visitImpl(const QueryTreeNodePtr & node)
    {
        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            return;

        column_sources.insert(column_source);
    }

    std::unordered_set<QueryTreeNodePtr> column_sources;
};

class FuseFunctionsVisitor : public InDepthQueryTreeVisitorWithContext<FuseFunctionsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<FuseFunctionsVisitor>;
    using Base::Base;

    explicit FuseFunctionsVisitor(const std::unordered_set<String> names_to_collect_, ContextPtr context)
        : Base(std::move(context))
        , names_to_collect(names_to_collect_)
    {}

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_syntax_fuse_functions])
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isAggregationCall() || !names_to_collect.contains(function_node->getFunctionName()))
            return;

        if (function_node->getResultType()->isNullable())
            /// Do not apply to functions with Nullable result type, because `sumCount` handles it different from `sum` and `avg`.
            return;

        const auto & argument_nodes = function_node->getArguments().getNodes();
        if (argument_nodes.size() != 1)
            /// Do not apply for `count()` with without arguments or `count(*)`, only `count(x)` is supported.
            return;

        auto argument_with_source = createArgumentWithSource(argument_nodes[0]);
        if (!argument_with_source)
            return;

        argument_to_functions_mapping[*argument_with_source].insert(&node);
    }

    using ArgumentWithSource = std::pair<QueryTreeNodePtrWithLocalHash, QueryTreeNodePtr>;

    std::optional<ArgumentWithSource> createArgumentWithSource(const QueryTreeNodePtr & argument)
    {
        CollectColumnSourcesVisitor visitor;
        visitor.visit(argument);
        if (visitor.column_sources.size() != 1)
            return std::nullopt;
        return std::make_pair(argument, *visitor.column_sources.begin());
    }

    struct ArgumentWithSourceHash
    {
        size_t operator()(const ArgumentWithSource & p) const noexcept
        {
            return p.first.hash.low64 ^ std::hash<const void *>{}(p.second.get());
        }
    };

    /// (argument, source) -> {list of sum/count/avg functions with this argument}
    using NodePtrSet = std::unordered_set<QueryTreeNodePtr *>;
    std::unordered_map<ArgumentWithSource, NodePtrSet, ArgumentWithSourceHash> argument_to_functions_mapping;

private:
    std::unordered_set<String> names_to_collect;
};

FunctionNodePtr createResolvedAggregateFunction(
    const String & name, const QueryTreeNodePtr & argument, const Array & parameters = {})
{
    auto function_node = std::make_shared<FunctionNode>(name);

    if (!parameters.empty())
    {
        QueryTreeNodes parameter_nodes;
        for (const auto & param : parameters)
            parameter_nodes.emplace_back(std::make_shared<ConstantNode>(param));
        function_node->getParameters().getNodes() = std::move(parameter_nodes);
    }
    function_node->getArguments().getNodes() = { argument };

    AggregateFunctionProperties properties;
    function_node->resolveAsAggregateFunction(
        AggregateFunctionFactory::instance().get(name, NullsAction::EMPTY, {argument->getResultType()}, parameters,
                                                 properties));

    return function_node;
}

QueryTreeNodePtr createArrayElementFunction(const ContextPtr & context, QueryTreeNodePtr argument, UInt64 index)
{
    return FunctionNode::from_args("arrayElement", context, argument, std::make_shared<ConstantNode>(index));
}

void replaceWithSumCount(QueryTreeNodePtr & node, const FunctionNodePtr & sum_count_node, ContextPtr context)
{
    auto sum_count_result_type = boost::dynamic_pointer_cast<const DataTypeTuple>(sum_count_node->getResultType());
    if (!sum_count_result_type || sum_count_result_type->getElements().size() != 2)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Unexpected return type '{}' of function '{}', should be tuple of two elements",
            sum_count_node->getResultType(), sum_count_node->getFunctionName());
    }

    String function_name = node->as<const FunctionNode &>().getFunctionName();

    /// Preserve the original column name so that consumers that match columns by name
    /// (e.g. StorageBuffer union, Distributed queries) see the same names regardless of fusion.
    auto original_column_name = node->formatConvertedASTForErrorMessage();

    if (function_name == "sum")
    {
        chassert(node->getResultType()->equals(*sum_count_result_type->getElement(0)));
        node = createTupleElementFunction(context, sum_count_node, 1);
    }
    else if (function_name == "count")
    {
        chassert(node->getResultType()->equals(*sum_count_result_type->getElement(1)));
        node = createTupleElementFunction(context, sum_count_node, 2);
    }
    else if (function_name == "avg")
    {
        auto sum_result = createTupleElementFunction(context, sum_count_node, 1);
        auto count_result = createTupleElementFunction(context, sum_count_node, 2);
        /// To avoid integer division by zero
        node = FunctionNode::from_args("divide", context, sum_result,
                                       FunctionNode::from_args("toFloat64", context, count_result));
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported function '{}'", function_name);
    }

    node->setAlias(original_column_name);
}

/// Copies a replacement built by `replaceWithSumCount`, keeping `sum_count_node` shared.
QueryTreeNodePtr copySumCountReplacement(const QueryTreeNodePtr & node, const QueryTreeNodePtr & sum_count_node)
{
    if (node == sum_count_node)
        return sum_count_node;

    const auto * function_node = node->as<FunctionNode>();
    if (!function_node)
        return node->clone();

    auto copy = FunctionNode::make_shared_function(function_node->getFunctionName(),
                                                   std::ranges::to<QueryTreeNodes>(
                                                       std::ranges::transform_view(
                                                           function_node->getArguments().getNodes(),
                                                           [&](const auto &n)
                                                           {
                                                               return copySumCountReplacement(n, sum_count_node);
                                                           })),
                                                   function_node->getFunctionOrThrow());
    copy->setAlias(node->getAlias());
    return copy;
}

void tryFuseSumCountAvg(QueryTreeNodePtr query_tree_node, ContextPtr context)
{
    FuseFunctionsVisitor visitor({"sum", "count", "avg"}, context);
    visitor.visit(query_tree_node);

    for (auto & [argument, nodes] : visitor.argument_to_functions_mapping)
    {
        if (nodes.size() < 2)
            continue;

        /// Require at least 2 distinct function names (e.g. sum + count, sum + avg).
        /// ORDER BY ALL can duplicate a single aggregate function node, making nodes.size() >= 2
        /// even though there is only one unique function — fusing in that case is wrong.
        {
            std::unordered_set<String> distinct_names;
            for (auto * node : nodes)
                distinct_names.insert((*node)->as<const FunctionNode &>().getFunctionName());
            if (distinct_names.size() < 2)
                continue;
        }

        if (isNullableOrLowCardinalityNullable(argument.first.node->getResultType()))
            /// Do not apply to functions with Nullable/LowCardinality(Nullable) arguments, because `sumCount` handles it different from `sum` and `avg`.
            continue;

        if (!canFuseToSumCount(argument.first.node->getResultType()))
            /// Only allow types supported by the `sumCount` aggregate function: Int, UInt, Float, Decimal.
            continue;

        if (sourceHasAggregateProjections(argument.second, context))
            /// Fusion breaks projection matching because the optimizer cannot match `sumCount` to projections defined with `sum`, `count`, or `avg`.
            continue;

        auto sum_count_node = createResolvedAggregateFunction("sumCount", argument.first.node);

        /// Alias-less, unparenthesized nodes of one function over a column format the same, so their replacements are equal.
        const bool argument_is_column = argument.first.node->getNodeType() == QueryTreeNodeType::COLUMN;
        std::unordered_map<String, QueryTreeNodePtr> replacement_by_function;
        for (auto * node : nodes)
        {
            chassert(node);
            if (!argument_is_column || (*node)->hasAlias() || (*node)->isParenthesized())
            {
                replaceWithSumCount(*node, sum_count_node, context);
                continue;
            }

            auto & replacement = replacement_by_function[(*node)->as<const FunctionNode &>().getFunctionName()];
            if (replacement)
            {
                *node = copySumCountReplacement(replacement, sum_count_node);
            }
            else
            {
                replaceWithSumCount(*node, sum_count_node, context);
                replacement = *node;
            }
        }
    }
}

/// Collect the distinct quantile levels requested across `nodes`, sorted ascending for determinism.
/// Returns the list of levels plus a parallel vector mapping each input node to its level's index.
struct QuantileLevelMapping
{
    Array unique_levels;
    std::vector<size_t> level_index_per_node;
};

QuantileLevelMapping collectUniqueQuantileLevels(const std::vector<QueryTreeNodePtr *> & nodes)
{
    std::vector<Float64> levels_per_node;
    levels_per_node.reserve(nodes.size());

    for (const auto * node : nodes)
    {
        const FunctionNode & function_node = (*node)->as<const FunctionNode &>();
        const auto & function_name = function_node.getFunctionName();

        const auto & parameter_nodes = function_node.getParameters().getNodes();
        if (parameter_nodes.empty())
        {
            levels_per_node.push_back(0.5); /// default value
            continue;
        }

        if (parameter_nodes.size() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function '{}' should have exactly one parameter", function_name);

        const auto * constant_node = parameter_nodes.front()->as<ConstantNode>();
        if (!constant_node)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function '{}' should have constant parameter", function_name);

        /// The level is converted exactly as the aggregate function itself converts it (see
        /// `QuantileLevels`), so a level written as an integer literal, `quantile(1)(x)`, is
        /// accepted here too. Resolution of the original function has already validated it.
        levels_per_node.push_back(applyVisitor(FieldVisitorConvertToNumber<Float64>(), constant_node->getValue()));
    }

    /// Build the unique, sorted list of levels.
    std::vector<Float64> sorted_unique_levels = levels_per_node;
    std::sort(sorted_unique_levels.begin(), sorted_unique_levels.end());
    sorted_unique_levels.erase(std::unique(sorted_unique_levels.begin(), sorted_unique_levels.end()), sorted_unique_levels.end());

    QuantileLevelMapping result;
    result.unique_levels.reserve(sorted_unique_levels.size());
    for (Float64 level : sorted_unique_levels)
        result.unique_levels.push_back(level);

    result.level_index_per_node.reserve(nodes.size());
    for (Float64 level : levels_per_node)
    {
        auto it = std::lower_bound(sorted_unique_levels.begin(), sorted_unique_levels.end(), level);
        result.level_index_per_node.push_back(static_cast<size_t>(it - sorted_unique_levels.begin()));
    }

    return result;
}

void tryFuseQuantiles(QueryTreeNodePtr query_tree_node, ContextPtr context)
{
    FuseFunctionsVisitor visitor_quantile({"quantile"}, context);
    visitor_quantile.visit(query_tree_node);

    for (auto & [argument, nodes_set] : visitor_quantile.argument_to_functions_mapping)
    {
        if (nodes_set.size() < 2)
            continue;

        std::vector<QueryTreeNodePtr *> nodes(nodes_set.begin(), nodes_set.end());

        /// Group references by the requested quantile level. Multiple references to the same
        /// level share the same `arrayElement` extraction from the fused `quantiles` call — this
        /// keeps all copies structurally identical so they can co-exist under the same alias
        /// (AST serialization for distributed dispatch checks `MULTIPLE_EXPRESSIONS_FOR_ALIAS`
        /// by tree hash, which only trips when two nodes with the same alias differ).
        auto mapping = collectUniqueQuantileLevels(nodes);

        /// Nothing to fuse if there is only one distinct level (e.g. the user wrote the same
        /// `quantile(0.99)(x)` in SELECT, HAVING, and ORDER BY). Rewriting to
        /// `arrayElement(quantiles(0.99)(x), 1)` is strictly worse than the original call.
        if (mapping.unique_levels.size() < 2)
            continue;

        auto quantiles_node = createResolvedAggregateFunction("quantiles", argument.first.node, mapping.unique_levels);
        auto result_array_type = boost::dynamic_pointer_cast<const DataTypeArray>(quantiles_node->getResultType());
        if (!result_array_type)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected return type '{}' of function '{}', should be array",
                quantiles_node->getResultType(), quantiles_node->getFunctionName());

        for (size_t i = 0; i < nodes.size(); ++i)
        {
            auto original_column_name = (*nodes[i])->formatConvertedASTForErrorMessage();
            size_t array_index = mapping.level_index_per_node[i] + 1;
            *nodes[i] = createArrayElementFunction(context, quantiles_node, array_index);
            (*nodes[i])->setAlias(original_column_name);
        }
    }
}

}

void FuseFunctionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    tryFuseSumCountAvg(query_tree_node, context);
    tryFuseQuantiles(query_tree_node, context);
}

}
