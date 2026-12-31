#include <Analyzer/Passes/IfChainToMultiIfPass.h>


#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Passes/OptimizeKeyExpressionsUtils.h>
#include <Analyzer/QueryNode.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/Utils.h>
#include <Functions/multiIf.h>

#include <unordered_set>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_execute_multiif_columnar;
    extern const SettingsBool optimize_if_chain_to_multiif;
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool allow_lossy_numeric_supertype;
}

namespace
{

/// The `if` nodes of the query, outside of its subqueries, that are `GROUP BY` keys, collected before any of them is rewritten.
std::unordered_set<QueryTreeNodePtr> collectGroupByKeyIfNodes(const QueryNode & query_node)
{
    auto is_if = [](const QueryTreeNodePtr & node)
    {
        const auto * function_node = node->as<FunctionNode>();
        return function_node && function_node->getFunctionName() == "if" && function_node->getArguments().getNodes().size() == 3;
    };

    auto if_keys = getGroupByKeys(query_node);
    std::erase_if(if_keys, [&](const auto & key) { return !is_if(key); });

    std::unordered_set<QueryTreeNodePtr> result;
    if (if_keys.empty())
        return result;

    std::vector<const IQueryTreeNode *> nodes{&query_node};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        for (const auto & child : node->getChildren())
        {
            if (!child || child->getNodeType() == QueryTreeNodeType::QUERY || child->getNodeType() == QueryTreeNodeType::UNION)
                continue;
            if (is_if(child) && isGroupByKeyAfterAggregation(child, if_keys))
                result.insert(child);
            nodes.push_back(child.get());
        }
    }
    return result;
}

class IfChainToMultiIfPassVisitor : public InDepthQueryTreeVisitorWithContext<IfChainToMultiIfPassVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IfChainToMultiIfPassVisitor>;
    using Base::Base;

    explicit IfChainToMultiIfPassVisitor(FunctionOverloadResolverPtr multi_if_function_ptr_, ContextPtr context)
        : Base(std::move(context))
        , multi_if_function_ptr(std::move(multi_if_function_ptr_))
    {
        group_by_key_if_nodes_stack.emplace_back();
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * query_node = node->as<QueryNode>())
        {
            group_by_key_if_nodes_stack.push_back(
                getSettings()[Setting::optimize_if_chain_to_multiif] ? collectGroupByKeyIfNodes(*query_node) : std::unordered_set<QueryTreeNodePtr>{});
            return;
        }

        if (!getSettings()[Setting::optimize_if_chain_to_multiif])
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || function_node->getFunctionName() != "if" || function_node->getArguments().getNodes().size() != 3)
            return;

        auto & function_node_arguments = function_node->getArguments().getNodes();

        /// `if` and `multiIf` convert branches in different ways, and an inner `if` first converts its branches to its own type.
        /// So only the `if` functions whose branches do not need a conversion are flattened.
        const auto result_type = function_node->getFunctionOrThrow()->getResultType();
        const auto value_type = removeLowCardinalityAndNullable(result_type);
        auto needs_conversion = [&](const QueryTreeNodePtr & branch)
        {
            const auto type = branch->getResultType();
            return !type->onlyNull() && !isSameType(*removeLowCardinalityAndNullable(type), *value_type);
        };

        if (needs_conversion(function_node_arguments[1]) || needs_conversion(function_node_arguments[2]))
            return;

        std::vector<QueryTreeNodePtr> multi_if_arguments;
        multi_if_arguments.insert(multi_if_arguments.end(), function_node_arguments.begin(), function_node_arguments.end());

        QueryTreeNodePtr if_chain_node = multi_if_arguments.back();

        /// The last `if` of the chain with exactly the result type, and its position in the `multiIf` arguments.
        QueryTreeNodePtr last_same_type_if;
        size_t last_same_type_if_position = 0;

        while (true)
        {
            /// Check if last `multiIf` argument is `if` function
            auto * if_chain_function_node = if_chain_node->as<FunctionNode>();
            if (!if_chain_function_node || if_chain_function_node->getFunctionName() != "if" || if_chain_function_node->getArguments().getNodes().size() != 3)
                break;

            /// A `GROUP BY` key is read from the aggregation result, so it is not spliced into the chain.
            if (if_chain_function_node->isConvertedToNullable() || group_by_key_if_nodes_stack.back().contains(if_chain_node))
                break;

            if (isSameType(*if_chain_node->getResultType(), *result_type))
            {
                last_same_type_if = if_chain_node;
                last_same_type_if_position = multi_if_arguments.size() - 1;
            }

            /// An `if` that converts a branch stays in the last `multiIf` argument, which must have exactly the result type:
            /// a cast from `Bool` to `Nullable(Bool)` would change a value that the `if` took from a `UInt8` branch.
            auto & if_chain_function_node_arguments = if_chain_function_node->getArguments().getNodes();
            if (needs_conversion(if_chain_function_node_arguments[1]) || needs_conversion(if_chain_function_node_arguments[2]))
            {
                if (!last_same_type_if)
                    return;

                multi_if_arguments.resize(last_same_type_if_position);
                multi_if_arguments.push_back(std::move(last_same_type_if));
                break;
            }

            /// Replace last `multiIf` argument with `if` function arguments

            multi_if_arguments.pop_back();

            multi_if_arguments.insert(multi_if_arguments.end(), if_chain_function_node_arguments.begin(), if_chain_function_node_arguments.end());

            /// Use last `multiIf` argument for next check
            if_chain_node = multi_if_arguments.back();
        }

        /// Do not replace `if` with 3 arguments to `multiIf`
        if (multi_if_arguments.size() <= 3)
            return;

        auto multi_if_function = std::make_shared<FunctionNode>("multiIf");
        multi_if_function->getArguments().getNodes() = std::move(multi_if_arguments);
        multi_if_function->resolveAsFunction(multi_if_function_ptr->build(multi_if_function->getArgumentColumns()));

        /// Ignore if returned type changed. `equals` is not enough, it ignores time zones.
        /// Example : SELECT now64(if(Null, NULL, if(Null, nan, toFloat64(number))), Null) FROM numbers(2)
        if (!isSameTypeWithTimeZones(*multi_if_function->getResultType(), *result_type))
            return;

        /// A `group_by_use_nulls` copy of a GROUP BY key is the key made Nullable: rewrite it like the key and keep it Nullable.
        if (function_node->isConvertedToNullable())
            multi_if_function->convertToNullable();

        node = std::move(multi_if_function);
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
            group_by_key_if_nodes_stack.pop_back();
    }

private:
    FunctionOverloadResolverPtr multi_if_function_ptr;

    /// For each enclosing query, its `if` nodes that are `GROUP BY` keys; the first set is for an expression outside of any query.
    std::vector<std::unordered_set<QueryTreeNodePtr>> group_by_key_if_nodes_stack;
};

}

void IfChainToMultiIfPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    const auto & settings = context->getSettingsRef();
    /// Build the synthesized `multiIf` without the `optimize_if_transform_const_strings_to_lowcardinality`
    /// optimization so its result type matches the `if` chain it replaces. The outer `if` of a chain has
    /// a nested `if` (not a constant) as its else-branch, so - because `FunctionIf` strips
    /// `LowCardinality` from its arguments before inferring the return type - it always resolves to a
    /// plain (non-`LowCardinality`) `String`. If the `multiIf` were built with the optimization it would
    /// instead see all the constant string leaves and resolve to `LowCardinality(String)`; the type would
    /// then differ from the original `if`, the type-equality guard in the visitor would reject the rewrite,
    /// and enabling the setting would silently disable `optimize_if_chain_to_multiif` for exactly the
    /// constant-string chains this optimization targets.
    auto multi_if_function_ptr = createInternalMultiIfOverloadResolver(
        settings[Setting::allow_execute_multiif_columnar],
        settings[Setting::use_variant_as_common_type],
        settings[Setting::allow_lossy_numeric_supertype],
        /*optimize_if_transform_const_strings_to_lowcardinality=*/false);
    IfChainToMultiIfPassVisitor visitor(std::move(multi_if_function_ptr), std::move(context));
    visitor.visit(query_tree_node);
}
}
