#include <Analyzer/Passes/OptimizeLimitByFunctionKeysPass.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Passes/OptimizeKeyExpressionsUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_limit_by_function_keys;
}

namespace
{

class OptimizeLimitByFunctionKeysVisitor : public InDepthQueryTreeVisitorWithContext<OptimizeLimitByFunctionKeysVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeLimitByFunctionKeysVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_limit_by_function_keys])
            return;

        auto * query = node->as<QueryNode>();
        if (!query)
            return;

        if (!query->hasLimitBy())
            return;

        /// A `GROUP BY` key is not a function of other ones in subtotals: it can have a default value there.
        const bool has_subtotals = query->isGroupByWithRollup() || query->isGroupByWithCube() || query->isGroupByWithGroupingSets();
        auto & keys = query->getLimitBy().getNodes();
        const QueryTreeNodePtrWithLocalHashSet all_keys(keys.begin(), keys.end());
        removeKeysThatAreFunctionsOfOtherKeys(keys, has_subtotals ? getGroupByKeys(*query) : QueryTreeNodes{});

        /// A positional argument keeps the aliases that the projection loses, so a remote server can find different definitions of them.
        for (auto & key : keys)
            if (has_subtotals && isExpressionFunctionOfKeys(key, all_keys))
                removeAliasesRecursive(key);
    }
};

}

void OptimizeLimitByFunctionKeysPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OptimizeLimitByFunctionKeysVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
