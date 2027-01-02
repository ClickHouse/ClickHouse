#include <Analyzer/Passes/ShardNumColumnToFunctionPass.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/Context.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>

#include <Planner/PlannerJoinTree.h>

namespace DB
{

namespace
{

class ShardNumColumnToFunctionVisitor : public InDepthQueryTreeVisitorWithContext<ShardNumColumnToFunctionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<ShardNumColumnToFunctionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * query_node = node->as<QueryNode>())
        {
            if (!isLeftDistributedTableReadSeparately(query_node->getJoinTreeNode(), getSettings()))
                tables_queries_are_sent_for.insert(extractLeftTableExpression(query_node->getJoinTreeNodeTyped()).get());
            return;
        }

        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        if (!isShardNumVirtualColumn(*column_node) || !tables_queries_are_sent_for.contains(column_node->getColumnSource().get()))
            return;

        const auto column_type = column_node->getColumnType();
        const auto shard_num_column_numeric_type = column_type->isNullable() ? typeid_cast<const DataTypeNullable *>(column_type.get())->getNestedType() : column_type;

        auto shard_num_function_node = std::make_shared<FunctionNode>("shardNum");
        auto shard_num_function = FunctionFactory::instance().get(shard_num_function_node->getFunctionName(), getContext());
        shard_num_function_node->resolveAsFunction(shard_num_function->build(shard_num_function_node->getArgumentColumns()));
        const auto & function_result_type = shard_num_function_node->getResultType();

        if (!function_result_type->equals(*shard_num_column_numeric_type))
            return;

        node = std::move(shard_num_function_node);
        if (column_type->isNullable())
            node = createCastFunction(node, column_type, getContext());
    }

private:
    std::unordered_set<const IQueryTreeNode *> tables_queries_are_sent_for;
};

}

void ShardNumColumnToFunctionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    ShardNumColumnToFunctionVisitor visitor(context);
    visitor.visit(query_tree_node);
}

}
