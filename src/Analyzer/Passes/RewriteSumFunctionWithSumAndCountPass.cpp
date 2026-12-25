#include <Analyzer/Passes/RewriteSumFunctionWithSumAndCountPass.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionSkipNaN.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionFactory.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool aggregate_functions_skip_nan;
    extern const SettingsBool optimize_arithmetic_operations_in_aggregate_functions;
}

namespace
{

class RewriteSumFunctionWithSumAndCountVisitor : public InDepthQueryTreeVisitorWithContext<RewriteSumFunctionWithSumAndCountVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RewriteSumFunctionWithSumAndCountVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_arithmetic_operations_in_aggregate_functions])
            return;

        static const std::unordered_set<String> func_supported = {
            "plus",
            "minus"
        };

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isAggregationCall() || Poco::toLower(function_node->getFunctionName()) != "sum")
            return;

        const auto & function_nodes = function_node->getArguments().getNodes();
        if (function_nodes.size() != 1)
            return;

        const auto * func_plus_minus_node = function_nodes[0]->as<FunctionNode>();
        if (!func_plus_minus_node || !func_supported.contains(Poco::toLower(func_plus_minus_node->getFunctionName())))
            return;

        const auto & func_plus_minus_nodes = func_plus_minus_node->getArguments().getNodes();
        if (func_plus_minus_nodes.size() != 2)
            return;

        size_t column_id = 0;
        if (func_plus_minus_nodes[0]->as<ColumnNode>() && func_plus_minus_nodes[1]->as<ConstantNode>())
            column_id = 0;
        else if (func_plus_minus_nodes[0]->as<ConstantNode>() && func_plus_minus_nodes[1]->as<ColumnNode>())
            column_id = 1;
        else
            return;

        size_t literal_id = 1 - column_id;
        const auto * literal = func_plus_minus_nodes[literal_id]->as<ConstantNode>();
        if (!literal)
            return;

        const auto literal_type = literal->getResultType();
        if (!literal_type || !WhichDataType(literal_type).isNumber())
            return;

        /// With `aggregate_functions_skip_nan`, `sum` skips the rows in which the sum with the constant is NaN, and the
        /// rewritten expression is not the same. For a constant that is NaN or infinity, the skipped rows are not the rows
        /// in which the column is NaN: `inf - inf` is NaN. If every row of a group is skipped, `sum(-1 - x)` is 0, while
        /// `-1 * count(x) - sum(x)` is -0.
        if (getSettings()[Setting::aggregate_functions_skip_nan]
            && canAggregateFunctionSkipNaN(*function_node->getAggregateFunction()))
            return;

        const auto * column_node = func_plus_minus_nodes[column_id]->as<ColumnNode>();
        if (!column_node)
            return;

        /// For Nullable, `sum` and `count` skip the same NULL rows as `sum(a + c)`, and if all rows are NULL,
        /// `sum(a)` is NULL, the same as `sum(a + c)`.
        const auto column_type = column_node->getColumnType();
        if (!column_type || !isNumber(removeNullable(column_type)))
            return;

        /// `Decimal` addition computes in the native width of the decimal with an overflow check on every row:
        /// `sum(a + 4294967296)` over a `Decimal32` column adds `0` per row, and `sum(a + 1200000000)` throws
        /// `DECIMAL_OVERFLOW` for a row `999999999`. `sum(a) + 1200000000 * count(a)` does neither.
        if (isDecimal(removeNullable(column_type)) || isDecimal(literal_type))
            return;

        /// `sum` adds integers modulo 2^N for the width N of its result, and floats in `Float64`.
        const auto sum_type = removeNullable(function_node->getResultType());
        auto adds_like_sum = [&](const DataTypePtr & type)
        {
            const auto type_without_nullable = removeNullable(type);
            return isFloat(type_without_nullable) == isFloat(sum_type)
                && type_without_nullable->getSizeOfValueInMemory() == sum_type->getSizeOfValueInMemory();
        };

        /// `BFloat16` arithmetic rounds every row to `Float32`.
        if (const auto row_type = removeNullable(func_plus_minus_node->getResultType()); isFloat(row_type) && !adds_like_sum(row_type))
            return;

        auto argument = func_plus_minus_nodes[column_id];
        const auto lhs = std::make_shared<FunctionNode>("sum");
        lhs->getArguments().getNodes().push_back(argument);
        resolveAggregateFunctionNodeByName(*lhs, lhs->getFunctionName());

        if (!adds_like_sum(lhs->getResultType()))
        {
            argument = createCastFunction(argument, column_type->isNullable() ? makeNullable(sum_type) : sum_type, getContext());
            lhs->getArguments().getNodes()[0] = argument;
            resolveAggregateFunctionNodeByName(*lhs, lhs->getFunctionName());
        }

        const auto rhs_count = std::make_shared<FunctionNode>("count");
        rhs_count->getArguments().getNodes().push_back(argument);
        resolveAggregateFunctionNodeByName(*rhs_count, rhs_count->getFunctionName());

        const auto rhs = std::make_shared<FunctionNode>("multiply");
        rhs->markAsOperator();
        rhs->getArguments().getNodes().push_back(func_plus_minus_nodes[literal_id]);
        rhs->getArguments().getNodes().push_back(rhs_count);
        resolveOrdinaryFunctionNodeByName(*rhs, rhs->getFunctionName(), getContext());

        /// An integer `c * count(a)` is computed in 64 bits, which overflows for `a Float64` or `a Int128`.
        if (!adds_like_sum(rhs->getResultType()))
        {
            rhs->getArguments().getNodes()[0] = foldConstantCast(createCastFunction(func_plus_minus_nodes[literal_id], sum_type, getContext()));
            resolveOrdinaryFunctionNodeByName(*rhs, rhs->getFunctionName(), getContext());
        }

        auto new_node = std::make_shared<FunctionNode>(Poco::toLower(func_plus_minus_node->getFunctionName()));
        if (column_id == 0)
            new_node->getArguments().getNodes() = {lhs, rhs};
        else if (column_id == 1)
            new_node->getArguments().getNodes() = {rhs, lhs};

        resolveOrdinaryFunctionNodeByName(*new_node, new_node->getFunctionName(), getContext());

        if (!new_node)
            return;

        QueryTreeNodePtr res = std::move(new_node);

        if (!res->getResultType()->equals(*function_node->getResultType()))
            res = createCastFunction(res, function_node->getResultType(), getContext());

        node = std::move(res);
    }
};

}

void RewriteSumFunctionWithSumAndCountPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    RewriteSumFunctionWithSumAndCountVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
