#include <Storages/TimeSeries/PrometheusQueryToSQL/buildRollupScalarActions.h>

#include <DataTypes/DataTypesNumber.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyMathBinaryOperator.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <utility>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    ExpressionActionsPtr buildScalarAction(
        const RollupExpression::ScalarOperation & op, const NamesAndTypesList & input_columns, const ContextPtr & context)
    {
        ASTPtr left = make_intrusive<ASTIdentifier>(ColumnNames::Value);
        ASTPtr expression;
        if (!op.scalar)
            expression = makeASTFunction("negate", std::move(left));
        else
        {
            ASTPtr right = timeSeriesScalarToAST(*op.scalar);
            if (op.scalar_left)
                std::swap(left, right);
            expression = applyMathBinaryOperatorToAST(op.operator_name, std::move(left), std::move(right));
        }
        return analyzeExpressionToActions(expression, input_columns, context, /*add_aliases=*/ true);
    }
}

VectorWithMemoryTracking<ExpressionActionsPtr> buildRollupScalarActions(
    std::span<const RollupExpression::ScalarOperation> operations, const ContextPtr & context)
{
    const NamesAndTypesList input_columns{{ColumnNames::Value, make_intrusive<DataTypeFloat64>()}};
    VectorWithMemoryTracking<ExpressionActionsPtr> actions;
    actions.reserve(operations.size());
    /// Build one action per operator because `%` clones its operands and can duplicate the entire inner expression.
    for (const auto & op : operations)
        actions.push_back(buildScalarAction(op, input_columns, context));
    return actions;
}

}
