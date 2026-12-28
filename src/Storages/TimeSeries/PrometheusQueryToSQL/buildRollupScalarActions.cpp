#include <Storages/TimeSeries/PrometheusQueryToSQL/buildRollupScalarActions.h>

#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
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
    ActionsDAG buildScalarAction(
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
        /// `ActionsDAG::mergeInplace` binds each input to the preceding output by name.
        expression->setAlias(ColumnNames::Value);
        return analyzeExpressionToActionsDAG(expression, input_columns, context, /*add_aliases=*/ true);
    }
}

ExpressionActionsPtr buildRollupScalarActions(
    std::span<const RollupExpression::ScalarOperation> operations, const ContextPtr & context)
{
    chassert(!operations.empty());
    const NamesAndTypesList input_columns{{ColumnNames::Value, make_intrusive<DataTypeFloat64>()}};
    /// Keep each AST small because `%` clones its operands. Join the DAGs before building the executable actions.
    auto dag = buildScalarAction(operations.front(), input_columns, context);
    for (const auto & op : operations.subspan(1))
        dag.mergeInplace(buildScalarAction(op, input_columns, context));
    if (operations.size() > 1)
        dag.removeUnusedActions(/*allow_remove_inputs=*/ false);

    return std::make_shared<ExpressionActions>(std::move(dag), ExpressionActionsSettings(context), /*project_inputs=*/ true);
}

}
