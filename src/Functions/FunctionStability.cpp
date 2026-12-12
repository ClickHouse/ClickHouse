#include <Functions/FunctionStability.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Common/typeid_cast.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>

#include <algorithm>
#include <bit>


namespace DB
{

bool isTimeZoneDependent(FunctionStability stability)
{
    return (stability & time_zone_dependencies) != FunctionStability::Stable;
}

FunctionStability withoutTimeZoneDependencies(FunctionStability stability)
{
    return static_cast<FunctionStability>(static_cast<uint8_t>(stability) & ~static_cast<uint8_t>(time_zone_dependencies)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
}

std::string_view getFunctionStabilityDependency(FunctionStability stability)
{
    /// The most severe dependency is the highest flag.
    switch (static_cast<FunctionStability>(std::bit_floor(static_cast<uint8_t>(stability))))
    {
        case FunctionStability::Stable:
            return "nothing but its arguments";
        case FunctionStability::DependsOnTimeZoneRules:
            return "the rules of a time zone other than UTC, which are updated in new releases";
        case FunctionStability::DependsOnDefaultTimeZone:
            return "the default time zone, which is taken from the server configuration or from the setting `session_timezone`";
        case FunctionStability::DependsOnConfiguration:
            return "the configuration of the server or the settings of a query";
        case FunctionStability::DependsOnVersion:
            return "the version of the server, and it is expected to change in new releases";
        case FunctionStability::DependsOnUserDefinedObject:
            return "an object defined by a user, which can be replaced or reloaded at any time";
    }
}

namespace
{

void collectFromDAG(const ActionsDAG & actions_dag, UnstableFunctions & res);

void collectFromFunction(const IFunctionBase & function, const ColumnsWithTypeAndName & arguments, UnstableFunctions & res)
{
    /// For a lambda, name the functions of its body instead of the lambda.
    if (const auto * capture = typeid_cast<const FunctionCapture *>(&function))
    {
        collectFromDAG(capture->getActionsDAGForSemanticAnalysis(), res);
        return;
    }

    if (const auto * expression = typeid_cast<const FunctionExpression *>(&function))
    {
        collectFromDAG(expression->getActionsDAGForSemanticAnalysis(), res);
        return;
    }

    const auto stability = function.getStability(arguments);
    if (stability == FunctionStability::Stable)
        return;

    UnstableFunction unstable_function{function.getName(), stability};
    if (!std::ranges::contains(res, unstable_function))
        res.push_back(std::move(unstable_function));
}

/// Constant folding turns a lambda without non-constant captured columns into a constant `ColumnFunction`,
/// and a lambda nested in it into one of its captured columns.
void collectFromColumn(const IColumn & column, UnstableFunctions & res)
{
    const IColumn * data = &column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(data))
        data = &column_const->getDataColumn();

    const auto * column_function = typeid_cast<const ColumnFunction *>(data);
    if (!column_function)
        return;

    collectFromFunction(*column_function->getFunction(), column_function->getCapturedColumns(), res);

    for (const auto & captured : column_function->getCapturedColumns())
        if (captured.column)
            collectFromColumn(*captured.column, res);
}

void collectFromDAG(const ActionsDAG & actions_dag, UnstableFunctions & res)
{
    for (const auto & node : actions_dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION)
        {
            ColumnsWithTypeAndName arguments;
            arguments.reserve(node.children.size());
            for (const auto * child : node.children)
                arguments.emplace_back(child->column, child->result_type, child->result_name);

            collectFromFunction(*node.function_base, arguments, res);
        }
        else if (node.type == ActionsDAG::ActionType::COLUMN && node.column)
        {
            collectFromColumn(*node.column, res);
        }
    }
}

}

UnstableFunctions collectUnstableFunctions(const ActionsDAG & actions_dag)
{
    UnstableFunctions res;
    collectFromDAG(actions_dag, res);
    return res;
}

FunctionStability getExpressionStability(const ActionsDAG & actions_dag)
{
    FunctionStability res = FunctionStability::Stable;
    for (const auto & unstable_function : collectUnstableFunctions(actions_dag))
        res |= unstable_function.stability;
    return res;
}

}
