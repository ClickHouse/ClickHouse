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

/// `arguments_are_known` tells that `arguments` are the actual arguments of the call. Otherwise (the captured columns
/// of a `ColumnFunction`) the call has more arguments, which are not known here.
void collectFromFunction(
    const IFunctionBase & function, const ColumnsWithTypeAndName & arguments, bool arguments_are_known, UnstableFunctions & res)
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

    auto stability = function.getStability(arguments);

    /// `getStability` with empty `arguments` answers for the least stable case of unknown arguments, e.g. a time zone
    /// dependency for the text of an argument of `concat`. A call that actually has no arguments has no argument that
    /// could carry a time zone, e.g. `concat()` is always an empty string.
    if (arguments_are_known && arguments.empty())
        stability = withoutTimeZoneDependencies(stability);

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

    collectFromFunction(*column_function->getFunction(), column_function->getCapturedColumns(), /*arguments_are_known=*/ false, res);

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

            collectFromFunction(*node.function_base, arguments, /*arguments_are_known=*/ true, res);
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
