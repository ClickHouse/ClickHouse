#include <Analyzer/Passes/AggregateFunctionsArithmeticOperationsPass.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionSkipNaN.h>

#include <Core/Field.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Utils.h>

#include <Common/NaNUtils.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>

#include <Interpreters/FillingRow.h>
#include <Interpreters/convertFieldToType.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool aggregate_functions_skip_nan;
    extern const SettingsBool optimize_arithmetic_operations_in_aggregate_functions;
}


namespace ErrorCodes
{
    extern const int BAD_TYPE_OF_FIELD;
}

namespace
{

Field zeroField(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::UInt64: return static_cast<UInt64>(0);
        case Field::Types::Int64: return static_cast<Int64>(0);
        case Field::Types::Float64: return static_cast<Float64>(0);
        case Field::Types::UInt128: return static_cast<UInt128>(0);
        case Field::Types::Int128: return static_cast<Int128>(0);
        case Field::Types::UInt256: return static_cast<UInt256>(0);
        case Field::Types::Int256: return static_cast<Int256>(0);
        case Field::Types::UInt512: return static_cast<UInt512>(0);
        case Field::Types::Int512: return static_cast<Int512>(0);
        case Field::Types::Decimal32: return static_cast<Decimal32>(0);
        case Field::Types::Decimal64: return static_cast<Decimal64>(0);
        case Field::Types::Decimal128: return static_cast<Decimal128>(0);
        case Field::Types::Decimal256: return static_cast<Decimal256>(0);
        case Field::Types::Decimal512: return static_cast<Decimal512>(0);
        default:
            break;
    }

    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Unexpected literal type in function");
}

/// `x * value` and `x / value` keep the order of `x` and distribute over `sum` only for a finite non-zero `value`.
bool isFiniteNonZero(const Field & value)
{
    if (value.isNull())
        return false;
    if (value.getType() == Field::Types::Float64)
        return isFinite(value.safeGet<Float64>()) && value.safeGet<Float64>() != 0;
    return value != zeroField(value);
}

/// Whether `constant` fits the result type of `function_node`: otherwise `x + c` and `x * c` wrap around for every `x`, also where
/// they are monotonic.
bool fitsResultType(const FunctionNode & function_node, const Field & constant)
{
    return !constant.isNull()
        && !convertFieldToType(constant, *removeNullable(removeLowCardinality(function_node.getResultType()))).isNull();
}

/// Whether `function_node` with `constant` overflows for no value of `argument_type`.
bool cannotOverflow(const FunctionNode & function_node, const Field & constant, const DataTypePtr & argument_type)
{
    const auto function = function_node.getFunction();
    if (!function || !function->hasInformationAboutMonotonicity() || !fitsResultType(function_node, constant))
        return false;

    const auto type = removeNullable(removeLowCardinality(argument_type));
    const auto [min, max] = fillRepresentableRangeOfColumnType(*type);
    return !min.isNull() && function->getMonotonicityForRange(*type, min, max).is_monotonic;
}

bool isWideInteger(const DataTypePtr & type)
{
    const auto stripped_type = removeNullable(removeLowCardinality(type));
    return isInteger(stripped_type) && !isNativeInteger(stripped_type);
}

/// Whether the pass moves `arithmetic_function_node` out of the aggregate function `lower_aggregate_function_name` applied to it,
/// before the checks of `enterImpl` for the integer accumulators of `sum` and `avg`.
bool canMoveOutOfAggregateFunction(std::string_view lower_aggregate_function_name, const FunctionNode & arithmetic_function_node)
{
    static const std::unordered_map<std::string_view, std::unordered_set<std::string_view>> supported_aggregate_functions
        = {{"sum", {"multiply", "divide", "divideExact"}},
           {"min", {"multiply", "divide", "divideExact", "plus", "minus"}},
           {"max", {"multiply", "divide", "divideExact", "plus", "minus"}},
           {"avg", {"multiply", "divide", "divideExact", "plus", "minus"}}};

    const auto & arithmetic_function_arguments_nodes = arithmetic_function_node.getArguments().getNodes();
    if (arithmetic_function_arguments_nodes.size() != 2)
        return false;

    auto supported_aggregate_function_it = supported_aggregate_functions.find(lower_aggregate_function_name);
    if (supported_aggregate_function_it == supported_aggregate_functions.end())
        return false;

    const auto & arithmetic_function_name = arithmetic_function_node.getFunctionName();
    if (!supported_aggregate_function_it->second.contains(arithmetic_function_name))
        return false;

    /// Exact integer division must retain per-row truncation and overflow checks.
    if (arithmetic_function_name == "divideExact"
        && isInteger(removeNullable(removeLowCardinality(arithmetic_function_node.getResultType()))))
        return false;

    const auto * left_argument_constant_node = arithmetic_function_arguments_nodes[0]->as<ConstantNode>();
    const auto * right_argument_constant_node = arithmetic_function_arguments_nodes[1]->as<ConstantNode>();

    if (!left_argument_constant_node && !right_argument_constant_node)
        return false;

    /// Do not rewrite `sum(1/n)` with `sum(1) * div(1/n)` because of lose accuracy
    if (!right_argument_constant_node && (arithmetic_function_name == "divide" || arithmetic_function_name == "divideExact"))
        return false;

    /** Arithmetic with a `Decimal` operand does not distribute over these aggregate functions. It computes
      * in the native width of the decimal, into which the other operand is truncated, with an overflow
      * check on every row, and `divide` drops the fractional digits beyond the scale of the decimal on
      * every row. The hoisted operation runs once, on the aggregate, often in a wider type: for
      * `a Decimal32(0)`, `sum(a / 2)` over `{1, 1}` is `0`, but `sum(a) / 2` is `1`, and `sum(a * 3)`
      * throws `DECIMAL_OVERFLOW` for a row `999999999`, but `sum(a) * 3` does not.
      */
    /// Nor with an operand that is not an integer or a float: `min` and `max` order an `Array` or a `Tuple`
    /// lexicographically, which an element-wise operation does not preserve, `sum` and `avg` reject an IP address,
    /// and the arithmetic of a date, a time or an interval wraps around or throws at the bounds of its type.
    for (const auto & argument : arithmetic_function_arguments_nodes)
    {
        const WhichDataType which(removeNullable(removeLowCardinality(argument->getResultType())));
        if (!which.isInteger() && !which.isFloat())
            return false;
    }

    const auto * constant_node = right_argument_constant_node ? right_argument_constant_node : left_argument_constant_node;
    if ((arithmetic_function_name == "multiply" || arithmetic_function_name == "divide" || arithmetic_function_name == "divideExact")
        && !isFiniteNonZero(constant_node->getValue()))
        return false;

    /// Nor a non-finite constant: `x + inf` is `nan` for `x = -inf`, so it does not keep the order of `x`.
    if (constant_node->getValue().getType() == Field::Types::Float64 && !isFinite(constant_node->getValue().safeGet<Float64>()))
        return false;

    /// Integer arithmetic wraps around on overflow, so moved out of `min` or `max` it must overflow for no value of its argument.
    /// `sum` and `avg` add up an integer of at most 64 bits in a 64-bit integer, and a wider one in its own type: `sum(x) * c`
    /// wraps around like `sum(x * c)` only in the same width. `avg(x) * c` is the mean of `x * c` unless the sum of `x` overflows,
    /// which, in the same width, needs the sum of `x * c` to overflow too, except for `c = -1` (2^63 against -2^63), but not the
    /// sum of `x + c`.
    const auto result_type = removeNullable(removeLowCardinality(arithmetic_function_node.getResultType()));
    const auto argument_type = removeNullable(removeLowCardinality(
        arithmetic_function_arguments_nodes[right_argument_constant_node ? 0 : 1]->getResultType()));
    if (isInteger(result_type))
    {
        if (lower_aggregate_function_name == "sum")
        {
            if (!(isNativeInteger(argument_type) && isNativeInteger(result_type)) && !argument_type->equals(*result_type))
                return false;
        }
        else if (lower_aggregate_function_name == "avg")
        {
            if (arithmetic_function_name != "multiply"
                || !((isNativeInteger(argument_type) && isNativeInteger(result_type)) || argument_type->equals(*result_type))
                || constant_node->getValue() == Field(Int64(-1))
                || !fitsResultType(arithmetic_function_node, constant_node->getValue()))
                return false;
        }
        else if (!cannotOverflow(arithmetic_function_node, constant_node->getValue(), argument_type))
            return false;
    }

    return true;
}

/// Whether `sum` or `avg` must keep `node` inside because of `node` itself or of an operation below it that
/// `canMoveOutOfAggregateFunction` moves out after `node`.
bool mustStayInsideSumOrAvg(std::string_view lower_aggregate_function_name, const FunctionNode & node)
{
    const auto & function_name = node.getFunctionName();
    const auto & arguments = node.getArguments().getNodes();
    const auto * right_constant_node = arguments[1]->as<ConstantNode>();
    const auto * constant_node = right_constant_node ? right_constant_node : arguments[0]->as<ConstantNode>();
    const auto & moved_argument = arguments[right_constant_node ? 0 : 1];

    /// `sum` and `avg` of a float add up floats, but `sum(x)` and `avg(x)` add up an integer `x` in an integer type,
    /// which can overflow: `sum(x / 1e10)` or `sum(x * 0.5)` for large `UInt64` values.
    if (isFloat(removeNullable(removeLowCardinality(node.getResultType())))
        && isInteger(removeNullable(removeLowCardinality(moved_argument->getResultType()))))
        return true;

    /// `avg` returns `Float64`, and only a division has a result for a `Float64` and an integer wider than 64 bits.
    if (lower_aggregate_function_name == "avg" && function_name != "divide" && function_name != "divideExact"
        && isWideInteger(constant_node->getResultType()))
        return true;

    const auto * moved_function_node = moved_argument->as<FunctionNode>();
    return moved_function_node && canMoveOutOfAggregateFunction(lower_aggregate_function_name, *moved_function_node)
        && mustStayInsideSumOrAvg(lower_aggregate_function_name, *moved_function_node);
}

/** Rewrites:   sum([multiply|divide]) -> [multiply|divide](sum)
  *             [min|max|avg]([multiply|divide|plus|minus]) -> [multiply|divide|plus|minus]([min|max|avg])
  *
  * TODO: Support `groupBitAnd`, `groupBitOr`, `groupBitXor` functions.
  * TODO: Support rewrite `f((2 * n) * n)` into '2 * f(n * n)'.
  */
class AggregateFunctionsArithmeticOperationsVisitor : public InDepthQueryTreeVisitorWithContext<AggregateFunctionsArithmeticOperationsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<AggregateFunctionsArithmeticOperationsVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_arithmetic_operations_in_aggregate_functions])
            return;

        auto * aggregate_function_node = node->as<FunctionNode>();
        if (!aggregate_function_node || !aggregate_function_node->isAggregationCall())
            return;

        auto & aggregate_function_arguments_nodes = aggregate_function_node->getArguments().getNodes();
        if (aggregate_function_arguments_nodes.size() != 1)
            return;

        const auto & arithmetic_function_node = aggregate_function_arguments_nodes[0];
        auto * arithmetic_function_node_typed = arithmetic_function_node->as<FunctionNode>();
        if (!arithmetic_function_node_typed)
            return;

        /// Aggregate functions[sum|min|max|avg] is case-insensitive, so we use lower cases name
        auto lower_aggregate_function_name = Poco::toLower(aggregate_function_node->getFunctionName());
        if (!canMoveOutOfAggregateFunction(lower_aggregate_function_name, *arithmetic_function_node_typed))
            return;

        const auto & arithmetic_function_name = arithmetic_function_node_typed->getFunctionName();
        const auto & arithmetic_function_arguments_nodes = arithmetic_function_node_typed->getArguments().getNodes();
        const auto * left_argument_constant_node = arithmetic_function_arguments_nodes[0]->as<ConstantNode>();
        const auto * right_argument_constant_node = arithmetic_function_arguments_nodes[1]->as<ConstantNode>();

        /// The operations that would be moved out before one that must stay inside stay inside too,
        /// so the aggregate function keeps the whole expression.
        if ((lower_aggregate_function_name == "sum" || lower_aggregate_function_name == "avg")
            && mustStayInsideSumOrAvg(lower_aggregate_function_name, *arithmetic_function_node_typed))
            return;

        /// With `aggregate_functions_skip_nan`, the function skips the rows in which the operation gives NaN, and
        /// the operation on the result of the function is not the same. If every row of a group is skipped,
        /// `min(x + 1)` is the default value, 0, while `min(x) + 1` is 1, and `sum(x * -2)` is 0, while `sum(x) * -2` is -0.
        /// For a constant that is NaN or infinity, the skipped rows are not the rows in which the argument is NaN:
        /// `inf - inf` is NaN.
        if (getSettings()[Setting::aggregate_functions_skip_nan]
            && canAggregateFunctionSkipNaN(*aggregate_function_node->getAggregateFunction()))
            return;

        /** Need reverse max <-> min for:
          *
          * max(-1*value) -> -1*min(value)
          * max(value/-2) -> min(value)/-2
          * max(1-value) -> 1-min(value)
          */
        auto get_reverse_aggregate_function_name = [](const std::string & aggregate_function_name) -> std::string
        {
            if (aggregate_function_name == "min")
                return "max";
            if (aggregate_function_name == "max")
                return "min";
            return aggregate_function_name;
        };

        size_t arithmetic_function_argument_index = 0;

        if (left_argument_constant_node && !right_argument_constant_node)
        {
            /// Rewrite `aggregate_function(inner_function(constant, argument))` into `inner_function(constant, aggregate_function(argument))`
            const auto & left_argument_constant_value_literal = left_argument_constant_node->getValue();

            bool need_reverse = (arithmetic_function_name == "multiply" && left_argument_constant_value_literal < zeroField(left_argument_constant_value_literal))
                || (arithmetic_function_name == "minus");

            if (need_reverse)
                lower_aggregate_function_name = get_reverse_aggregate_function_name(lower_aggregate_function_name);

            arithmetic_function_argument_index = 1;
        }
        else if (right_argument_constant_node)
        {
            /// Rewrite `aggregate_function(inner_function(argument, constant))` into `inner_function(aggregate_function(argument), constant)`
            const auto & right_argument_constant_value_literal = right_argument_constant_node->getValue();

            bool need_reverse = (arithmetic_function_name == "multiply" || arithmetic_function_name == "divide" || arithmetic_function_name == "divideExact")
                && right_argument_constant_value_literal < zeroField(right_argument_constant_value_literal);

            if (need_reverse)
                lower_aggregate_function_name = get_reverse_aggregate_function_name(lower_aggregate_function_name);

            arithmetic_function_argument_index = 0;
        }

        auto optimized_function_node = cloneArithmeticFunctionAndWrapArgumentIntoAggregateFunction(arithmetic_function_node,
            arithmetic_function_argument_index,
            node,
            lower_aggregate_function_name);
        if (optimized_function_node->getResultType()->equals(*node->getResultType()))
            node = std::move(optimized_function_node);
    }

private:
    QueryTreeNodePtr cloneArithmeticFunctionAndWrapArgumentIntoAggregateFunction(
        const QueryTreeNodePtr & arithmetic_function,
        size_t arithmetic_function_argument_index,
        const QueryTreeNodePtr & aggregate_function,
        const std::string & result_aggregate_function_name)
    {
        auto arithmetic_function_clone = arithmetic_function->clone();
        auto & arithmetic_function_clone_typed = arithmetic_function_clone->as<FunctionNode &>();
        auto & arithmetic_function_clone_arguments_nodes = arithmetic_function_clone_typed.getArguments().getNodes();
        auto & arithmetic_function_clone_argument = arithmetic_function_clone_arguments_nodes[arithmetic_function_argument_index];

        auto aggregate_function_clone = aggregate_function->clone();
        auto & aggregate_function_clone_typed = aggregate_function_clone->as<FunctionNode &>();

        aggregate_function_clone_typed.getArguments().getNodes() = { arithmetic_function_clone_argument };
        resolveAggregateFunctionNodeByName(aggregate_function_clone_typed, result_aggregate_function_name);

        arithmetic_function_clone_arguments_nodes[arithmetic_function_argument_index] = std::move(aggregate_function_clone);
        resolveOrdinaryFunctionNodeByName(arithmetic_function_clone_typed, arithmetic_function_clone_typed.getFunctionName(), getContext());

        return arithmetic_function_clone;
    }
};

}

void AggregateFunctionsArithmeticOperationsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    AggregateFunctionsArithmeticOperationsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
