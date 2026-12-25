#include <Analyzer/Passes/OptimizeComparisonsOfMonotonicFunctionsPass.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Common/FieldAccurateComparison.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/IFunction.h>
#include <Functions/indexHint.h>
#include <Interpreters/convertFieldToType.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_comparisons_of_monotonic_functions;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Is the expression the same value wherever it is written in a filter? Only then a condition on one occurrence
/// says something about another one.
bool isSameWhereverWritten(const QueryTreeNodePtr & node)
{
    std::vector<const IQueryTreeNode *> nodes_to_process{node.get()};
    while (!nodes_to_process.empty())
    {
        const auto * current = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (current->getNodeType() == QueryTreeNodeType::QUERY || current->getNodeType() == QueryTreeNodeType::UNION)
            return false;

        if (const auto * function_node = current->as<FunctionNode>();
            function_node && function_node->isOrdinaryCall() && !function_node->getFunctionOrThrow()->isDeterministicInScopeOfQuery())
            return false;

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_process.push_back(child.get());
    }
    return true;
}

/// What a function is asked about its arguments: their types, and the constants among them.
DataTypesWithConstInfo getArgumentTypes(const FunctionNode & function_node)
{
    DataTypesWithConstInfo argument_types;
    for (const auto & argument : function_node.getArguments().getNodes())
    {
        const auto * constant = argument->as<ConstantNode>();
        argument_types.push_back({argument->getResultType(), constant != nullptr, constant ? constant->getColumn().get() : nullptr});
    }
    return argument_types;
}

/// Can the calculation of the expression throw for some row? A function tells it (`IFunctionBase::canThrow`),
/// and what it does not tell is taken for a yes.
bool canThrow(const QueryTreeNodePtr & node)
{
    std::vector<const IQueryTreeNode *> nodes_to_process{node.get()};
    while (!nodes_to_process.empty())
    {
        const auto * current = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (current->getNodeType() == QueryTreeNodeType::QUERY || current->getNodeType() == QueryTreeNodeType::UNION)
            return true;

        if (const auto * function_node = current->as<FunctionNode>())
        {
            if (!function_node->isOrdinaryCall())
                return true;

            /// The right side of IN can be a table expression without a scalar result type.
            for (const auto & argument : function_node->getArguments().getNodes())
                if (isTableExpressionNodeType(argument->getNodeType()))
                    return true;

            if (function_node->getFunctionOrThrow()->canThrow(getArgumentTypes(*function_node)))
                return true;
        }

        for (const auto & child : current->getChildren())
            if (child)
                nodes_to_process.push_back(child.get());
    }
    return false;
}

/// A native number, also inside `Nullable`: the comparison functions compare such values as the numbers they are,
/// whatever their types. A type with a name of its own, like `Bool`, can hold what its name does not tell.
bool isPlainNumber(const DataTypePtr & type)
{
    const auto nested_type = removeNullable(type);
    return isNativeNumber(nested_type) && !nested_type->hasCustomName();
}

/// A set of numbers: an interval, whose ends may be absent and may be excluded. A NaN is not a value of it.
struct Interval
{
    std::optional<Field> lower;
    std::optional<Field> upper;
    bool is_lower_included = true;
    bool is_upper_included = true;

    [[nodiscard]] bool isEmpty() const
    {
        return lower && upper && (accurateLess(*upper, *lower) || (accurateEquals(*lower, *upper) && !(is_lower_included && is_upper_included)));
    }

    [[nodiscard]] bool isOneValue() const
    {
        return lower && upper && is_lower_included && is_upper_included && accurateEquals(*lower, *upper);
    }

    /// Is every value of `other`, which is not empty, a value of this interval?
    [[nodiscard]] bool hasAll(const Interval & other) const
    {
        const bool is_lower_enough = !lower
            || (other.lower
                && (accurateLess(*lower, *other.lower)
                    || (accurateEquals(*lower, *other.lower) && (is_lower_included || !other.is_lower_included))));
        const bool is_upper_enough = !upper
            || (other.upper
                && (accurateLess(*other.upper, *upper)
                    || (accurateEquals(*upper, *other.upper) && (is_upper_included || !other.is_upper_included))));
        return is_lower_enough && is_upper_enough;
    }

    void intersectWith(const Interval & other)
    {
        if (other.lower && (!lower || accurateLess(*lower, *other.lower) || (accurateEquals(*lower, *other.lower) && !other.is_lower_included)))
        {
            lower = other.lower;
            is_lower_included = other.is_lower_included;
        }
        if (other.upper && (!upper || accurateLess(*other.upper, *upper) || (accurateEquals(*upper, *other.upper) && !other.is_upper_included)))
        {
            upper = other.upper;
            is_upper_included = other.is_upper_included;
        }
    }
};

/// The values `x` with `x <comparator> constant`, for every comparison but `!=`: it is true for a NaN.
Interval getIntervalOfComparison(const String & comparator, const Field & constant)
{
    Interval interval;
    if (comparator == "equals")
    {
        interval.lower = constant;
        interval.upper = constant;
    }
    else if (comparator == "less" || comparator == "lessOrEquals")
    {
        interval.upper = constant;
        interval.is_upper_included = comparator == "lessOrEquals";
    }
    else if (comparator == "greater" || comparator == "greaterOrEquals")
    {
        interval.lower = constant;
        interval.is_lower_included = comparator == "greaterOrEquals";
    }
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Comparison {} has no interval of values", comparator);
    return interval;
}

/** A call of a function of one value: of its first argument, with constants after it, like `floor(x)`,
  * `round(x, 2)`, `intDiv(x, 10)`, `x + 1`. Returns nullptr for everything else.
  *
  * The function tells two things about itself. Where it is monotonic, as the index analysis asks it. And that
  * it cannot throw: it is calculated here for the ends of an interval, which are constants of the filter and
  * not values of any row, so `factorial(x) > 5 AND x <= 100` must not fail on `factorial(100)` if no row has
  * such `x`. It works on numbers and returns a number, a NULL only for a NULL.
  */
const FunctionNode * tryGetFunctionOfOneValue(const QueryTreeNodePtr & node)
{
    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || !function_node->isOrdinaryCall())
        return nullptr;

    const auto & arguments = function_node->getArguments().getNodes();
    if (arguments.empty() || arguments.front()->as<ConstantNode>())
        return nullptr;

    for (size_t i = 1; i < arguments.size(); ++i)
        if (!arguments[i]->as<ConstantNode>())
            return nullptr;

    const auto & argument_type = arguments.front()->getResultType();
    const auto & result_type = function_node->getResultType();
    if (!isPlainNumber(argument_type) || !isPlainNumber(result_type) || argument_type->isNullable() != result_type->isNullable())
        return nullptr;

    const auto function = function_node->getFunction();
    if (!function || !function->isDeterministicInScopeOfQuery() || !function->hasInformationAboutMonotonicity()
        || function->canThrow(getArgumentTypes(*function_node)))
        return nullptr;

    return function_node;
}

/// The number as a value of the type of the first argument of the function, if it is such a value: a constant of
/// a comparison can be of another type, `x > 3` for a `Float64`, or not a value of the type at all, `n > 2.5`.
std::optional<Field> tryGetValueOfArgument(const FunctionNode & function_node, const Field & number)
{
    const auto argument_type = removeNullable(function_node.getArguments().getNodes().front()->getResultType());
    auto value = convertFieldToType(number, *argument_type);
    if (value.isNull() || !accurateEquals(value, number))
        return {};
    return value;
}

/// The value of the function for a value of its first argument, if it is a number.
std::optional<Field> calculate(const FunctionNode & function_node, const Field & value)
{
    const auto & arguments = function_node.getArguments().getNodes();

    ColumnsWithTypeAndName columns;
    columns.reserve(arguments.size());
    const auto & argument_type = arguments.front()->getResultType();
    columns.emplace_back(argument_type->createColumnConst(1, value), argument_type, String{});
    for (size_t i = 1; i < arguments.size(); ++i)
    {
        const auto & constant = arguments[i]->as<ConstantNode &>();
        columns.emplace_back(constant.getResultType()->createColumnConst(1, constant.getValue()), constant.getResultType(), String{});
    }

    const auto function = function_node.getFunction();
    const auto column = function->execute(columns, function->getResultType(), 1, /* dry_run = */ false);

    Field result;
    column->get(0, result);
    if (result.isNull() || result.isNaN())
        return {};
    return result;
}

/** The values of the function while its first argument is in the interval, which is not empty: an interval
  * between the values of the function at the ends, if the function is monotonic there. Nothing if it is not
  * known to be monotonic, or cannot be calculated for an end.
  *
  * Both ends of the result are included, whatever the ends of the argument are: a function that does not grow
  * everywhere, like `floor`, has the same value on both sides of an end.
  */
std::optional<Interval> getValuesOfFunction(const FunctionNode & function_node, const Interval & argument)
{
    std::optional<Field> lower;
    std::optional<Field> upper;
    if (argument.lower && !(lower = tryGetValueOfArgument(function_node, *argument.lower)))
        return {};
    if (argument.upper && !(upper = tryGetValueOfArgument(function_node, *argument.upper)))
        return {};
    if (!lower && !upper)
        return {};

    /// One value of the argument is one value of the function, whatever the function is.
    if (argument.isOneValue())
    {
        const auto value = calculate(function_node, *lower);
        if (!value)
            return {};
        return Interval{.lower = value, .upper = value};
    }

    /// An end that is absent is asked about as the index analysis does it, so that a function answers the same.
    const auto argument_type = removeNullable(function_node.getArguments().getNodes().front()->getResultType());
    const auto monotonicity = function_node.getFunction()->getMonotonicityForRange(
        *argument_type, lower ? *lower : Field(NEGATIVE_INFINITY), upper ? *upper : Field(POSITIVE_INFINITY));
    if (!monotonicity.is_monotonic)
        return {};

    std::optional<Field> value_at_lower;
    std::optional<Field> value_at_upper;
    if (lower && !(value_at_lower = calculate(function_node, *lower)))
        return {};
    if (upper && !(value_at_upper = calculate(function_node, *upper)))
        return {};

    if (monotonicity.is_positive)
        return Interval{.lower = value_at_lower, .upper = value_at_upper};
    return Interval{.lower = value_at_upper, .upper = value_at_lower};
}

/// The same for a chain of functions, the outermost first: `floor(x / 2)` is `floor` of `divide` of `x`.
std::optional<Interval> getValuesOfFunctions(const std::vector<const FunctionNode *> & functions, Interval values)
{
    for (auto it = functions.rbegin(); it != functions.rend(); ++it)
    {
        auto values_of_function = getValuesOfFunction(**it, values);
        if (!values_of_function)
            return {};
        values = std::move(*values_of_function);
    }
    return values;
}

/// The operands of a conjunction, with the operands of the conjunctions inside it in their place.
void collectConjuncts(const FunctionNode & and_node, QueryTreeNodes & conjuncts)
{
    for (const auto & argument : and_node.getArguments().getNodes())
    {
        const auto * nested = argument->as<FunctionNode>();
        if (nested && nested->getFunctionName() == "and")
            collectConjuncts(*nested, conjuncts);
        else
            conjuncts.push_back(argument);
    }
}

/// The comparison with the arguments swapped: `3 < x` is `x > 3`. Empty for a function that is not a comparison.
String getSwappedComparison(const String & name)
{
    if (name == "equals" || name == "notEquals")
        return name;
    if (name == "less")
        return "greater";
    if (name == "greater")
        return "less";
    if (name == "lessOrEquals")
        return "greaterOrEquals";
    if (name == "greaterOrEquals")
        return "lessOrEquals";
    return {};
}

class OptimizeComparisonsOfMonotonicFunctionsVisitor
    : public InDepthQueryTreeVisitorWithContext<OptimizeComparisonsOfMonotonicFunctionsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeComparisonsOfMonotonicFunctionsVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node) const
    {
        if (!getSettings()[Setting::optimize_comparisons_of_monotonic_functions])
            return;

        auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        if (query_node->hasWhere())
            optimizeFilter(query_node->getWhere());
        if (query_node->hasPrewhere())
            optimizeFilter(query_node->getPrewhere());
    }

private:
    /// A comparison of an expression with a constant: an operand of the filter.
    struct Comparison
    {
        size_t index;
        String comparator;
        Field constant;
    };

    /// What the comparisons of one expression say about it.
    struct ValuesOfExpression
    {
        /// The values that pass all the comparisons but `!=`.
        Interval values;
        /// The comparisons that can be the reason of a comparison of a function of the expression: an equality,
        /// the largest lower bound and the smallest upper bound. A comparison that follows from another one of
        /// the same side follows from these.
        std::vector<const Comparison *> strongest;
    };

    static ValuesOfExpression getValuesOfExpression(const std::vector<Comparison> & comparisons)
    {
        ValuesOfExpression result;
        for (const auto & comparison : comparisons)
            if (comparison.comparator != "notEquals")
                result.values.intersectWith(getIntervalOfComparison(comparison.comparator, comparison.constant));

        bool has_equality = false;
        bool has_lower = false;
        bool has_upper = false;
        for (const auto & comparison : comparisons)
        {
            if (comparison.comparator == "notEquals")
                continue;

            const auto interval = getIntervalOfComparison(comparison.comparator, comparison.constant);
            if (comparison.comparator == "equals")
            {
                if (!std::exchange(has_equality, true))
                    result.strongest.push_back(&comparison);
            }
            else if (interval.lower)
            {
                if (!has_lower && accurateEquals(*interval.lower, *result.values.lower)
                    && interval.is_lower_included == result.values.is_lower_included)
                {
                    has_lower = true;
                    result.strongest.push_back(&comparison);
                }
            }
            else if (!has_upper && accurateEquals(*interval.upper, *result.values.upper)
                && interval.is_upper_included == result.values.is_upper_included)
            {
                has_upper = true;
                result.strongest.push_back(&comparison);
            }
        }
        return result;
    }

    /** A filter is calculated one operand after another, on the rows that passed the previous operands, so a change
      * of it must not make any operand see more rows, or do more work for a row. Only two changes are like that.
      * A filter that cannot hold is `false`. And a comparison of a function is replaced by one comparison of its
      * argument that implies it, which takes its place if it was written later: it passes the same rows or fewer,
      * and it is cheaper than the function with a comparison.
      *
      * So a comparison of a function is not replaced by the comparisons of the argument that are equal to it,
      * `floor(x) = 3` by `x >= 3 AND x < 4`: the index analysis reads `floor(x) = 3` through the monotonicity of
      * the function already, and two comparisons are two steps of a filter, while `floor` is one vectorized pass.
      * And a comparison of the argument that follows from the comparison of the function stays: in
      * `x >= 2 AND floor(x) = 3` it rejects rows before the function is calculated for them.
      *
      * A comparison of a function that is removed stays as a hint for the indexes on the function.
      *
      * How a filter is split into steps depends on its operands, so without one of them another operand can be
      * calculated for rows that it did not see before. This matters only for an operand that can throw, like
      * `toInt32(x)` for an infinity, so nothing is removed from a filter that has such an operand left.
      */
    void optimizeFilter(QueryTreeNodePtr & filter) const
    {
        QueryTreeNodes conjuncts;
        const auto * and_node = filter->as<FunctionNode>();
        if (and_node && and_node->getFunctionName() == "and")
            collectConjuncts(*and_node, conjuncts);
        else
            conjuncts.push_back(filter);

        struct FunctionComparison
        {
            Comparison comparison;
            QueryTreeNodePtr expression;
        };
        std::vector<FunctionComparison> function_comparisons;
        /// The comparisons of every expression with constants.
        QueryTreeNodePtrWithLocalHashMap<std::vector<Comparison>> comparisons;

        for (size_t i = 0; i < conjuncts.size(); ++i)
        {
            const auto * comparison = conjuncts[i]->as<FunctionNode>();
            const auto swapped_comparison = comparison ? getSwappedComparison(comparison->getFunctionName()) : String{};
            if (swapped_comparison.empty() || comparison->getArguments().getNodes().size() != 2)
                continue;

            const auto & arguments = comparison->getArguments().getNodes();
            const auto * lhs_literal = arguments[0]->as<ConstantNode>();
            const auto * rhs_literal = arguments[1]->as<ConstantNode>();
            if (static_cast<bool>(lhs_literal) == static_cast<bool>(rhs_literal))
                continue;

            const auto * literal = lhs_literal ? lhs_literal : rhs_literal;
            const auto & expression = lhs_literal ? arguments[1] : arguments[0];
            if (literal->getResultType()->isNullable() || !isPlainNumber(literal->getResultType()) || !isPlainNumber(expression->getResultType()))
                continue;

            auto constant = literal->getValue();
            if (constant.isNull() || constant.isNaN() || !isSameWhereverWritten(expression))
                continue;

            const auto comparator = lhs_literal ? swapped_comparison : comparison->getFunctionName();
            comparisons[expression].push_back({i, comparator, constant});

            /// `floor(x) != 3` is true for a NaN, which is outside of every interval.
            if (comparator != "notEquals" && tryGetFunctionOfOneValue(expression))
                function_comparisons.push_back({{i, comparator, std::move(constant)}, expression});
        }

        if (function_comparisons.empty())
            return;

        QueryTreeNodePtrWithLocalHashMap<ValuesOfExpression> values_of_expressions;

        /// Whether an operand other than the given one can throw. It is asked only when there is something to remove.
        std::optional<std::vector<bool>> can_operand_throw;
        const auto can_another_operand_throw = [&](size_t index)
        {
            if (!can_operand_throw)
            {
                can_operand_throw.emplace(conjuncts.size());
                for (size_t i = 0; i < conjuncts.size(); ++i)
                    (*can_operand_throw)[i] = canThrow(conjuncts[i]);
            }
            for (size_t i = 0; i < conjuncts.size(); ++i)
                if (i != index && (*can_operand_throw)[i])
                    return true;
            return false;
        };

        /// A comparison of a function that is removed, and the position of the comparison of the argument that takes
        /// its place, if it was written later.
        std::vector<bool> is_removed(conjuncts.size());
        std::vector<std::optional<size_t>> replacement(conjuncts.size());
        /// Where a comparison is now, if it has taken the place of a comparison of a function.
        std::vector<std::optional<size_t>> new_position(conjuncts.size());
        /// A comparison that another one was removed for has to stay.
        std::vector<bool> is_reason(conjuncts.size());
        bool is_anything_removed = false;
        bool is_always_false = false;

        /// `floor(toInt32(x / 2))` is three functions deep. A longer chain is not worth the calculations.
        static constexpr size_t max_functions = 8;

        for (const auto & [function_comparison, expression] : function_comparisons)
        {
            const auto index = function_comparison.index;
            if (is_reason[index])
                continue;

            const auto passing_values = getIntervalOfComparison(function_comparison.comparator, function_comparison.constant);

            /// The functions between the expression of the comparison and the argument that is looked at, the outermost first.
            std::vector<const FunctionNode *> functions;
            auto argument = expression;
            while (!is_removed[index] && !is_always_false && functions.size() < max_functions)
            {
                const auto * function_node = tryGetFunctionOfOneValue(argument);
                if (!function_node)
                    break;
                functions.push_back(function_node);
                argument = function_node->getArguments().getNodes().front();

                const auto comparisons_it = comparisons.find(argument);
                if (comparisons_it == comparisons.end())
                    continue;

                auto [values_it, inserted] = values_of_expressions.try_emplace(argument);
                if (inserted)
                    values_it->second = getValuesOfExpression(comparisons_it->second);
                const auto & values_of_argument = values_it->second;

                /// The comparisons of the argument contradict each other: this is not about the function.
                if (values_of_argument.values.isEmpty())
                    continue;

                /// `floor(x) = 3 AND x > 10`: no value of the function passes its comparison.
                if (auto values = getValuesOfFunctions(functions, values_of_argument.values))
                {
                    values->intersectWith(passing_values);
                    if (values->isEmpty())
                    {
                        is_always_false = true;
                        break;
                    }
                }

                /// `floor(x) >= 3 AND x >= 5`: every value of the function passes its comparison, because of one
                /// comparison of the argument.
                for (const auto * reason : values_of_argument.strongest)
                {
                    if (is_removed[reason->index])
                        continue;

                    const auto values = getValuesOfFunctions(functions, getIntervalOfComparison(reason->comparator, reason->constant));
                    if (!values || !passing_values.hasAll(*values) || can_another_operand_throw(index))
                        continue;

                    is_removed[index] = true;
                    is_reason[reason->index] = true;
                    is_anything_removed = true;
                    if (new_position[reason->index].value_or(reason->index) > index)
                    {
                        replacement[index] = reason->index;
                        new_position[reason->index] = index;
                    }
                    break;
                }
            }

            if (is_always_false)
                break;
        }

        const auto type = filter->getResultType();
        if (is_always_false)
        {
            if (isUInt8(removeNullable(type)))
                filter = std::make_shared<ConstantNode>(0u, type);
            return;
        }

        if (!is_anything_removed)
            return;

        QueryTreeNodes new_conjuncts;
        QueryTreeNodes index_hints;
        for (size_t i = 0; i < conjuncts.size(); ++i)
        {
            if (is_removed[i])
            {
                if (replacement[i])
                    new_conjuncts.push_back(conjuncts[*replacement[i]]);

                /// An index on the function itself is still asked through the comparison that is removed.
                auto index_hint = std::make_shared<FunctionNode>("indexHint");
                index_hint->getArguments().getNodes().push_back(conjuncts[i]);
                index_hint->resolveAsFunction(FunctionIndexHint::createImplied());
                index_hints.push_back(std::move(index_hint));
            }
            else if (!new_position[i])
            {
                new_conjuncts.push_back(conjuncts[i]);
            }
        }
        new_conjuncts.append_range(index_hints);

        auto new_filter = std::make_shared<FunctionNode>("and");
        new_filter->markAsOperator();
        new_filter->getArguments().getNodes() = std::move(new_conjuncts);
        resolveOrdinaryFunctionNodeByName(*new_filter, "and", getContext());

        if (new_filter->getResultType()->equals(*type) && new_filter->getResultType()->getName() == type->getName())
            filter = std::move(new_filter);
    }
};

}

void OptimizeComparisonsOfMonotonicFunctionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OptimizeComparisonsOfMonotonicFunctionsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
