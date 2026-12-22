#include <Analyzer/Passes/OptimizeDateOrDateTimeConverterWithPreimagePass.h>

#include <Functions/FieldInterval.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Core/Settings.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_numeric_filter_with_preimage;
    extern const SettingsBool optimize_time_filter_with_preimage;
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

/// A set of floating-point values without NaN: an interval, whose ends may be infinite.
struct FloatInterval
{
    Float64 lower = -std::numeric_limits<Float64>::infinity();
    Float64 upper = std::numeric_limits<Float64>::infinity();
    bool is_lower_included = true;
    bool is_upper_included = true;

    [[nodiscard]] bool isEmpty() const { return lower > upper || (lower == upper && !(is_lower_included && is_upper_included)); }

    /// Is every value of `other`, which is not empty, a value of this interval?
    [[nodiscard]] bool hasAll(const FloatInterval & other) const
    {
        return (lower < other.lower || (lower == other.lower && (is_lower_included || !other.is_lower_included)))
            && (upper > other.upper || (upper == other.upper && (is_upper_included || !other.is_upper_included)));
    }

    void intersectWith(const FloatInterval & other)
    {
        if (other.lower > lower || (other.lower == lower && !other.is_lower_included))
        {
            lower = other.lower;
            is_lower_included = other.is_lower_included;
        }
        if (other.upper < upper || (other.upper == upper && !other.is_upper_included))
        {
            upper = other.upper;
            is_upper_included = other.is_upper_included;
        }
    }
};

/// The values `x` with `x <comparator> constant`, for every comparison but `!=`: it is true for a NaN.
FloatInterval getIntervalOfComparison(const String & comparator, Float64 constant)
{
    FloatInterval interval;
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

/// The number as a `Float64`, if it is the same number: a comparison of a float with it is then a comparison of two
/// `Float64`. Every integer up to 2^53 is a `Float64`.
std::optional<Float64> tryGetExactFloat(const Field & field)
{
    static constexpr UInt64 max_exact_integer = 1ULL << 53;
    switch (field.getType())
    {
        case Field::Types::UInt64:
        {
            const auto value = field.safeGet<UInt64>();
            if (value > max_exact_integer)
                return {};
            return static_cast<Float64>(value);
        }
        case Field::Types::Int64:
        {
            const auto value = field.safeGet<Int64>();
            if (value > static_cast<Int64>(max_exact_integer) || value < -static_cast<Int64>(max_exact_integer))
                return {};
            return static_cast<Float64>(value);
        }
        case Field::Types::Float64:
        {
            const auto value = field.safeGet<Float64>();
            if (std::isnan(value))
                return {};
            return value;
        }
        default:
            return {};
    }
}

/// The values `x` with `f(x) <comparator> constant`, where `preimage` is the left-closed and right-open interval
/// of `f(x) = constant`: the function does not decrease, so `floor(x) <= 3` is `x < 4`. Not for `!=`.
std::optional<FloatInterval> getIntervalOfFunctionComparison(const String & comparator, const FieldInterval & preimage)
{
    const auto first = tryGetExactFloat(preimage.first);
    const auto second = tryGetExactFloat(preimage.second);
    if (!first || !second)
        return {};

    if (comparator == "equals")
        return FloatInterval{.lower = *first, .upper = *second, .is_lower_included = true, .is_upper_included = false};
    if (comparator == "less")
        return getIntervalOfComparison("less", *first);
    if (comparator == "lessOrEquals")
        return getIntervalOfComparison("less", *second);
    if (comparator == "greater")
        return getIntervalOfComparison("greaterOrEquals", *second);
    if (comparator == "greaterOrEquals")
        return getIntervalOfComparison("greaterOrEquals", *first);
    return {};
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

class OptimizeDateOrDateTimeConverterWithPreimageVisitor
    : public InDepthQueryTreeVisitorWithContext<OptimizeDateOrDateTimeConverterWithPreimageVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeDateOrDateTimeConverterWithPreimageVisitor>;
    static constexpr bool collects_group_by_key_readers = true;

    explicit OptimizeDateOrDateTimeConverterWithPreimageVisitor(ContextPtr context) : Base(std::move(context)) { }

    static bool needChildVisit(QueryTreeNodePtr & node, QueryTreeNodePtr & /*child*/)
    {
        const static std::unordered_set<String> relations = {
            "equals",
            "notEquals",
            "less",
            "greater",
            "lessOrEquals",
            "greaterOrEquals",
        };

        if (const auto * function = node->as<FunctionNode>())
            return !relations.contains(function->getFunctionName());

        return true;
    }

    void enterImpl(QueryTreeNodePtr & node) const
    {
        const static std::unordered_map<String, String> swap_relations = {
            {"equals", "equals"},
            {"notEquals", "notEquals"},
            {"less", "greater"},
            {"greater", "less"},
            {"lessOrEquals", "greaterOrEquals"},
            {"greaterOrEquals", "lessOrEquals"},
        };

        if (auto * query_node = node->as<QueryNode>())
        {
            if (getSettings()[Setting::optimize_numeric_filter_with_preimage])
            {
                if (query_node->hasWhere())
                    optimizeNumericFilter(query_node->getWhere());
                if (query_node->hasPrewhere())
                    optimizeNumericFilter(query_node->getPrewhere());
            }
            return;
        }

        if (!getSettings()[Setting::optimize_time_filter_with_preimage])
            return;

        const auto * function = node->as<FunctionNode>();

        if (!function || !swap_relations.contains(function->getFunctionName()))
            return;

        if (function->getArguments().getNodes().size() != 2)
            return;

        size_t func_id = function->getArguments().getNodes().size();

        for (size_t i = 0; i < function->getArguments().getNodes().size(); i++)
        {
            if (const auto * /*func*/ _ = function->getArguments().getNodes()[i]->as<FunctionNode>())
            {
                func_id = i;
                break;
            }
        }

        if (func_id == function->getArguments().getNodes().size())
            return;

        size_t literal_id = 1 - func_id;
        const auto * literal = function->getArguments().getNodes()[literal_id]->as<ConstantNode>();

        if (!literal || !literal->getResultType()->isValueRepresentedByUnsignedInteger())
            return;

        String comparator = literal_id > func_id ? function->getFunctionName() : swap_relations.at(function->getFunctionName());

        const auto * func_node = function->getArguments().getNodes()[func_id]->as<FunctionNode>();
        /// Explicit-time-zone overloads cannot be handled: the preimage API does not receive
        /// constant function arguments.
        if (!func_node || func_node->getArguments().getNodes().size() != 1)
            return;

        const auto & argument_node = func_node->getArguments().getNodes()[0];
        const auto * column_id = argument_node->as<ColumnNode>();
        if (!column_id)
            return;

        if (column_id->getColumnName() == "__grouping_set")
            return;

        const auto * column_type = column_id->getColumnType().get();
        if (!isDateOrDate32(*column_type) && !isDateTime(*column_type) && !isDateTime64(*column_type))
            return;

        const auto & converter = FunctionFactory::instance().tryGet(func_node->getFunctionName(), getContext());
        if (!converter)
            return;

        ColumnsWithTypeAndName args;
        args.emplace_back(column_id->getColumnType(), "tmp");
        auto converter_base = converter->build(args);
        if (!converter_base || !converter_base->hasInformationAboutPreimage())
            return;

        if (!canCalculatePreimageForConstant(*converter_base->getResultType(), *literal->getResultType()))
            return;

        auto preimage_range = converter_base->getPreimage(*(column_id->getColumnType()), literal->getValue());
        if (!preimage_range)
            return;

        if (readsGroupByKey(node))
            return;

        const auto new_node = generateOptimizedDateFilter(comparator, argument_node, *preimage_range);

        if (!new_node)
            return;

        node = new_node;
    }

private:
    /** Uses the preimage of a function to simplify a filter that has a comparison of the function of a float with
      * a constant and comparisons of the argument of the function with constants. `floor(x) = 3` holds for `x` from 3
      * to 4, which is the preimage of 3, so:
      *     floor(x) = 3 AND x > 10    ->  false
      *     floor(x) = 3 AND x = 3.5   ->  x = 3.5
      *     floor(x) >= 3 AND x >= 5   ->  x >= 5
      *
      * A filter is calculated one operand after another, on the rows that passed the previous operands, so a change
      * of it must not make any operand see more rows, or do more work for a row. Only two changes are like that.
      * A filter that cannot hold is `false`. And a comparison of the function is replaced by one comparison of the
      * argument that implies it, which takes its place if it was written later: it passes the same rows or fewer,
      * and it is cheaper than the function with a comparison.
      *
      * So the comparison of the function is not replaced by the comparisons of the argument that are equal to it,
      * `x >= 3 AND x < 4`: the index analysis reads `floor(x) = 3` through the monotonicity of the function already,
      * and two comparisons are two steps of a filter, while `floor` is one vectorized pass. And a comparison of the
      * argument that follows from the comparison of the function stays: in `x >= 2 AND floor(x) = 3` it rejects rows
      * before the function is calculated for them.
      *
      * A comparison of the function that is removed stays as a hint for the indexes on the function.
      */
    void optimizeNumericFilter(QueryTreeNodePtr & filter) const
    {
        QueryTreeNodes conjuncts;
        const auto * and_node = filter->as<FunctionNode>();
        if (and_node && and_node->getFunctionName() == "and")
            collectConjuncts(*and_node, conjuncts);
        else
            conjuncts.push_back(filter);

        struct FunctionComparison
        {
            size_t index;
            /// The values of the argument that pass the comparison.
            FloatInterval interval;
            QueryTreeNodePtr argument;
        };
        struct ArgumentComparison
        {
            size_t index;
            String comparator;
            Float64 constant;
        };
        std::vector<FunctionComparison> function_comparisons;
        /// The comparisons of an expression with constants, for the expressions that are not such functions.
        QueryTreeNodePtrWithLocalHashMap<std::vector<ArgumentComparison>> argument_comparisons;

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
            if (!isNativeNumber(literal->getResultType()))
                continue;

            const auto & expression = lhs_literal ? arguments[1] : arguments[0];
            const auto comparator = lhs_literal ? swapped_comparison : comparison->getFunctionName();
            const auto * function_node = expression->as<FunctionNode>();
            const auto function = function_node && function_node->isOrdinaryCall() ? function_node->getFunction() : nullptr;

            if (function && function->hasInformationAboutPreimage())
            {
                /// The preimage interface does not receive the constant arguments of a function, such as the scale of `floor`.
                if (function_node->getArguments().getNodes().size() != 1)
                    continue;

                /// `floor(x) != 3` is true for a NaN, which is outside of every interval.
                const auto & argument = function_node->getArguments().getNodes().front();
                const auto argument_type = removeNullable(argument->getResultType());
                if (comparator == "notEquals" || !isFloat(argument_type) || !isSameWhereverWritten(argument))
                    continue;

                const auto preimage = function->getPreimage(*argument_type, literal->getValue());
                const auto interval = preimage ? getIntervalOfFunctionComparison(comparator, *preimage) : std::nullopt;
                if (interval)
                    function_comparisons.push_back({i, *interval, argument});
            }
            else if (isFloat(removeNullable(expression->getResultType())))
            {
                if (const auto constant = tryGetExactFloat(literal->getValue()))
                    argument_comparisons[expression].push_back({i, comparator, *constant});
            }
        }

        if (function_comparisons.empty())
            return;

        /// A comparison of a function that is removed, and the position of the comparison of the argument that takes
        /// its place, if it was written later.
        std::vector<bool> is_function_removed(conjuncts.size());
        std::vector<std::optional<size_t>> replacement_of_function(conjuncts.size());
        /// Where a comparison of an argument is now, if it has taken the place of a comparison of a function.
        std::vector<std::optional<size_t>> new_position(conjuncts.size());
        bool is_anything_removed = false;
        bool is_always_false = false;

        for (const auto & [index, interval, argument] : function_comparisons)
        {
            /// `floor(x) = 3.5`
            if (interval.isEmpty())
            {
                is_always_false = true;
                break;
            }

            const auto it = argument_comparisons.find(argument);
            if (it == argument_comparisons.end())
                continue;

            /// The values of the argument that pass its own comparisons, but for `!=`.
            FloatInterval values;
            for (const auto & argument_comparison : it->second)
                if (argument_comparison.comparator != "notEquals")
                    values.intersectWith(getIntervalOfComparison(argument_comparison.comparator, argument_comparison.constant));

            auto common = interval;
            common.intersectWith(values);
            if (common.isEmpty())
                is_always_false = true;

            /// One value is left, and `!=` does not allow it.
            for (const auto & argument_comparison : it->second)
                if (argument_comparison.comparator == "notEquals" && common.lower == common.upper && argument_comparison.constant == common.lower)
                    is_always_false = true;

            if (is_always_false)
                break;

            /// The first comparison of the argument that implies the comparison of the function: `floor(x) = 3 AND x = 3.5`.
            for (const auto & argument_comparison : it->second)
            {
                if (argument_comparison.comparator == "notEquals"
                    || !interval.hasAll(getIntervalOfComparison(argument_comparison.comparator, argument_comparison.constant)))
                    continue;

                is_function_removed[index] = true;
                is_anything_removed = true;
                if (new_position[argument_comparison.index].value_or(argument_comparison.index) > index)
                {
                    replacement_of_function[index] = argument_comparison.index;
                    new_position[argument_comparison.index] = index;
                }
                break;
            }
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
            if (is_function_removed[i])
            {
                if (replacement_of_function[i])
                    new_conjuncts.push_back(conjuncts[*replacement_of_function[i]]);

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

    [[nodiscard]] QueryTreeNodePtr generateOptimizedDateFilter(
        const String & comparator, const QueryTreeNodePtr & column_node, const FieldInterval & range) const
    {
        const DateLUTImpl & date_lut = DateLUT::instance("UTC");

        String start_date_or_date_time;
        String end_date_or_date_time;

        const auto & column_node_typed = column_node->as<ColumnNode &>();
        const auto & column_type = column_node_typed.getColumnType().get();
        if (isDateOrDate32(*column_type))
        {
            start_date_or_date_time = date_lut.dateToString(range.first.safeGet<DateLUTImpl::Time>());
            end_date_or_date_time = date_lut.dateToString(range.second.safeGet<DateLUTImpl::Time>());
        }
        else if (isDateTime(*column_type) || isDateTime64(*column_type))
        {
            start_date_or_date_time = date_lut.timeToString(range.first.safeGet<DateLUTImpl::Time>());
            end_date_or_date_time = date_lut.timeToString(range.second.safeGet<DateLUTImpl::Time>());
        }
        else [[unlikely]]
            return {};

        if (comparator == "equals")
        {
            return createFunctionNode(
                "and",
                createFunctionNode("greaterOrEquals", column_node, std::make_shared<ConstantNode>(start_date_or_date_time)),
                createFunctionNode("less", column_node, std::make_shared<ConstantNode>(end_date_or_date_time)));
        }
        if (comparator == "notEquals")
        {
            return createFunctionNode(
                "or",
                createFunctionNode("less", column_node, std::make_shared<ConstantNode>(start_date_or_date_time)),
                createFunctionNode("greaterOrEquals", column_node, std::make_shared<ConstantNode>(end_date_or_date_time)));
        }
        if (comparator == "greater")
        {
            return createFunctionNode("greaterOrEquals", column_node, std::make_shared<ConstantNode>(end_date_or_date_time));
        }
        if (comparator == "lessOrEquals")
        {
            return createFunctionNode("less", column_node, std::make_shared<ConstantNode>(end_date_or_date_time));
        }
        if (comparator == "less" || comparator == "greaterOrEquals")
        {
            return createFunctionNode(comparator, column_node, std::make_shared<ConstantNode>(start_date_or_date_time));
        }
        [[unlikely]] {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected equals, notEquals, less, lessOrEquals, greater, greaterOrEquals. Actual {}",
                comparator);
        }
    }

    template <typename... Args>
    [[nodiscard]] QueryTreeNodePtr createFunctionNode(const String & function_name, Args &&... args) const
    {
        auto function = FunctionFactory::instance().get(function_name, getContext());
        const auto function_node = std::make_shared<FunctionNode>(function_name);
        auto & new_arguments = function_node->getArguments().getNodes();
        new_arguments.reserve(sizeof...(args));
        (new_arguments.push_back(std::forward<Args>(args)), ...);
        function_node->resolveAsFunction(function->build(function_node->getArgumentColumns()));

        return function_node;
    }
};

}

void OptimizeDateOrDateTimeConverterWithPreimagePass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OptimizeDateOrDateTimeConverterWithPreimageVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
