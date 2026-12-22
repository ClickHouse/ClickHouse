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

/// The argument of a function takes the place of the function, and it does so twice in `x >= 3 AND x < 4`:
/// it must be an expression that is the same wherever it is written.
bool canBeWrittenTwice(const QueryTreeNodePtr & node)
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
    /** In the conjunction of a filter, replaces a comparison of a function of a float with a constant by comparisons
      * of the argument of the function, for a function that knows its preimage:
      *     floor(x) = 3 AND x > 10  ->  x >= 3 AND x < 4 AND x > 10,  which is `false` for the optimizations of comparisons.
      *
      * It is done only if the conjunction has another comparison of the argument with a constant: then the conditions
      * on the argument are intersected. Alone, `floor(x) = 3` is kept. The index analysis reads it through the
      * monotonicity of the function already, two comparisons are slower to calculate than the function with one
      * comparison, and an index or a projection on `floor(x)` could not be used for the range of `x`.
      * For the last reason the comparison that is replaced stays in the conjunction as a hint for the indexes.
      */
    void optimizeNumericFilter(QueryTreeNodePtr & filter) const
    {
        const auto * and_node = filter->as<FunctionNode>();
        if (!and_node || and_node->getFunctionName() != "and")
            return;

        QueryTreeNodes conjuncts;
        collectConjuncts(*and_node, conjuncts);

        struct FunctionComparison
        {
            size_t index;
            String comparator;
            FunctionBasePtr function;
            QueryTreeNodePtr argument;
            const ConstantNode * literal;
        };
        std::vector<FunctionComparison> function_comparisons;
        /// The expressions that are compared with a constant themselves.
        QueryTreeNodePtrWithLocalHashSet compared_expressions;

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
            const auto * function_node = expression->as<FunctionNode>();
            const auto function = function_node && function_node->isOrdinaryCall() ? function_node->getFunction() : nullptr;

            /// The preimage interface does not receive the constant arguments of a function, such as the scale of `floor`.
            if (function && function->hasInformationAboutPreimage() && function_node->getArguments().getNodes().size() == 1
                && isFloat(removeNullable(function_node->getArguments().getNodes().front()->getResultType())))
            {
                function_comparisons.push_back(
                    {i,
                     lhs_literal ? swapped_comparison : comparison->getFunctionName(),
                     function,
                     function_node->getArguments().getNodes().front(),
                     literal});
            }
            else
                compared_expressions.insert(expression);
        }

        if (function_comparisons.empty() || compared_expressions.empty())
            return;

        std::vector<QueryTreeNodes> replacements(conjuncts.size());
        bool is_anything_replaced = false;
        for (const auto & [index, comparator, function, argument, literal] : function_comparisons)
        {
            /// `floor(x) != 3` is true for a NaN, which is outside of every interval.
            if (comparator == "notEquals" || !isNativeNumber(literal->getResultType()))
                continue;

            if (!compared_expressions.contains(argument) || !canBeWrittenTwice(argument))
                continue;

            const auto preimage = function->getPreimage(*removeNullable(argument->getResultType()), literal->getValue());
            if (!preimage)
                continue;

            const auto first = std::make_shared<ConstantNode>(preimage->first);
            const auto second = std::make_shared<ConstantNode>(preimage->second);
            auto & replacement = replacements[index];
            if (comparator == "equals")
            {
                replacement.push_back(createFunctionNode("greaterOrEquals", argument, first));
                replacement.push_back(createFunctionNode("less", argument, second));
            }
            else if (comparator == "greater")
                replacement.push_back(createFunctionNode("greaterOrEquals", argument, second));
            else if (comparator == "lessOrEquals")
                replacement.push_back(createFunctionNode("less", argument, second));
            else
                replacement.push_back(createFunctionNode(comparator, argument, first));

            /// An index on the function itself is still asked through the comparison that is replaced.
            auto index_hint = std::make_shared<FunctionNode>("indexHint");
            index_hint->getArguments().getNodes().push_back(conjuncts[index]);
            index_hint->resolveAsFunction(FunctionIndexHint::createImplied());
            replacement.push_back(std::move(index_hint));
            is_anything_replaced = true;
        }

        if (!is_anything_replaced)
            return;

        auto new_filter = std::make_shared<FunctionNode>("and");
        new_filter->markAsOperator();
        auto & new_conjuncts = new_filter->getArguments().getNodes();
        for (size_t i = 0; i < conjuncts.size(); ++i)
        {
            if (replacements[i].empty())
                new_conjuncts.push_back(std::move(conjuncts[i]));
            else
                new_conjuncts.append_range(replacements[i]);
        }
        resolveOrdinaryFunctionNodeByName(*new_filter, "and", getContext());

        const auto & type = filter->getResultType();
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
