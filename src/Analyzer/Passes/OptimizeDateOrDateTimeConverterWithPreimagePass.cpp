#include <Analyzer/Passes/OptimizeDateOrDateTimeConverterWithPreimagePass.h>

#include <Functions/FieldInterval.h>
#include <Functions/FunctionFactory.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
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

    void enterImpl(QueryTreeNodePtr & node)
    {
        const static std::unordered_map<String, String> swap_relations = {
            {"equals", "equals"},
            {"notEquals", "notEquals"},
            {"less", "greater"},
            {"greater", "less"},
            {"lessOrEquals", "greaterOrEquals"},
            {"greaterOrEquals", "lessOrEquals"},
        };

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

        if (!literal)
            return;

        String comparator = literal_id > func_id ? function->getFunctionName() : swap_relations.at(function->getFunctionName());

        const auto * func_node = function->getArguments().getNodes()[func_id]->as<FunctionNode>();
        /// Explicit-time-zone overloads cannot be handled: the preimage API does not receive
        /// constant function arguments.
        if (!func_node || func_node->getArguments().getNodes().size() != 1)
            return;

        const auto & argument_node = func_node->getArguments().getNodes()[0];
        if (isFloat(removeNullable(argument_node->getResultType())))
        {
            optimizeNumericFilter(node, comparator, *func_node, argument_node, *literal);
            return;
        }

        if (!getSettings()[Setting::optimize_time_filter_with_preimage] || !literal->getResultType()->isValueRepresentedByUnsignedInteger())
            return;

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

    void leaveImpl(QueryTreeNodePtr & node)
    {
        /// `floor(x) = 3 AND x > 10`: the conjunction that replaced the comparison joins the conjunction it is in,
        /// where the optimizations of comparisons look for the conditions on `x`.
        auto * function = node->as<FunctionNode>();
        if (!function || function->getFunctionName() != "and" || created_conjunctions.empty())
            return;

        auto & arguments = function->getArguments().getNodes();
        const auto is_created = [&](const QueryTreeNodePtr & argument) { return created_conjunctions.contains(argument.get()); };
        if (std::ranges::none_of(arguments, is_created))
            return;

        QueryTreeNodes flattened_arguments;
        for (auto & argument : arguments)
        {
            if (is_created(argument))
                flattened_arguments.append_range(argument->as<FunctionNode &>().getArguments().getNodes());
            else
                flattened_arguments.push_back(std::move(argument));
        }
        arguments = std::move(flattened_arguments);
        resolveOrdinaryFunctionNodeByName(*function, "and", getContext());
    }

private:
    /// The conjunctions that `optimizeNumericFilter` created; the nodes are alive in the tree.
    std::unordered_set<const IQueryTreeNode *> created_conjunctions;

    /// A comparison of a function of a float with a constant, for a function that knows its preimage:
    /// `floor(x) = 3` is `x >= 3 AND x < 4`, and `floor(x) > 3` is `x >= 4`.
    void optimizeNumericFilter(
        QueryTreeNodePtr & node,
        const String & comparator,
        const FunctionNode & function_node,
        const QueryTreeNodePtr & argument_node,
        const ConstantNode & literal)
    {
        /// `floor(x) != 3` is true for a NaN, which is outside of every interval.
        if (!getSettings()[Setting::optimize_numeric_filter_with_preimage] || comparator == "notEquals")
            return;

        const auto function_base = function_node.isOrdinaryCall() ? function_node.getFunction() : nullptr;
        if (!function_base || !function_base->hasInformationAboutPreimage() || !isNativeNumber(literal.getResultType()))
            return;

        if (readsGroupByKey(node) || !canBeWrittenTwice(argument_node))
            return;

        const auto preimage = function_base->getPreimage(*removeNullable(argument_node->getResultType()), literal.getValue());
        if (!preimage)
            return;

        const auto first = std::make_shared<ConstantNode>(preimage->first);
        const auto second = std::make_shared<ConstantNode>(preimage->second);
        QueryTreeNodePtr new_node;
        if (comparator == "equals")
            new_node = createFunctionNode(
                "and", createFunctionNode("greaterOrEquals", argument_node, first), createFunctionNode("less", argument_node, second));
        else if (comparator == "greater")
            new_node = createFunctionNode("greaterOrEquals", argument_node, second);
        else if (comparator == "lessOrEquals")
            new_node = createFunctionNode("less", argument_node, second);
        else
            new_node = createFunctionNode(comparator, argument_node, first);

        if (!new_node->getResultType()->equals(*node->getResultType()))
            return;

        if (comparator == "equals")
            created_conjunctions.insert(new_node.get());
        node = std::move(new_node);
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
