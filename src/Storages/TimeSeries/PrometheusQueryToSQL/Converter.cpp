#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>

#include <Common/checkStackSize.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyAggregationOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorOr.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFusedAggregationBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyLabelManipulationFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOffset.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applySubquery.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyUnaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/collectAnnotations.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/finalizeSQL.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultColumns.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultType.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/repeatExpressionResult.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/pushDownLabelMatchers.h>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    SQLQueryPiece visitNode(const Node * node, ConverterContext & context);

    SQLQueryPiece visitNodeImpl(const Node * node, ConverterContext & context)
    {
        /// The checks in the parser don't make a tree safe to convert:
        /// a chain of unary operators takes more stack per operator here than in the parser.
        checkStackSize();

        switch (node->node_type)
        {
            case NodeType::Scalar:
            {
                const auto * scalar_node = static_cast<const PrometheusQueryTree::Scalar *>(node);
                return fromLiteral(scalar_node, context);
            }

            case NodeType::StringLiteral:
            {
                const auto * string_node = static_cast<const PrometheusQueryTree::StringLiteral *>(node);
                return fromLiteral(string_node, context);
            }

            case NodeType::InstantSelector:
            {
                const auto * instant_selector = static_cast<const PrometheusQueryTree::InstantSelector *>(node);
                return fromSelector(instant_selector, context);
            }

            case NodeType::RangeSelector:
            {
                const auto * range_selector = static_cast<const PrometheusQueryTree::RangeSelector *>(node);
                return fromSelector(range_selector, context);
            }

            case NodeType::Subquery:
            {
                const auto * subquery_node = static_cast<const PrometheusQueryTree::Subquery *>(node);
                SQLQueryPiece expression = visitNode(subquery_node->getExpression(), context);
                return applySubquery(subquery_node, std::move(expression), context);
            }

            case NodeType::Offset:
            {
                const auto * offset_node = static_cast<const PrometheusQueryTree::Offset *>(node);
                SQLQueryPiece expression = visitNode(offset_node->getExpression(), context);
                return applyOffset(offset_node, std::move(expression), context);
            }

            case NodeType::Function:
            {
                const auto * function = static_cast<const PrometheusQueryTree::Function *>(node);

                if (isLabelManipulationFunction(function->function_name))
                {
                    /// Nested label manipulation functions are applied together.
                    auto chain = getLabelManipulationFunctionChain(function);
                    std::vector<SQLQueryPiece> arguments;
                    for (const auto * argument_node : chain.argument_nodes)
                        arguments.push_back(visitNode(argument_node, context));
                    return applyLabelManipulationFunction(chain.function_nodes, std::move(arguments), context);
                }

                std::vector<SQLQueryPiece> arguments;
                for (const auto * arg_node : function->getArguments())
                {
                    arguments.push_back(visitNode(arg_node, context));
                }
                collectAnnotations(function, arguments, context, visitNode);
                return applyFunction(function, std::move(arguments), context);
            }

            case NodeType::UnaryOperator:
            {
                const auto * unary_operator = static_cast<const PrometheusQueryTree::UnaryOperator *>(node);
                SQLQueryPiece argument = visitNode(unary_operator->getArgument(), context);
                return applyUnaryOperator(unary_operator, std::move(argument), context);
            }

            case NodeType::BinaryOperator:
            {
                const auto * binary_operator = static_cast<const PrometheusQueryTree::BinaryOperator *>(node);

                if (canFuseAggregationBinaryOperator(binary_operator, context))
                {
                    const auto * aggregation
                        = static_cast<const PrometheusQueryTree::AggregationOperator *>(binary_operator->getLeftArgument());
                    const size_t first_annotation = context.annotations ? context.annotations->size() : 0;
                    SQLQueryPiece argument = visitNode(aggregation->getArguments().at(0), context);

                    /// Prometheus evaluates both arguments, so the right one adds the same annotations at its own positions.
                    const auto * right_aggregation
                        = static_cast<const PrometheusQueryTree::AggregationOperator *>(binary_operator->getRightArgument());
                    repeatAnnotationsForEqualArgument(
                        aggregation->getArguments().at(0), right_aggregation->getArguments().at(0), first_annotation, context);

                    return applyFusedAggregationBinaryOperator(binary_operator, std::move(argument), context);
                }

                if (isBinaryOperatorOr(binary_operator->operator_name))
                {
                    /// Chained operators `or` are applied together.
                    auto chain = getBinaryOperatorOrChain(binary_operator, context);
                    std::vector<SQLQueryPiece> arguments;
                    for (const auto * argument_node : chain.argument_nodes)
                        arguments.push_back(visitNode(argument_node, context));
                    return applyBinaryOperatorOr(chain.operator_nodes, std::move(arguments), context);
                }

                SQLQueryPiece left_argument = visitNode(binary_operator->getLeftArgument(), context);
                SQLQueryPiece right_argument = visitNode(binary_operator->getRightArgument(), context);
                return applyBinaryOperator(binary_operator, std::move(left_argument), std::move(right_argument), context);
            }

            case NodeType::AggregationOperator:
            {
                const auto * aggregation_operator = static_cast<const PrometheusQueryTree::AggregationOperator *>(node);
                std::vector<SQLQueryPiece> arguments;
                for (const auto * arg_node : aggregation_operator->getArguments())
                {
                    arguments.push_back(visitNode(arg_node, context));
                }
                collectAnnotations(aggregation_operator, arguments, context, visitNode);
                return applyAggregationOperator(aggregation_operator, std::move(arguments), context);
            }
        }

        UNREACHABLE();
    }

    SQLQueryPiece visitNode(const Node * node, ConverterContext & context)
    {
        auto piece = visitNodeImpl(node, context);
        chassert(piece.node == node);

        const auto * repeat_range = context.node_range_getter.tryGetRepeatRange(node);
        if (!repeat_range)
            return piece;

        return repeatExpressionResult(std::move(piece), *repeat_range, context);
    }
}


Converter::Converter(std::shared_ptr<const PrometheusQueryTree> promql_tree_, PrometheusQueryEvaluationSettings settings_)
    : promql_tree(std::move(promql_tree_))
    , settings(std::move(settings_))
    , result_type(DB::PrometheusQueryToSQL::getResultType(*promql_tree, settings))
{
}


ColumnsDescription Converter::getResultColumns() const
{
    return DB::PrometheusQueryToSQL::getResultColumns(*promql_tree, settings);
}


ASTPtr Converter::getSQL(Annotations * annotations) const
{
    if (annotations)
    {
        /// Prometheus evaluates every operand and retains its annotations even if the final vector is empty, so collect
        /// them from the original tree, independently of the result-only pushdown of label matchers.
        ConverterContext annotation_context{promql_tree, settings, getResultColumns()};
        annotation_context.annotations = annotations;
        visitNode(promql_tree->getRoot(), annotation_context);
    }

    auto promql_tree_to_convert = settings.push_down_label_matchers ? pushDownLabelMatchers(promql_tree) : promql_tree;
    ConverterContext context{promql_tree_to_convert, settings, getResultColumns()};
    auto query_piece = visitNode(promql_tree_to_convert->getRoot(), context);
    query_piece.type = result_type;
    return finalizeSQL(std::move(query_piece), context);
}

}
