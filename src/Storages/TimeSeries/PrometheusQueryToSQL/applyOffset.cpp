#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOffset.h>

#include <Common/Exception.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    /// Applies an offset for the evaluation time: <expression> offset 1d
    SQLQueryPiece offsetEvaluationTime(
        const PrometheusQueryTree::Offset * offset_node,
        SQLQueryPiece && expression,
        DurationType offset_value,
        ConverterContext & context)
    {
        expression.node = offset_node;

        /// A range vector keeps the timestamps of its samples, the range function consuming it shifts its grid instead.
        if (expression.type == ResultType::RANGE_VECTOR)
            return std::move(expression);

        switch (expression.store_method)
        {
            case StoreMethod::EMPTY:
            {
                return std::move(expression);
            }

            case StoreMethod::CONST_SCALAR:
            case StoreMethod::CONST_STRING:
            case StoreMethod::SINGLE_SCALAR:
            case StoreMethod::SCALAR_GRID:
            case StoreMethod::VECTOR_GRID:
            case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
            {
                expression.start_time += offset_value;
                expression.end_time += offset_value;
                return std::move(expression);
            }

            case StoreMethod::SAMPLES:
            case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
            case StoreMethod::TIMESTAMP_AND_VALUE:
            {
                /// Can't get in here because these store methods are used only for range vectors, and they are returned above as is.
                throwUnexpectedStoreMethod(expression, context);
            }
        }

        UNREACHABLE();
    }

    /// Applies a fixed evaluation time: <expression> @ 1609746000, @ start(), or @ end()
    SQLQueryPiece setEvaluationTime(
        const PrometheusQueryTree::Offset * offset_node, SQLQueryPiece && expression, ConverterContext & context)
    {
        /// A range vector already contains the samples evaluated at the fixed time. Keep its timestamps and, for a
        /// subquery, its complete inner grid intact. A range-vector function will aggregate it at the fixed time.
        if (expression.type == ResultType::RANGE_VECTOR)
        {
            expression.node = offset_node;
            return std::move(expression);
        }

        auto node_range = context.node_range_getter.getEvaluationRange(offset_node);
        if (node_range.empty())
            return SQLQueryPiece{offset_node, offset_node->result_type, StoreMethod::EMPTY};

        /// <expression> is expected to be calculated at a fixed evaluation time.
        if (expression.start_time != expression.end_time)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Expression {} is expected to be calculated at a fixed evaluation time",
                            getPromQLText(expression, context));
        }

        expression.node = offset_node;

        switch (expression.store_method)
        {
            case StoreMethod::EMPTY:
            {
                return std::move(expression);
            }

            case StoreMethod::CONST_SCALAR:
            case StoreMethod::CONST_STRING:
            case StoreMethod::SINGLE_SCALAR:
            case StoreMethod::SCALAR_GRID:
            case StoreMethod::VECTOR_GRID:
            case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
            {
                /// The `Offset` node is in a step-invariant subtree, evaluated at its first step only, so its range is a single step too.
                expression.start_time = node_range.start_time;
                expression.end_time = node_range.end_time;
                expression.step = node_range.step;
                return std::move(expression);
            }

            case StoreMethod::SAMPLES:
            case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
            case StoreMethod::TIMESTAMP_AND_VALUE:
            {
                /// Can't get in here because these store methods are used only for range vectors, and they are returned above as is.
                throwUnexpectedStoreMethod(expression, context);
            }
        }

        UNREACHABLE();
    }
}

SQLQueryPiece applyOffset(const PrometheusQueryTree::Offset * offset_node, SQLQueryPiece && expression, ConverterContext & context)
{
    if (offset_node->hasAtModifier())
    {
        /// Set fixed evaluation time.
        return setEvaluationTime(offset_node, std::move(expression), context);
    }
    else if (auto offset_value = offset_node->offset_value)
    {
        /// Add offset to the evaluation time.
        return offsetEvaluationTime(offset_node, std::move(expression), *offset_value, context);
    }
    else
    {
        return expression;
    }
}

}
