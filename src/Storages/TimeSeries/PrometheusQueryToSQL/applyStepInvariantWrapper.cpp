#include <Storages/TimeSeries/PrometheusQueryToSQL/applyStepInvariantWrapper.h>

#include <Common/Exception.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece applyStepInvariantWrapper(
    const PrometheusQueryTree::StepInvariantWrapper * wrapper_node, SQLQueryPiece && expression, ConverterContext & context)
{
    if (expression.type == ResultType::RANGE_VECTOR)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Range vector can't be step invariant. Wrapped node: {}", wrapper_node->getTypeAndName());

    const auto node_range = context.node_range_getter.get(wrapper_node);
    if (node_range.empty())
        return SQLQueryPiece{wrapper_node, wrapper_node->result_type, StoreMethod::EMPTY};

    /// The range getter gives the child of a wrapper only the first step of the wrapper's range.
    if (expression.start_time != expression.end_time)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Expression {} is expected to be calculated at a fixed evaluation time",
                        getPromQLText(expression, context));
    }

    expression.node = wrapper_node;

    switch (expression.store_method)
    {
        case StoreMethod::EMPTY:
        {
            return std::move(expression);
        }

        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        {
            /// A single value already stands for every step of its range, so only the range changes.
            expression.start_time = node_range.start_time;
            expression.end_time = node_range.end_time;
            expression.step = node_range.step;
            return std::move(expression);
        }

        case StoreMethod::SCALAR_GRID:
        case StoreMethod::VECTOR_GRID:
        {
            /// For scalar grid:
            /// SELECT arrayResize([], <count_of_time_steps>, values[1]) AS values
            /// FROM <scalar_grid>
            ///
            /// For vector grid:
            /// SELECT group,
            ///        arrayResize([], <count_of_time_steps>, values[1]) AS values
            /// FROM <vector_grid>
            SelectQueryBuilder builder;

            if (expression.store_method == StoreMethod::VECTOR_GRID)
                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            auto new_values = makeASTFunction(
                "arrayResize",
                make_intrusive<ASTLiteral>(Array{}),
                make_intrusive<ASTLiteral>(
                    stepsInTimeSeriesRange(node_range.start_time, node_range.end_time, node_range.step)),
                makeASTFunction("arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u)));

            new_values->setAlias(ColumnNames::Values);
            builder.select_list.push_back(std::move(new_values));

            auto & subqueries = context.subqueries;
            subqueries.emplace_back(subqueries.size(), std::move(expression.select_query), SQLSubqueryType::TABLE);
            builder.from_table = subqueries.back().name;

            expression.select_query = builder.getSelectQuery();

            expression.start_time = node_range.start_time;
            expression.end_time = node_range.end_time;
            expression.step = node_range.step;
            return std::move(expression);
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::SAMPLES:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here: a string literal is never wrapped, and the other two are used only for range vectors, rejected above.
            throwUnexpectedStoreMethod(expression, context);
        }
    }

    UNREACHABLE();
}
}
