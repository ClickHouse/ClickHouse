#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/makeNoDuplicateSeriesPerStepCheck.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece dropMetricName(SQLQueryPiece && query_piece, ConverterContext & context)
{
    if (query_piece.metric_name_count == MetricNameCount::ZERO)
        return std::move(query_piece);

    switch (query_piece.store_method)
    {
        case StoreMethod::VECTOR_GRID:
        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        {
            /// When we remove the metric name `__name__` it's possible that we get the same set of tags (i.e. the same `group`)
            /// on time series which were different before we removed the metric name.
            /// Prometheus evaluates each step independently, so this is allowed only if such series don't have values
            /// at the same step (for example, if a metric was renamed at some point), and then their values are merged into one series.
            /// Otherwise it's an error, we can't have multiple time series with the same set of tags in the same resultset.
            ///
            /// Example:
            ///             tags                           timestamp1        timestamp2
            /// metric1{tag1='value1', tag2='value2'}       value_a           value_b
            /// metric2{tag1='value1', tag2='value2'}       value_c           value_d
            ///                                 ||
            ///                                 \/
            ///             tags                           timestamp1        timestamp2
            /// {tag1='value1', tag2='value2'}              value_a           value_b
            /// {tag1='value1', tag2='value2'}              value_c           value_d
            ///
            /// That's why we need the function timeSeriesThrowDuplicateSeriesIf() to detect such cases and throw an exception.
            ///
            /// If `query_piece.metric_name_count` is `ONE`, all series share the same `__name__` tag, so each `new_group`
            /// comes from one series and step 1 is a projection without GROUP BY and HAVING.
            const bool with_histograms = (query_piece.store_method == StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS);

            /// Step 1:
            /// SELECT timeSeriesRemoveTag(group, '__name__') AS new_group,
            ///        anyForEach(values) AS values
            ///        [, anyForEach(histograms) AS histograms]
            /// FROM <vector_grid>
            /// GROUP BY new_group
            /// HAVING timeSeriesThrowDuplicateSeriesIf(<two series have a sample at a step>, new_group) = 0
            /// A series of a grid with histograms has a sample of at most one kind at a step, and either kind counts.
            ///
            /// or, if `query_piece.metric_name_count` is `ONE`:
            /// SELECT timeSeriesRemoveTag(group, '__name__') AS new_group, values[, histograms]
            /// FROM <vector_grid>
            ASTPtr metric_name_removing_query;
            {
                SelectQueryBuilder builder;
                const bool need_duplicate_check = (query_piece.metric_name_count != MetricNameCount::ONE);

                builder.select_list.push_back(makeASTFunction(
                    "timeSeriesRemoveTag", make_intrusive<ASTIdentifier>(ColumnNames::Group), make_intrusive<ASTLiteral>(kMetricName)));
                builder.select_list.back()->setAlias(ColumnNames::NewGroup);

                context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(query_piece.select_query), SQLSubqueryType::TABLE});
                builder.from_table = context.subqueries.back().name;

                if (need_duplicate_check)
                {
                    builder.select_list.push_back(makeNoDuplicateSeriesPerStepValues(make_intrusive<ASTIdentifier>(ColumnNames::Values)));
                    builder.select_list.back()->setAlias(ColumnNames::Values);

                    if (with_histograms)
                    {
                        builder.select_list.push_back(makeNoDuplicateSeriesPerStepValues(make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
                        builder.select_list.back()->setAlias(ColumnNames::Histograms);
                    }

                    builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

                    ASTPtr source_values = make_intrusive<ASTIdentifier>(Strings{builder.from_table, ColumnNames::Values});
                    if (with_histograms)
                        builder.having = makeNoDuplicateSeriesPerStepCheckWithHistograms(
                            std::move(source_values),
                            make_intrusive<ASTIdentifier>(Strings{builder.from_table, ColumnNames::Histograms}),
                            stepsInTimeSeriesRange(query_piece.start_time, query_piece.end_time, query_piece.step),
                            make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
                    else
                        builder.having = makeNoDuplicateSeriesPerStepCheck(std::move(source_values), make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
                }
                else
                {
                    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
                    if (with_histograms)
                        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Histograms));
                }

                metric_name_removing_query = builder.getSelectQuery();
            }

            /// Step 2:
            /// SELECT new_group AS group, values[, histograms]
            /// FROM step1
            ASTPtr column_renaming_query;
            {
                SelectQueryBuilder builder;

                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
                builder.select_list.back()->setAlias(ColumnNames::Group);

                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
                if (with_histograms)
                    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Histograms));

                context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(metric_name_removing_query), SQLSubqueryType::TABLE});
                builder.from_table = context.subqueries.back().name;

                column_renaming_query = builder.getSelectQuery();
            }

            query_piece.select_query = std::move(column_renaming_query);
            query_piece.metric_name_count = MetricNameCount::ZERO;

            return std::move(query_piece);
        }

        case StoreMethod::EMPTY:
        case StoreMethod::CONST_SCALAR:
        case StoreMethod::CONST_STRING:
        case StoreMethod::SINGLE_SCALAR:
        case StoreMethod::SCALAR_GRID:
        {
            /// The constructor sets `ZERO` for such a piece, and nothing may change that.
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "The result of expression {} has store method {} and cannot have a metric name, "
                            "but its metric name count is {} instead of {}",
                            getPromQLText(query_piece, context), query_piece.store_method,
                            query_piece.metric_name_count, MetricNameCount::ZERO);
        }

        case StoreMethod::SAMPLES:
        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// dropMetricName() must not be called with the store methods of the raw samples.
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Cannot drop the metric name from the result of expression {} because of its store method {}",
                            getPromQLText(query_piece, context), query_piece.store_method);
        }
    }

    UNREACHABLE();
}

}
