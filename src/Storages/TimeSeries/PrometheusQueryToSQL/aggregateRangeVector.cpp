#include <Storages/TimeSeries/PrometheusQueryToSQL/aggregateRangeVector.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/joinSeriesTags.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <base/defines.h>


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece aggregateRangeVector(
    const Node * node, SQLQueryPiece && range_vector, ASTPtr && values, const NodeEvaluationRange & node_range, ConverterContext & context)
{
    chassert(range_vector.type == ResultType::RANGE_VECTOR);

    /// A range vector made from a scalar has no `tags` column. The result is still a vector grid with one series without
    /// tags, because the aggregate function returns NULL for a window without enough samples and only VECTOR_GRID can hold NULL.
    const bool from_scalar = (range_vector.store_method == StoreMethod::CONST_SCALAR)
        || (range_vector.store_method == StoreMethod::SINGLE_SCALAR) || (range_vector.store_method == StoreMethod::SCALAR_GRID);

    /// The samples read by a selector have the column `id` instead of `tags`, the tags are joined after the aggregation.
    const bool from_selector = !range_vector.series.empty();

    /// SELECT tags, <values> AS values FROM <range_vector> GROUP BY tags
    SelectQueryBuilder builder;

    if (from_scalar)
    {
        builder.select_list.push_back(timeSeriesNoTagsToAST());
        builder.select_list.back()->setAlias(ColumnNames::Tags);
    }
    else
    {
        const char * key_column = from_selector ? ColumnNames::ID : ColumnNames::Tags;
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(key_column));
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(key_column));
    }

    builder.select_list.push_back(std::move(values));
    builder.select_list.back()->setAlias(ColumnNames::Values);

    if (range_vector.select_query)
    {
        auto & subqueries = context.subqueries;
        subqueries.emplace_back(subqueries.size(), std::move(range_vector.select_query), SQLSubqueryType::TABLE);
        builder.from_table = subqueries.back().name;
    }

    SQLQueryPiece res{node, ResultType::INSTANT_VECTOR, StoreMethod::VECTOR_GRID};
    res.metric_name_count = range_vector.metric_name_count;
    res.start_time = node_range.start_time;
    res.end_time = node_range.end_time;
    res.step = node_range.step;

    res.select_query = builder.getSelectQuery();
    if (from_selector)
        res.select_query = joinSeriesTags(
            std::move(res.select_query), range_vector.series, {ColumnNames::Values}, context.subqueries,
            /* filtered_by_series = */ context.materialize_tags);

    return res;
}

}
