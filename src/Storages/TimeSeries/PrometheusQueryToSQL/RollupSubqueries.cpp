#include <Storages/TimeSeries/PrometheusQueryToSQL/RollupSubqueries.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRangeGetter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultColumns.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/tryExtractRollup.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    ASTPtr makeRangeTableFunction(
        const String & expression, const NodeEvaluationRange & range, const StorageID & table, const DataTypePtr & type)
    {
        return makeASTFunction(
            "prometheusQueryRange",
            make_intrusive<ASTLiteral>(table.getDatabaseName()),
            make_intrusive<ASTLiteral>(table.getTableName()),
            make_intrusive<ASTLiteral>(expression),
            timeSeriesTimestampToAST(range.start_time, type),
            timeSeriesTimestampToAST(range.end_time, type),
            timeSeriesDurationToAST(range.step, type));
    }

    ASTPtr readRollupGrid(const String & expression, const NodeEvaluationRange & range, const ConverterContext & context)
    {
        SelectQueryBuilder builder;
        builder.from_table_function = makeRangeTableFunction(expression, range, context.time_series_storage_id, context.result_timestamp_type);

        /// Group IDs belong to the parent query, so restore them from the cached labels.
        builder.select_list.push_back(makeASTFunction("timeSeriesTagsToGroup", make_intrusive<ASTIdentifier>(ColumnNames::Tags)));
        builder.select_list.back()->setAlias(ColumnNames::Group);
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::RollupGrid));
        builder.select_list.back()->setAlias(ColumnNames::Values);
        return builder.getSelectQuery();
    }
}


ASTPtr buildRollupQuery(const String & query, const PrometheusQueryTree & tree, const PrometheusQueryEvaluationSettings & settings)
{
    const auto range = NodeEvaluationRangeGetter::calculateQueryRange(tree, settings);
    const auto type = getPromQLResultTimestampType(settings.time_scale, settings.time_zone);
    SelectQueryBuilder builder;
    builder.from_table_function = makeRangeTableFunction(query, range, settings.time_series_storage_id, type);
    for (const auto & column : getResultColumns(tree, settings))
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(column.name));
    return builder.getSelectQuery();
}


std::optional<SQLQueryPiece> RollupSubqueries::tryRead(const Node * node, ConverterContext & context)
{
    if (node == context.promql_tree->getRoot() || node->result_type != ResultType::INSTANT_VECTOR)
        return {};
    const auto & range = context.node_range_getter.getEvaluationRange(node);
    const auto rollup = tryMatchRollup(*node, range.step);
    if (!rollup || !rollup->getGrid(range, cutoff, /*is_subquery=*/ true))
        return {};

    /// Compare the expression after matcher pushdown. Two occurrences can have different grids
    /// inside subqueries even when their PromQL text is identical.
    const String expression = node->toString(*context.promql_tree);
    auto key = fmt::format("{}:{}:{}:{}", range.start_time.value, range.end_time.value, range.step.value, expression);
    auto [it, inserted] = subquery_indices.try_emplace(std::move(key), context.subqueries.size());
    const auto index = it->second;
    if (inserted)
        context.subqueries.emplace_back(index, readRollupGrid(expression, range, context), SQLSubqueryType::TABLE);
    else
        context.subqueries[index].subquery_type = SQLSubqueryType::MATERIALIZED_TABLE;

    SelectQueryBuilder builder;
    builder.from_table = context.subqueries[index].name;
    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
    SQLQueryPiece piece{node, ResultType::INSTANT_VECTOR, StoreMethod::VECTOR_GRID};
    piece.metric_name_count = rollup->keeps_metric_name ? MetricNameCount::UNKNOWN : MetricNameCount::ZERO;
    piece.start_time = range.start_time;
    piece.end_time = range.end_time;
    piece.step = range.step;
    piece.select_query = builder.getSelectQuery();
    return piece;
}


ASTPtr projectRollupGrid(ASTPtr query, const Names & columns, const PrometheusQueryEvaluationSettings & settings)
{
    SelectQueryBuilder builder;
    builder.with.emplace_back(0, std::move(query), SQLSubqueryType::TABLE);
    builder.from_table = builder.with.back().name;
    const auto type = getPromQLResultTimestampType(settings.time_scale, settings.time_zone);
    auto step = timeSeriesDurationToAST(*settings.step, type);
    auto aggregate = makeASTFunction(
        "timeSeriesLastToGrid",
        timeSeriesTimestampToAST(*settings.start_time, type),
        timeSeriesTimestampToAST(*settings.end_time, type),
        step, step->clone());
    for (const auto & name : columns)
    {
        if (name == ColumnNames::RollupGrid)
        {
            auto samples = makeASTFunction("array", make_intrusive<ASTIdentifier>(ColumnNames::Samples));
            auto values = makeASTFunction("arrayReduce", make_intrusive<ASTLiteral>(aggregate->formatWithSecretsOneLine()), std::move(samples));
            values->setAlias(name);
            builder.select_list.push_back(std::move(values));
        }
        else
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(name));
    }
    return builder.getSelectQuery();
}

}
