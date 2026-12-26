#include <Storages/TimeSeries/PrometheusQueryToSQL/buildMissingRangesQuery.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>


namespace DB::PrometheusQueryToSQL
{

ASTPtr buildMissingRangesQuery(
    const std::shared_ptr<const PrometheusQueryTree> & tree,
    PrometheusQueryEvaluationSettings evaluation,
    std::span<const TimeSeriesRollupRange> ranges,
    bool drop_metric_name)
{
    chassert(!ranges.empty());

    /// Each range needs its own selector lookback.
    auto convert = [&](const TimeSeriesRollupRange & range)
    {
        evaluation.start_time = DateTime64{range.start};
        evaluation.end_time = DateTime64{range.end};
        return Converter{tree, evaluation}.getSQL({.sort_range_result = false, .drop_metric_name = drop_metric_name});
    };
    if (ranges.size() == 1)
        return convert(ranges.front());

    ASTs selects;
    selects.reserve(ranges.size());
    for (const auto & range : ranges)
        selects.push_back(convert(range));

    SelectQueryBuilder builder;
    builder.with.emplace_back(0, makeASTUnionAll(std::move(selects)), SQLSubqueryType::TABLE);
    builder.with.back().name = "rollup_intervals";
    builder.from_table = builder.with.back().name;
    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Tags));
    builder.group_by.push_back(builder.select_list.front()->clone());
    auto samples = makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(ColumnNames::Samples));
    samples->setAlias(ColumnNames::Samples);
    builder.select_list.push_back(std::move(samples));
    return builder.getSelectQuery();
}

}
