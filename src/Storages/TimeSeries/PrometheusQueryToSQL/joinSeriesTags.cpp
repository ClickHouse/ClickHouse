#include <Storages/TimeSeries/PrometheusQueryToSQL/joinSeriesTags.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <base/defines.h>


namespace DB::PrometheusQueryToSQL
{

ASTPtr joinSeriesTags(
    ASTPtr && query, const String & series, const Strings & columns, SQLSubqueries & subqueries, bool filtered_by_series)
{
    chassert(!series.empty());

    subqueries.emplace_back(subqueries.size(), std::move(query), SQLSubqueryType::TABLE);
    const String with_id = subqueries.back().name;

    SelectQueryBuilder builder;

    builder.select_list.push_back(make_intrusive<ASTIdentifier>(Strings{series, TimeSeriesColumnNames::Tags}));
    builder.select_list.back()->setAlias(TimeSeriesColumnNames::Tags);

    for (const auto & column : columns)
    {
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(Strings{with_id, column}));
        builder.select_list.back()->setAlias(column);
    }

    builder.from_table = with_id;
    builder.join_table = series;
    builder.join_kind = filtered_by_series ? JoinKind::Left : JoinKind::Inner;
    builder.join_strictness = JoinStrictness::All;
    builder.join_on = makeASTFunction(
        "equals",
        make_intrusive<ASTIdentifier>(Strings{with_id, TimeSeriesColumnNames::ID}),
        make_intrusive<ASTIdentifier>(Strings{series, TimeSeriesColumnNames::ID}));

    return builder.getSelectQuery();
}

}
