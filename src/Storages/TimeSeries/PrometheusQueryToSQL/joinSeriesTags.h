#pragma once

#include <Core/Types.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLSubquery.h>


namespace DB::PrometheusQueryToSQL
{

/// Replaces the column `id` of a query with the column `tags`, the other columns are `columns`:
///
/// SELECT <series>.tags AS tags, <with_id>.<column> AS <column>, ...
/// FROM <with_id> INNER JOIN <series> ON <with_id>.id = <series>.id
///
/// `with_id` is a new subquery made of `query`. `series` is the name of a subquery with the columns `id` and `tags`, which returns
/// each time series once: `timeSeriesSelector(..., return_columns = 'id_tags')`. It can return time series missing in `query`.
/// `series` is the right side of the JOIN because it returns one stream, and the result has as many streams as the left side.
///
/// `filtered_by_series` tells that `query` returns only the time series of `series`. Then it's a LEFT JOIN: the result is the same,
/// but no runtime filter on `id` is built, which would check every row and remove none.
ASTPtr joinSeriesTags(
    ASTPtr && query, const String & series, const Strings & columns, SQLSubqueries & subqueries, bool filtered_by_series = false);

}
