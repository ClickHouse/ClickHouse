-- The roles of the columns in a heatmap of the `Chart` format, and the errors.

SET chart_type = 'heatmap', chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 40, chart_text_height = 8;

SELECT '-- X is the first column that is a number, a date or a time; the column before it is the rows';
SELECT ['a', 'b'][number % 2 + 1] AS name, number AS x, number + 1 AS value FROM numbers(6) FORMAT Chart;

SELECT '-- the next column is Y, and a category after it is the series';
SELECT number % 3 AS x, intDiv(number, 3) AS y, ['a', 'b'][number % 2 + 1] AS name FROM numbers(6) FORMAT Chart;

SELECT '-- two categories: the first one is the rows, the second one is the series';
SELECT number AS x, ['a', 'b'][number % 2 + 1] AS name, ['c', 'd'][intDiv(number, 3) + 1] AS kind FROM numbers(6) FORMAT Chart;

SELECT '-- the roles are set explicitly';
SELECT number AS a, number % 2 AS b, toString(number % 3) AS c, number + 1 AS d FROM numbers(6) FORMAT Chart SETTINGS chart_x = 'b', chart_y = 'c', chart_value = 'd', chart_series = 'a';

SELECT '-- a numeric column as the series, so the heatmap is a stripe';
SELECT number AS x, number % 2 AS kind FROM numbers(6) FORMAT Chart SETTINGS chart_series = 'kind';

SELECT '-- dates along Y are the rows';
SELECT number % 3 AS x, toDate('2026-01-01') + intDiv(number, 3) AS day FROM numbers(6) FORMAT Chart;

SELECT '-- Nullable and LowCardinality columns';
SELECT toNullable(number % 3) AS x, toLowCardinality(['a', 'b'][intDiv(number, 3) + 1]) AS name, toNullable(number) AS value FROM numbers(6) FORMAT Chart;

SELECT '-- the settings of a heatmap do not change the output of other formats';
SELECT number AS x FROM numbers(2) FORMAT TSV SETTINGS chart_value = 'x', chart_grid_size = 5;

SELECT '-- errors';
SELECT 'a' AS x FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT 'a' AS name, 1 AS x FORMAT Chart SETTINGS chart_x = 'name'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, 'a' AS name FORMAT Chart SETTINGS chart_value = 'name'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, 3 AS value FORMAT Chart SETTINGS chart_x = 'x', chart_value = 'x'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, 3 AS value FORMAT Chart SETTINGS chart_y = 'x, y'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, 3 AS first, 4 AS second FORMAT Chart SETTINGS chart_value = 'first'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, 'a' AS s, 'b' AS t FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, 'a' AS name, 3 AS first, 4 AS second FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y, -1 AS value FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT number AS x, toString(number) AS name FROM numbers(1001) FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT number AS x, number AS y, toString(number) AS name FROM numbers(101) FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_grid_size = 1001; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_type = 'line', chart_value = 'y'; -- { clientError BAD_ARGUMENTS }
