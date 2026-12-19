-- The roles of the columns in the `Chart` format, the limits, and the exceptions.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 40, chart_text_height = 8;

SELECT '-- explicit X and Y: the other numeric column is not drawn';
SELECT number AS a, number * 2 AS b, number * 3 AS c FROM numbers(11) FORMAT Chart SETTINGS chart_x = 'b', chart_y = 'c';

SELECT '-- several Y columns, the names are expressions without aliases';
SELECT number, number + 1, number * 2 FROM numbers(11) FORMAT Chart SETTINGS chart_y = 'number + 1, number * 2';

SELECT '-- a name that is not an identifier is taken as is, or in backticks';
SELECT number AS `the x`, number AS `the, y` FROM numbers(11) FORMAT Chart SETTINGS chart_x = 'the x', chart_y = 'the, y';
SELECT number AS `the x`, number AS `the y`, 10 - number AS z FROM numbers(11) FORMAT Chart SETTINGS chart_y = '`the y`, z';

SELECT '-- an explicit series column: a numeric column can split the rows';
SELECT number % 10 AS x, intDiv(number, 10) AS shard, number AS y FROM numbers(20) FORMAT Chart SETTINGS chart_series = 'shard';

SELECT '-- the long form with two Y columns';
SELECT number % 10 AS x, ['a', 'b'][intDiv(number, 10) + 1] AS name, number AS y, 20 - number AS z FROM numbers(20) FORMAT Chart;

SELECT '-- Nullable and LowCardinality columns in every role';
SELECT toNullable(number) AS x, toLowCardinality(['a', 'b'][number % 2 + 1]) AS name, toNullable(toLowCardinality(number * 2)) AS y FROM numbers(10) FORMAT Chart SETTINGS allow_suspicious_low_cardinality_types = 1;

SELECT '-- the type of the chart is set explicitly';
SELECT ['a', 'b', 'c'][number + 1] AS name, number AS value FROM numbers(3) FORMAT Chart SETTINGS chart_type = 'line';
SELECT number AS x, 10 - number AS y FROM numbers(11) FORMAT Chart SETTINGS chart_type = 'scatter';

SELECT '-- exceptions';
SELECT 'a' AS x FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 'a' AS s, 'b' AS t, 2 AS y FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 'a' AS s, 'b' AS t, 2 AS y FORMAT Chart SETTINGS chart_series = 's'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_x = 'z'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_x = 'x', chart_y = 'x'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_x = 'x, y'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 'a' AS y FORMAT Chart SETTINGS chart_y = 'y'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_y = 'y +'; -- { clientError SYNTAX_ERROR }
SELECT number AS x, toString(number) AS s, 1 AS y FROM numbers(200) FORMAT Chart; -- { clientError BAD_ARGUMENTS }
SELECT number AS x, number AS y FROM numbers(20000) FORMAT Chart SETTINGS chart_type = 'bar'; -- { clientError TOO_MANY_ROWS }
SELECT number AS x, number AS y FROM numbers(101) FORMAT Chart SETTINGS chart_max_rows = 100; -- { clientError TOO_MANY_ROWS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_text_width = 5; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_text_height = 100000; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 2 AS y FORMAT Chart SETTINGS chart_output = 'svg', chart_image_width = 50; -- { clientError BAD_ARGUMENTS }
SELECT 1 FORMAT Chart SETTINGS chart_type = 'pie'; -- { clientError BAD_ARGUMENTS }
SELECT 1 FORMAT Chart SETTINGS chart_output = 'png'; -- { clientError BAD_ARGUMENTS }

SELECT '-- the limit of rows can be removed';
SELECT number AS x, number AS y FROM numbers(101) FORMAT Chart SETTINGS chart_max_rows = 0;

SELECT '-- the settings are accepted with other formats, so an application can draw the chart by itself';
SELECT number AS x, number * 2 AS y FROM numbers(3) FORMAT TSV SETTINGS chart_type = 'bar', chart_x = 'x', chart_y = 'y', chart_title = 'Title';
SELECT name, value, changed FROM system.settings WHERE name LIKE 'chart\_%' ORDER BY name SETTINGS chart_type = 'bar', chart_title = 'Title';
