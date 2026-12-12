-- The `unicode` output of the `Chart` format: every type of chart and every kind of the X axis.
-- The data is made of integers, so that the picture does not depend on the precision of floating point functions.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 60, chart_text_height = 14;

SELECT '-- line, numeric X';
SELECT number AS x, pow(number - 30, 2) AS y FROM numbers(61) FORMAT Chart;

SELECT '-- line, two series from two columns, a title';
SELECT number AS x, number * 2 AS double, 100 - number AS rest FROM numbers(51) FORMAT Chart SETTINGS chart_title = 'Two lines';

SELECT '-- line, dates';
SELECT toDate('2026-01-01') + number AS day, number % 7 AS value FROM numbers(90) FORMAT Chart;

SELECT '-- line, times with a time zone: the date is written under the time where it changes';
SELECT toDateTime('2026-03-01 18:00:00', 'UTC') + number * 600 AS time, intDiv(number, 6) AS value FROM numbers(72) FORMAT Chart;

SELECT '-- line, the series are the values of a column (the long form)';
SELECT intDiv(number, 2) AS x, ['first', 'second'][number % 2 + 1] AS name, if(number % 2 = 0, toInt64(number), 40 - toInt64(number)) AS y FROM numbers(40) FORMAT Chart;

SELECT '-- line, a single column: X is the row number';
SELECT number * number AS squares FROM numbers(30) FORMAT Chart;

SELECT '-- bar, categories: horizontal bars with values';
SELECT ['ClickHouse', 'Parquet', 'Arrow', 'ORC'][number + 1] AS name, [120, 75, 42, 9][number + 1] AS value FROM numbers(4) FORMAT Chart;

SELECT '-- bar, categories, two series, negative values';
SELECT ['a', 'b', 'c'][number + 1] AS name, [5, -3, 8][number + 1] AS first, [-2, 4, 1][number + 1] AS second FROM numbers(3) FORMAT Chart;

SELECT '-- bar, numeric X: vertical bars';
SELECT number AS x, [1, 4, 9, 7, 3, 8, 2, 6, 5, 10][number + 1] AS y FROM numbers(10) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- bar, dates: a histogram by days';
SELECT toDate('2026-02-01') + number AS day, 5 + number % 4 AS value FROM numbers(14) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- scatter: X is not sorted';
SELECT (number * 37) % 101 AS x, (number * 53) % 89 AS y FROM numbers(80) FORMAT Chart;

SELECT '-- large and small numbers on the axes';
SELECT number * 1000000 AS x, number * number * 250000 AS y FROM numbers(41) FORMAT Chart;
SELECT number AS x, number / 1000 AS y FROM numbers(11) FORMAT Chart;

SELECT '-- NULL and non-finite values are skipped';
SELECT number AS x, if(number % 5 = 0, NULL, number) AS y, if(number = 7, nan, if(number = 8, inf, toFloat64(20 - number))) AS z FROM numbers(21) FORMAT Chart;

SELECT '-- a single point, a constant, and no data';
SELECT 5 AS x, 10 AS y FORMAT Chart;
SELECT number AS x, 3 AS y FROM numbers(10) FORMAT Chart;
SELECT number AS x, number AS y FROM numbers(10) WHERE 0 FORMAT Chart;

SELECT '-- wide and combining characters in the names';
SELECT ['数据库', 'café', 'été'][number + 1] AS name, number + 1 AS value FROM numbers(3) FORMAT Chart;

SELECT '-- control characters in the names cannot break the terminal';
SELECT 'a\e[31mb\nc\0d' AS name, 1 AS value FORMAT Chart;

SELECT '-- the result does not depend on the size of blocks';
SELECT number AS x, pow(number - 30, 2) AS y FROM numbers(61) FORMAT Chart SETTINGS max_block_size = 7;

SELECT '-- an explicit size, colors';
SELECT number AS x, number AS up, 10 - number AS down FROM numbers(11) FORMAT Chart SETTINGS chart_text_width = 30, chart_text_height = 8, output_format_pretty_color = 1;
SELECT ['a', 'b'][number + 1] AS name, number + 1 AS value FROM numbers(2) FORMAT Chart SETTINGS chart_text_width = 30, output_format_pretty_color = 1;

SELECT '-- the ticks of the horizontal axis are at equal distances from each other, at every width';
SELECT number AS x, number % 7 AS y FROM numbers(61) FORMAT Chart SETTINGS chart_text_width = 62, chart_text_height = 6;
SELECT number AS x, number % 7 AS y FROM numbers(61) FORMAT Chart SETTINGS chart_text_width = 67, chart_text_height = 6;
SELECT number AS x, number % 7 AS y FROM numbers(61) FORMAT Chart SETTINGS chart_text_width = 71, chart_text_height = 6;

SELECT '-- also for years, which are almost equal, and for bars with ticks between them; but not for months, which are not equal';
SELECT toDate('1990-01-01') + INTERVAL number YEAR AS year, number % 4 AS value FROM numbers(30) FORMAT Chart SETTINGS chart_text_height = 6;
SELECT arrayJoin([0, 10, 20]) AS x, x + 5 AS y FORMAT Chart SETTINGS chart_type = 'bar', chart_text_width = 61, chart_text_height = 6;
SELECT toDate('2026-01-01') + number AS day, number % 5 AS value FROM numbers(150) FORMAT Chart SETTINGS chart_text_width = 70, chart_text_height = 6;
-- Temporary line to make the flaky check run this test.
