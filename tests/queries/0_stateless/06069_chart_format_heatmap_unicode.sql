-- The `unicode` output of a heatmap of the `Chart` format.
-- The data is made of integers, so that the picture does not depend on the precision of floating point functions.

SET chart_type = 'heatmap', chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 60, chart_text_height = 14;

SELECT '-- two coordinates: the density of the rows';
SELECT cityHash64(number, 1) % 100 + cityHash64(number, 2) % 100 AS x, cityHash64(number, 3) % 50 + cityHash64(number, 4) % 50 AS y FROM numbers(20000) FORMAT Chart;

SELECT '-- two coordinates and a value: the sums of the value';
SELECT cityHash64(number, 1) % 100 + cityHash64(number, 2) % 100 AS x, cityHash64(number, 3) % 50 + cityHash64(number, 4) % 50 AS y, x AS weight FROM numbers(20000) FORMAT Chart;

SELECT '-- two values: without colors, a tile shows the largest of the shares';
SELECT cityHash64(number, 1) % 100 + cityHash64(number, 2) % 100 AS x, cityHash64(number, 3) % 50 + cityHash64(number, 4) % 50 AS y, x AS right, 200 - x AS left FROM numbers(20000) FORMAT Chart;

SELECT '-- a category after two coordinates: the series';
SELECT if(number % 2 = 0, 0, 60) + cityHash64(number, 1) % 70 + cityHash64(number, 2) % 70 AS x, cityHash64(number, 3) % 50 + cityHash64(number, 4) % 50 AS y, ['even', 'odd'][number % 2 + 1] AS kind FROM numbers(20000) FORMAT Chart;

SELECT '-- one coordinate: a stripe; without the requested height, it is two lines';
SELECT cityHash64(number, 1) % 100 + cityHash64(number, 2) % 100 AS x FROM numbers(20000) FORMAT Chart SETTINGS chart_text_height = 0;

SELECT '-- one coordinate and a value: every value of the coordinate has a tile';
SELECT number AS hour, [1, 1, 0, 0, 0, 2, 5, 9, 14, 12, 10, 11, 13, 12, 11, 10, 12, 15, 17, 14, 9, 6, 4, 2][number + 1] AS requests FROM numbers(24) FORMAT Chart SETTINGS chart_value = 'requests', chart_text_height = 0;

SELECT '-- one coordinate and a category: a row for every category; without the requested height, a row is a line';
SELECT cityHash64(number, 1) % 100 + cityHash64(number, 2) % (50 + 50 * (number % 4)) AS x, ['alpha', 'beta', 'gamma', 'delta'][number % 4 + 1] AS name FROM numbers(20000) FORMAT Chart SETTINGS chart_text_height = 0;

SELECT '-- time, a category and a value: a row for every category with the sums';
SELECT toDateTime('2026-03-01 00:00:00', 'UTC') + number * 3600 AS time, ['api', 'web', 'batch'][number % 3 + 1] AS service, (number * 7) % 23 AS requests FROM numbers(216) FORMAT Chart SETTINGS chart_text_height = 0;

SELECT '-- the values of both coordinates are at equal distances: a tile for every pair';
SELECT number % 24 AS hour, intDiv(number, 24) AS day, (number * 13) % 29 AS value FROM numbers(168) FORMAT Chart SETTINGS chart_title = 'Load by hour and day';

SELECT '-- the beginnings of months are at about equal distances';
SELECT toStartOfMonth(toDate('2025-01-01') + number * 5) AS month, ['first', 'second'][number % 2 + 1] AS name, number % 7 AS value FROM numbers(140) FORMAT Chart SETTINGS chart_text_height = 0;

SELECT '-- the requested height is divided between the rows';
SELECT number % 10 AS x, ['a', 'b'][intDiv(number, 10) + 1] AS name, number AS value FROM numbers(20) FORMAT Chart SETTINGS chart_text_height = 9;

SELECT '-- a single point';
SELECT 5 AS x, 7 AS y FORMAT Chart;

SELECT '-- a single value of the only coordinate';
SELECT 5 AS x FROM numbers(3) FORMAT Chart SETTINGS chart_text_height = 0;

SELECT '-- more whole numbers than tiles: a tile has a whole number of them, so the tiles are the same if the data is uniform';
SELECT number % 200 AS x, intDiv(number, 200) AS y FROM numbers(1400) FORMAT Chart;

SELECT '-- many more whole numbers than tiles, with a value';
SELECT number AS x, number % 7 AS y, 1 + number % 3 AS value FROM numbers(7000) FORMAT Chart;

SELECT '-- the times of every minute of a day: a bin is a whole number of minutes';
SELECT toDateTime('2026-03-01 00:00:00', 'UTC') + number * 60 AS time FROM numbers(1440) FORMAT Chart SETTINGS chart_text_height = 0;

SELECT '-- fractional numbers';
SELECT (cityHash64(number, 1) % 1000 + cityHash64(number, 2) % 1000) / 1000 AS x, (cityHash64(number, 3) % 1000 + cityHash64(number, 4) % 1000) / 4000 AS y FROM numbers(20000) FORMAT Chart;

SELECT '-- no data';
SELECT number AS x, number AS y FROM numbers(3) WHERE 0 FORMAT Chart;

SELECT '-- rows without values are skipped';
SELECT number AS x, if(number % 2 = 0, NULL, number) AS y, if(number = 5, nan, 1) AS value FROM numbers(10) FORMAT Chart;

SELECT '-- with colors: the tiles are spaces with a background of a 24-bit color, and the key shows the colors';
SELECT number % 4 AS x, intDiv(number, 4) AS y, number AS value FROM numbers(8) FORMAT Chart SETTINGS output_format_pretty_color = 1, chart_text_width = 20, chart_text_height = 6;

SELECT '-- with colors: the colors of two series are mixed';
SELECT number AS x, number AS first, 3 - number AS second FROM numbers(4) FORMAT Chart SETTINGS output_format_pretty_color = 1, chart_text_width = 20, chart_text_height = 0, chart_value = 'first, second';
