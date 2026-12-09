-- The `unicode` output of the `Chart` format is made of ASCII characters only
-- if the charset of the `Pretty` formats is ASCII, which the client sets if the terminal is not in UTF-8.

SET chart_output = 'unicode', output_format_pretty_grid_charset = 'ASCII', output_format_pretty_color = 0, chart_text_width = 60, chart_text_height = 14;

SELECT '-- line';
SELECT number AS x, pow(number - 30, 2) AS y FROM numbers(61) FORMAT Chart;

SELECT '-- line, two series, a title';
SELECT number AS x, number * 2 AS double, 100 - number AS rest FROM numbers(51) FORMAT Chart SETTINGS chart_title = 'Two lines';

SELECT '-- horizontal bars: a bar is a whole number of characters, at least one';
SELECT ['ClickHouse', 'Parquet', 'Arrow', 'ORC', 'none'][number + 1] AS name, [120, 75, 42, 1, 0][number + 1] AS value FROM numbers(5) FORMAT Chart;

SELECT '-- horizontal bars, two series, negative values';
SELECT ['a', 'b', 'c'][number + 1] AS name, [5, -3, 8][number + 1] AS first, [-2, 4, 1][number + 1] AS second FROM numbers(3) FORMAT Chart;

SELECT '-- vertical bars';
SELECT number AS x, [1, 4, 9, 7, 3, 8, 2, 6, 5, 10][number + 1] AS y FROM numbers(10) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- scatter';
SELECT (number * 37) % 101 AS x, (number * 53) % 89 AS y FROM numbers(80) FORMAT Chart;

SELECT '-- a long name is cut with three dots';
SELECT ['a name that is too long for a narrow chart', 'b'][number + 1] AS name, number + 1 AS value FROM numbers(2) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- heatmap: nine characters from the lightest to the heaviest one';
SELECT cityHash64(number, 1) % 100 + cityHash64(number, 2) % 100 AS x, cityHash64(number, 3) % 50 + cityHash64(number, 4) % 50 AS y FROM numbers(20000) FORMAT Chart SETTINGS chart_type = 'heatmap';

SELECT '-- heatmap with a row for every category';
SELECT number % 24 AS hour, ['api', 'web', 'batch'][intDiv(number, 24) + 1] AS service, (number * 7) % 23 AS requests FROM numbers(72) FORMAT Chart SETTINGS chart_type = 'heatmap';

SELECT '-- with colors, the series differ by color, and the tiles of a heatmap are spaces with a background';
SELECT number AS x, number AS up, 3 - number AS down FROM numbers(4) FORMAT Chart SETTINGS output_format_pretty_color = 1, chart_text_width = 24, chart_text_height = 6;
SELECT number % 4 AS x, intDiv(number, 4) AS y, number AS value FROM numbers(8) FORMAT Chart SETTINGS output_format_pretty_color = 1, chart_text_width = 20, chart_text_height = 6, chart_type = 'heatmap';
