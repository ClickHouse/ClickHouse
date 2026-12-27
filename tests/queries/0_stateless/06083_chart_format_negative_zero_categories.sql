-- A negative zero and a zero are one series, one category and one row of a heatmap of the `Chart` format,
-- the same as they are one group of `GROUP BY`: the two numbers are equal, although their bytes are not.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 50, chart_text_height = 8;

SELECT '-- what `GROUP BY` does: one group';
SELECT series, sum(value) FROM (SELECT if(number = 0, toFloat64('-0'), toFloat64('0')) AS series, number * 9 + 1 AS value FROM numbers(2)) GROUP BY series;

SELECT '-- the series: one bar of the sum';
SELECT 'bucket' AS x, if(number = 0, toFloat64('-0'), toFloat64('0')) AS series, number * 9 + 1 AS value FROM numbers(2)
FORMAT Chart SETTINGS chart_series = 'series';

SELECT '-- the same in the other order of the rows';
SELECT 'bucket' AS x, if(number = 0, toFloat64('0'), toFloat64('-0')) AS series, number * 9 + 1 AS value FROM numbers(2)
FORMAT Chart SETTINGS chart_series = 'series';

SELECT '-- lines of a series of `Float32`: one line of six points';
SELECT number AS x, if(number % 2 = 0, toFloat32('-0'), toFloat32('0')) AS series, number AS value FROM numbers(6)
FORMAT Chart SETTINGS chart_series = 'series', chart_type = 'line';

SELECT '-- inside a tuple that is a category';
SELECT tuple(if(number = 0, toFloat64('-0'), toFloat64('0'))) AS category, number * 9 + 1 AS value FROM numbers(2) FORMAT Chart;

SELECT '-- inside an array of `Nullable(Float32)`';
SELECT [toNullable(if(number = 0, toFloat32('-0'), toFloat32('0')))] AS category, number * 9 + 1 AS value FROM numbers(2) FORMAT Chart;

SELECT '-- inside a map';
SELECT map('a', if(number = 0, toFloat64('-0'), toFloat64('0'))) AS category, number * 9 + 1 AS value FROM numbers(2) FORMAT Chart;

SELECT '-- in a `LowCardinality` column';
SELECT 'bucket' AS x, toLowCardinality(if(number = 0, toFloat64('-0'), toFloat64('0'))) AS series, number * 9 + 1 AS value FROM numbers(2)
FORMAT Chart SETTINGS chart_series = 'series', allow_suspicious_low_cardinality_types = 1;

SELECT '-- the rows of a heatmap: one row';
SELECT number AS x, tuple(if(number % 2 = 0, toFloat64('-0'), toFloat64('0'))) AS row FROM numbers(4)
FORMAT Chart SETTINGS chart_type = 'heatmap';

SELECT '-- the numbers that are not equal stay apart';
SELECT tuple(toFloat64(number) - 1) AS category, number + 1 AS value FROM numbers(3) FORMAT Chart;
