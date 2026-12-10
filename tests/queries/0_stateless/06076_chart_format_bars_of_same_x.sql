-- In a bar chart of the `Chart` format, the rows of a series with the same X are one bar of the sum of their values:
-- the bars are not drawn over each other.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 40, chart_text_height = 8;

SELECT '-- a category in several rows';
SELECT * FROM values('category String, value Int32', ('a', 1), ('b', 5), ('a', 100), ('c', 7), ('a', 20)) FORMAT Chart;

SELECT '-- the same as the sums in the query';
SELECT category, sum(value) AS value FROM values('category String, value Int32', ('a', 1), ('b', 5), ('a', 100), ('c', 7), ('a', 20)) GROUP BY category ORDER BY category FORMAT Chart;

SELECT '-- values of both signs';
SELECT * FROM values('category String, value Int32', ('a', 10), ('b', -5), ('a', -30), ('b', 15)) FORMAT Chart;

SELECT '-- every series has its own sums';
SELECT * FROM values('category String, series String, value Int32', ('a', 's', 1), ('a', 't', 7), ('a', 's', 100), ('b', 's', 5), ('b', 't', 2), ('b', 't', 40)) FORMAT Chart;

SELECT '-- two columns of values';
SELECT * FROM values('category String, first Int32, second Int32', ('a', 1, 10), ('b', 5, 50), ('a', 2, 20)) FORMAT Chart;

SELECT '-- vertical bars: a number as X';
SELECT * FROM values('x UInt8, value Int32', (0, 1), (1, 5), (0, 100), (2, 50)) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- many rows are a few bars: the limit is on the number of the bars';
SELECT number % 3 AS x, 1 AS value FROM numbers(100000) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- a line and a scatter plot keep every row';
SELECT * FROM values('x UInt8, value Int32', (0, 1), (1, 5), (1, 100), (2, 50)) FORMAT Chart SETTINGS chart_type = 'line';
SELECT * FROM values('x UInt8, value Int32', (0, 1), (1, 5), (1, 100), (2, 50)) FORMAT Chart SETTINGS chart_type = 'scatter';

SELECT '-- the sum of the largest values is not infinite';
SELECT 'a' AS category, arrayJoin([1e300, 1e300, 1e300]) AS value FORMAT Chart;
