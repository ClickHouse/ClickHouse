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

SELECT '-- the sum does not depend on the order of the rows: it is not limited on the way';
SELECT 'a' AS category, arrayJoin([1e300, 1e300, -1e300]) AS value FORMAT Chart;
SELECT 'a' AS category, arrayJoin([1e300, -1e300, 1e300]) AS value FORMAT Chart;

SELECT '-- a sum that is too large to be drawn is skipped, as a row with such a value is';
SELECT if(number < 3, 'a', 'b') AS category, if(number < 3, 1e300, 1) AS value FROM numbers(4) FORMAT Chart;

SELECT '-- zero and negative zero are the same X';
SELECT arrayJoin([0., -0., 1.]) AS x, 1 AS value FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- two different integers with the same coordinate are not added up: the bars of 1 and of 10 are at the same place';
SELECT 9007199254740992 + number AS x, number * 9 + 1 AS value FROM numbers(2) FORMAT Chart SETTINGS chart_type = 'bar';
