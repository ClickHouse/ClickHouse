-- Two things about the bars of the `Chart` format.
-- The chart of horizontal bars of both signs is as wide as its longest bar with its label:
-- the base line is moved to a whole character, and the width was counted without that.
-- A row without a value adds nothing to the chart: it starts neither a category nor a series.
-- The categories without a single bar were on the chart, and any number of them: the limit is on the bars.

SET chart_output = 'unicode', output_format_pretty_color = 0;

SELECT '-- bars of both signs in 30 characters: the label of the longest bar lost its last digit';
SELECT ['Europe, total', 'Asia, total', 'Africa, total'][number + 1] AS region, [-1234567, 2345678, 345678][number + 1] AS balance
FROM numbers(3) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- the same in 20, 25 and 60 characters';
SELECT ['Europe, total', 'Asia, total', 'Africa, total'][number + 1] AS region, [-1234567, 2345678, 345678][number + 1] AS balance
FROM numbers(3) FORMAT Chart SETTINGS chart_text_width = 20;
SELECT ['Europe, total', 'Asia, total', 'Africa, total'][number + 1] AS region, [-1234567, 2345678, 345678][number + 1] AS balance
FROM numbers(3) FORMAT Chart SETTINGS chart_text_width = 25;
SELECT ['Europe, total', 'Asia, total', 'Africa, total'][number + 1] AS region, [-1234567, 2345678, 345678][number + 1] AS balance
FROM numbers(3) FORMAT Chart SETTINGS chart_text_width = 60;

SELECT '-- small values of both signs in 20 characters: the label of the last bar was lost';
SELECT toString(number) AS c, toInt64(number) - 3 AS v FROM numbers(6) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- the same with the characters of ASCII only';
SELECT toString(number) AS c, toInt64(number) - 3 AS v FROM numbers(6) FORMAT Chart SETTINGS chart_text_width = 20, output_format_pretty_grid_charset = 'ASCII';

SELECT '-- a small positive value next to a large negative one';
SELECT ['a', 'b'][number + 1] AS c, [-1000000, 1][number + 1] AS v FROM numbers(2) FORMAT Chart SETTINGS chart_text_width = 20;
SELECT ['a', 'b'][number + 1] AS c, [-1000000, 1][number + 1] AS v FROM numbers(2) FORMAT Chart SETTINGS chart_text_width = 20, output_format_pretty_grid_charset = 'ASCII';

SELECT '-- the categories without a value are not on the chart';
SELECT toString(number) AS c, if(number % 3 = 0, number + 1, NULL) AS y FROM numbers(7) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- 100 000 of them';
SELECT toString(number) AS c, if(number = 0, 1, NULL) AS y FROM numbers(100000) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- a category with a value in one of two columns is there, and the one without any is not';
SELECT toString(number) AS c, if(number % 2 = 0, number + 1, NULL) AS a, if(number = 1, 5, NULL) AS b FROM numbers(4)
FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- the same for a line over categories';
SELECT toString(number) AS c, if(number % 3 = 0, number + 1, NULL) AS y FROM numbers(7)
FORMAT Chart SETTINGS chart_text_width = 30, chart_text_height = 6, chart_type = 'line';

SELECT '-- a series without a value is not in the legend';
SELECT number AS x, if(number % 2 = 0, 'even', 'odd') AS s, if(number % 2 = 0, number, NULL) AS y FROM numbers(6)
FORMAT Chart SETTINGS chart_text_width = 30, chart_text_height = 6;

SELECT '-- NaN and the infinity are not values either';
SELECT toString(number) AS c, [1, nan, inf, -inf, 2][number + 1] AS y FROM numbers(5) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- NULL is a category of its own';
SELECT if(number % 2 = 0, NULL, 'a') AS c, number AS y FROM numbers(4) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- no rows with values at all';
SELECT toString(number) AS c, CAST(NULL AS Nullable(Float64)) AS y FROM numbers(5) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- the bars whose sum cannot be drawn are counted by the limit of the bars: their categories would be on the chart';
SELECT toString(number % 10001) AS c, 9e299 AS y FROM numbers(20002) FORMAT Chart SETTINGS chart_text_width = 30; -- { clientError TOO_MANY_ROWS }

SELECT '-- a few of such bars: the categories are there without the bars';
SELECT toString(number % 3) AS c, if(number % 3 = 1, 9e299, 1) AS y FROM numbers(6) FORMAT Chart SETTINGS chart_text_width = 30;
