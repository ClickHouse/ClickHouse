-- The numbers and the times of the `Chart` format that are far from zero and close to each other:
-- a coordinate has about sixteen digits, and the calculations with a fixed tolerance took the last of them for a difference.
-- - The labels of an axis tell its ticks apart: they are written in full when a unit would make them the same.
-- - The tiles of a heatmap of the values at equal distances have the same number of the values.
-- And an axis of numbers has at least two ticks if two labels have a place on it, the same as an axis of time.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 60, chart_text_height = 6;

SELECT '-- large numbers close to each other: every label was 1.7e+12';
SELECT 1700000000000 + number * 10 AS x, number AS y FROM numbers(7) FORMAT Chart;

SELECT '-- the same on the vertical axis';
SELECT number AS x, 1700000000000 + number * 10 AS y FROM numbers(7) FORMAT Chart;

SELECT '-- the same on both axes of an image';
SELECT 1700000000000 + number * 10 AS x, 1700000000000 + number AS y FROM numbers(7)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 400, chart_image_height = 150;

SELECT '-- around 1e15 and around 1.7e18';
SELECT 1000000000000000 + number * 100 AS x, number AS y FROM numbers(7) FORMAT Chart;
SELECT 1700000000000000000 + number * 100000 AS x, number AS y FROM numbers(7) FORMAT Chart;

SELECT '-- a wide range of large numbers has the unit as before';
SELECT 1700000000000 + number * 100000000000 AS x, number AS y FROM numbers(7) FORMAT Chart;

SELECT '-- fractions of numbers around 1.7e9';
SELECT 1711756800 + number / 10 AS x, number AS y FROM numbers(11) FORMAT Chart;

SELECT '-- small numbers close to each other';
SELECT 0.5 + number / 100000000000 AS x, number AS y FROM numbers(7) FORMAT Chart;

SELECT '-- a heatmap of 150 numbers with a step of a thousandth around 1.7e9: every tile has two of them';
SELECT 1711756800 + number / 1000 AS t FROM numbers(150) FORMAT Chart SETTINGS chart_type = 'heatmap', chart_text_width = 80;

SELECT '-- a heatmap of 150 milliseconds';
SELECT toDateTime64('2024-03-30 00:00:00', 3, 'UTC') + toIntervalMillisecond(number) AS t FROM numbers(150)
FORMAT Chart SETTINGS chart_type = 'heatmap', chart_text_width = 80;

SELECT '-- a heatmap of 24 milliseconds as an image: the descriptions of the tiles';
SELECT toDateTime64('2024-03-30 00:00:00', 3, 'UTC') + toIntervalMillisecond(number) AS t FROM numbers(24)
FORMAT Chart SETTINGS chart_type = 'heatmap', chart_output = 'svg', chart_image_width = 200, chart_image_height = 100, chart_grid_size = 6;

SELECT '-- a heatmap of two coordinates with a step of 0.15 around 1.7e9';
SELECT 1711756800 + (number % 20) * 0.15 AS x, 1711756800 + intDiv(number, 20) * 0.15 AS y FROM numbers(200)
FORMAT Chart SETTINGS chart_type = 'heatmap', chart_text_width = 40, chart_text_height = 12;

SELECT '-- the numbers from 1.5 to 8.5 in 30 characters: there was a single tick, 5';
SELECT number + 1.5 AS x, number AS y FROM numbers(8) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- the same as bars and as a heatmap';
SELECT number + 1.5 AS x, number AS y FROM numbers(8) FORMAT Chart SETTINGS chart_text_width = 30, chart_type = 'bar';
SELECT number + 1.5 AS x FROM numbers(8) FORMAT Chart SETTINGS chart_text_width = 30, chart_type = 'heatmap';

SELECT '-- the numbers from 2.5 to 5.5 and from 15 to 34';
SELECT number + 2.5 AS x, number AS y FROM numbers(4) FORMAT Chart SETTINGS chart_text_width = 30;
SELECT number + 15 AS x, number AS y FROM numbers(20) FORMAT Chart SETTINGS chart_text_width = 30;
