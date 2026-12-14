-- The `svg` output of a heatmap of the `Chart` format.

SET chart_type = 'heatmap', chart_output = 'svg', chart_image_width = 240, chart_image_height = 140;

SELECT '-- two coordinates and a value: a tile for every pair, with a tooltip and the key of the colors';
SELECT number % 3 AS x, intDiv(number, 3) AS y, number AS value FROM numbers(6) FORMAT Chart;

SELECT '-- the density of the rows: the tiles are squares of about ten pixels';
SELECT cityHash64(number, 1) % 30 AS x, cityHash64(number, 2) % 20 AS y FROM numbers(12) FORMAT Chart;

SELECT '-- the number of the tiles along the horizontal axis is requested';
SELECT cityHash64(number, 1) % 30 AS x, cityHash64(number, 2) % 20 AS y FROM numbers(12) FORMAT Chart SETTINGS chart_grid_size = 6;

SELECT '-- two series: a tile with both of them is of a mix of their colors';
SELECT number AS x, number AS first, 2 - number AS second FROM numbers(3) FORMAT Chart SETTINGS chart_value = 'first, second', chart_title = 'Two values';

SELECT '-- a row for every category, over dates';
SELECT toDate('2026-02-01') + number % 3 AS day, ['a', 'b'][intDiv(number, 3) + 1] AS name, number AS value FROM numbers(6) FORMAT Chart;

SELECT '-- a stripe';
SELECT number % 4 AS x FROM numbers(10) FORMAT Chart;

SELECT '-- no data';
SELECT number AS x, number AS y FROM numbers(3) WHERE 0 FORMAT Chart;

SELECT '-- the text from the data is escaped';
SELECT number AS `<b>x</b>`, '<script>alert(1)</script>&"\'' AS `<i>name</i>`, 1 AS `</title><script>` FROM numbers(2) FORMAT Chart;
