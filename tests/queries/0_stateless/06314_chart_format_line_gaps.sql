-- A line of the `Chart` format is not drawn across a gap along X: where the distance between the adjacent points
-- is larger than the usual step of a regular series. A piece of a single point is a point.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 40, chart_text_height = 8;

SELECT '-- the days 8 to 11 are missing';
SELECT toDate('2026-01-01') + number AS day, number AS value FROM numbers(20) WHERE number NOT BETWEEN 8 AND 11 FORMAT Chart;

SELECT '-- a row without a value is a gap as well';
SELECT number AS x, if(number = 10, NULL, number) AS y FROM numbers(20) FORMAT Chart;

SELECT '-- the months are about at the same distance from each other, and a missing month is a gap';
SELECT addMonths(toDate('2025-01-01'), number) AS month, number AS value FROM numbers(24) WHERE number != 12 FORMAT Chart;

SET chart_output = 'svg', chart_image_width = 240, chart_image_height = 120;

SELECT '-- two gaps, and a single point between them';
SELECT number AS x, number % 3 AS y FROM numbers(8) WHERE number NOT IN (3, 5) FORMAT Chart;

SELECT '-- the distances are not about the same: there are no gaps';
SELECT [0, 1.3, 2.1, 4.6, 5.2, 7.9, 8.4, 11][number + 1] AS x, number AS y FROM numbers(8) FORMAT Chart;
