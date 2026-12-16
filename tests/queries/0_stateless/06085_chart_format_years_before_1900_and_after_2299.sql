-- The dates and the times of the `Chart` format before 1900 and after 2299: the values of `Date32` and `DateTime64`
-- are from the year 0000 to the year 9999, and the labels of the axis and the descriptions of the points show them as they are.
-- The lookup table of a time zone is for the years from 1900 to 2299 only, and the format had these years as its limits.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 60, chart_text_height = 6;

SELECT '-- two days of the year 2500';
SELECT toDateTime64('2500-01-01 00:00:00', 0, 'UTC') + number * 86400 AS x, number AS y FROM numbers(2) FORMAT Chart;

SELECT '-- the same as an image: the descriptions of the points';
SELECT toDateTime64('2500-01-01 00:00:00', 0, 'UTC') + number * 86400 AS x, number AS y FROM numbers(2)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 300, chart_image_height = 150;

SELECT '-- a month of the year 1800';
SELECT toDate32('1800-05-06') + number AS x, number AS y FROM numbers(30) FORMAT Chart;

SELECT '-- three points over two centuries as an image';
SELECT toDate32('1800-05-06') + number * 40000 AS x, number AS y FROM numbers(3)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 300, chart_image_height = 150;

SELECT '-- nine thousand years';
SELECT toDate32('0001-01-01') + number * 365250 AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- all the dates of `Date32`';
SELECT arrayJoin([toDate32('0000-01-01'), toDate32('9999-12-31')]) AS x, 1 AS y FORMAT Chart SETTINGS chart_type = 'scatter';

SELECT '-- the first days: the ticks are on Mondays, and the Monday before the first day has none';
SELECT toDate32('0000-01-01') + number AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- the last days';
SELECT toDate32('9999-12-22') + number AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- the years across 1900, where the lookup table begins';
SELECT toDate32('1890-01-01') + number * 365 AS x, number AS y FROM numbers(21) FORMAT Chart;

SELECT '-- the years across 2300, where it ends';
SELECT toDate32('2290-01-01') + number * 365 AS x, number AS y FROM numbers(21) FORMAT Chart;

SELECT '-- the hours across the first midnight of 1900';
SELECT toDateTime64('1899-12-31 20:00:00', 0, 'Europe/Berlin') + number * 3600 AS x, number AS y FROM numbers(9) FORMAT Chart;

SELECT '-- the hours across the first midnight of 2300';
SELECT toDateTime64('2299-12-31 20:00:00', 0, 'Europe/Berlin') + number * 3600 AS x, number AS y FROM numbers(9) FORMAT Chart;

SELECT '-- Moscow in 1850, by its local mean time, which is 2:30:17 ahead of UTC: the ticks are at the round hours of that clock';
SELECT toDateTime64('1850-06-01 10:00:00', 0, 'Europe/Moscow') + number * 600 AS x, number AS y FROM numbers(19) FORMAT Chart;

SELECT '-- the fractions of a second in 2500';
SELECT toDateTime64('2500-01-01 00:00:00.000', 3, 'UTC') + toIntervalMillisecond(number * 100) AS x, number AS y FROM numbers(11) FORMAT Chart;

SELECT '-- bars of the days of 1800';
SELECT toDate32('1800-05-06') + number AS x, number + 1 AS y FROM numbers(5) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- a heatmap of the hours of a day of 2500';
SELECT toDateTime64('2500-01-01 00:00:00', 0, 'UTC') + number * 3600 AS x, number % 3 AS y FROM numbers(24)
FORMAT Chart SETTINGS chart_type = 'heatmap';
