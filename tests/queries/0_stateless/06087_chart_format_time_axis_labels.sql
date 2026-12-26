-- The labels of a time axis of the `Chart` format:
-- - the date that begins at a tick is not lost if the label of that tick has no place: it is under the next tick;
-- - a tick at a whole second among the ticks at the fractions of a second is labelled with that second,
--   and not with the previous second and a fraction of a million millionths;
-- - an axis has at least two ticks if two labels have a place on it: one tick does not show the scale;
-- - a single time has a tick with that time;
-- - a label that is wider than the whole chart makes the chart wider, and is not cut.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_height = 6;

SELECT '-- minutes over midnight: the label of midnight has no place, and its date is under the next tick';
SELECT toDateTime('2024-12-31 23:50:00', 'UTC') + number * 60 AS t, number % 6 AS y FROM numbers(60) FORMAT Chart SETTINGS chart_text_width = 80;

SELECT '-- the same in an image: the date of midnight is under 00:10';
SELECT toDateTime('2024-12-31 23:50:00', 'UTC') + number * 600 AS t, number % 6 AS y FROM numbers(10)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 880, chart_image_height = 120;

SELECT '-- microseconds around a whole second';
SELECT toDateTime64('2023-11-14 22:13:20', 6, 'UTC') + toIntervalMicrosecond(toInt64(number) - 10) AS t, number AS y FROM numbers(21)
FORMAT Chart SETTINGS chart_text_width = 70;

SELECT '-- microseconds from midnight';
SELECT toDateTime64('2024-03-30 00:00:00', 6, 'UTC') + toIntervalMicrosecond(number) AS t, number AS y FROM numbers(11)
FORMAT Chart SETTINGS chart_text_width = 70;

SELECT '-- milliseconds over midnight: the date changes at the tick of midnight';
SELECT toDateTime64('2024-03-29 23:59:59.900', 3, 'UTC') + toIntervalMillisecond(number * 10) AS t, number AS y FROM numbers(21)
FORMAT Chart SETTINGS chart_text_width = 70;

SELECT '-- tenths of a second over a whole second before 1970';
SELECT toDateTime64('1969-12-31 23:59:59.500', 3, 'UTC') + toIntervalMillisecond(number * 100) AS t, number AS y FROM numbers(11)
FORMAT Chart SETTINGS chart_text_width = 70;

SELECT '-- nanoseconds of the first second of 1970: the ticks are not closer to each other than a nanosecond';
SELECT toDateTime64('1970-01-01 00:00:00.000000001', 9, 'UTC') + toIntervalNanosecond(number) AS t, number AS y FROM numbers(3)
FORMAT Chart SETTINGS chart_text_width = 70;

SELECT '-- 13 days: the ticks of weeks would be a single one';
SELECT toDate('2024-01-02') + number AS d, number % 5 AS y FROM numbers(13) FORMAT Chart SETTINGS chart_text_width = 80;

SELECT '-- 23 hours in 50 characters: the ticks of days would be a single one';
SELECT toDateTime('2024-03-30 12:30:00', 'UTC') + number * 1800 AS t, number % 5 AS y FROM numbers(46) FORMAT Chart SETTINGS chart_text_width = 50;

SELECT '-- 13 days as bars and as a heatmap';
SELECT toDate('2024-01-02') + number AS d, number % 5 AS y FROM numbers(13) FORMAT Chart SETTINGS chart_text_width = 80, chart_type = 'bar';
SELECT toDate('2024-01-02') + number AS d FROM numbers(13) FORMAT Chart SETTINGS chart_text_width = 80, chart_type = 'heatmap';

SELECT '-- 100 seconds in 40 characters';
SELECT toDateTime('2024-03-30 12:00:05', 'UTC') + number AS t, number AS y FROM numbers(100) FORMAT Chart SETTINGS chart_text_width = 40;

SELECT '-- one time';
SELECT toDateTime('2024-03-30 12:00:00', 'UTC') AS t, 1 AS y FORMAT Chart SETTINGS chart_text_width = 60, chart_type = 'bar';

SELECT '-- one time with a fraction of a second';
SELECT toDateTime64('2024-03-30 12:00:00.125', 3, 'UTC') AS t, 1 AS y FORMAT Chart SETTINGS chart_text_width = 60, chart_type = 'bar';

SELECT '-- two adjacent seconds';
SELECT toDateTime('2024-03-30 12:00:00', 'UTC') + number AS t, number AS y FROM numbers(2) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- two microseconds in an image of 100 pixels: the label is wider than the image, and the image gets wider';
SELECT toDateTime64('2023-11-14 22:13:20', 6, 'UTC') + toIntervalMicrosecond(number * 10) AS t, number AS y FROM numbers(2)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 100, chart_image_height = 100;
