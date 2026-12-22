-- The times of the `Chart` format are limited by the years from 0000 to 9999 by the clock of the time zone of the values,
-- not by the clock of UTC. The last second of the year 9999 in a time zone behind UTC is hours after the last second
-- of that year in UTC, and the first second of the year 0000 in a time zone ahead of UTC is before its first second in UTC.
-- The format had the limits in UTC and showed such a time as the limit: `15:59:59` in place of `23:59:59` in Los Angeles.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 60, chart_text_height = 6;

SELECT '-- the last second of the year 9999 in Los Angeles, as an image: the description of the point';
SELECT toDateTime64('9999-12-31 23:59:59', 0, 'America/Los_Angeles') AS x, 1 AS y
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 300, chart_image_height = 150;

SELECT '-- the last hours of that year: they are after its end in UTC';
SELECT toDateTime64('9999-12-31 14:00:00', 0, 'America/Los_Angeles') + number * 3600 AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- the same as bars';
SELECT toDateTime64('9999-12-31 14:00:00', 0, 'America/Los_Angeles') + number * 3600 AS x, number AS y FROM numbers(10)
FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- the same as a heatmap';
SELECT toDateTime64('9999-12-31 14:00:00', 0, 'America/Los_Angeles') + number * 3600 AS x FROM numbers(10)
FORMAT Chart SETTINGS chart_type = 'heatmap';

SELECT '-- the last days';
SELECT toDateTime64('9999-12-25 12:00:00', 0, 'America/Los_Angeles') + number * 43200 AS x, number AS y FROM numbers(14) FORMAT Chart;

SELECT '-- the last two seconds, with fractions';
SELECT toDateTime64('9999-12-31 23:59:58.000', 3, 'America/Los_Angeles') + toIntervalMillisecond(number * 250) AS x, number AS y
FROM numbers(8) FORMAT Chart;

SELECT '-- the first hours of the year 0000 in Tokyo: they are before its beginning in UTC';
SELECT fromUnixTimestamp64Second(toInt64(-62167219200 - 33539 + number * 3600), 'Asia/Tokyo') AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- three of them as an image: the descriptions of the points';
SELECT fromUnixTimestamp64Second(toInt64(-62167219200 - 33539 + number * 3600), 'Asia/Tokyo') AS x, number AS y FROM numbers(3)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 300, chart_image_height = 150;

SELECT '-- the first seconds';
SELECT fromUnixTimestamp64Second(toInt64(-62167219200 - 33539 + number), 'Asia/Tokyo') AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- the first days: the first Monday is January 3';
SELECT fromUnixTimestamp64Second(toInt64(-62167219200 - 33539 + number * 86400), 'Asia/Tokyo') AS x, number AS y FROM numbers(10) FORMAT Chart;

SELECT '-- the times after the last second of the year 9999 are shown as that second, the same as they are written as text';
SELECT toString(fromUnixTimestamp64Milli(toInt64(253402329599000 + 100500 * (number + 1)), 'America/Los_Angeles')) FROM numbers(2);
SELECT fromUnixTimestamp64Milli(toInt64(253402329599000 + 100500 * (number + 1)), 'America/Los_Angeles') AS x, number AS y FROM numbers(2)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 300, chart_image_height = 150;
