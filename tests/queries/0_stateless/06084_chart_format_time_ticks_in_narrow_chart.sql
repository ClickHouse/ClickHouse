-- A time axis of the `Chart` format has ticks, whatever the range of the times and the width of the chart are.
-- The ticks are at the round times of a step that is chosen by the width, and a range can have no round time
-- of that step inside: there is no start of a quarter between January 2 and March 31.
-- Then the ticks are of the next shorter step that has them, and no more of them than there is a place for.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_height = 6;

SELECT '-- three months of days in 30 characters: no start of a quarter inside, so the starts of the months';
SELECT toDate('2026-01-02') + number AS time, number AS value FROM numbers(89) FORMAT Chart SETTINGS chart_text_width = 30;

SELECT '-- the same in 20 characters';
SELECT toDate('2026-01-02') + number AS time, number AS value FROM numbers(89) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- and in 80 characters, where it was right before';
SELECT toDate('2026-01-02') + number AS time, number AS value FROM numbers(89) FORMAT Chart SETTINGS chart_text_width = 80;

SELECT '-- four weeks inside of a month: no start of a month';
SELECT toDate('2026-01-02') + number AS time, number AS value FROM numbers(28) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- ten months inside of a year: no start of a year';
SELECT toDate('2026-02-10') + number * 10 AS time, number AS value FROM numbers(30) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- eight years inside of a decade: no round decade';
SELECT toDate('2001-06-01') + number * 100 AS time, number AS value FROM numbers(30) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- forty minutes inside of an hour';
SELECT toDateTime('2026-01-02 03:04:05', 'UTC') + number * 100 AS time, number AS value FROM numbers(26) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- eleven hours inside of a day';
SELECT toDateTime('2026-01-02 03:04:05', 'UTC') + number * 1000 AS time, number AS value FROM numbers(41) FORMAT Chart SETTINGS chart_text_width = 20;

SELECT '-- three days of hours over the end of a month';
SELECT toDateTime('2026-01-30 13:00:00', 'UTC') + number * 3600 AS time, number AS value FROM numbers(70) FORMAT Chart SETTINGS chart_text_width = 24;

SELECT '-- seven seconds over midnight';
SELECT toDateTime('2026-01-31 23:59:57', 'UTC') + number AS time, number AS value FROM numbers(8) FORMAT Chart SETTINGS chart_text_width = 24;

SELECT '-- bars of three months, with a place for two labels: the first one and the last one, each with its label';
SELECT toDate('2026-01-01') + toIntervalMonth(number) AS time, number + 1 AS value FROM numbers(3)
FORMAT Chart SETTINGS chart_type = 'bar', chart_text_width = 20;

SELECT '-- bars of 89 days';
SELECT toDate('2026-01-02') + number AS time, number AS value FROM numbers(89) FORMAT Chart SETTINGS chart_type = 'bar', chart_text_width = 30;

SELECT '-- two points in an image of the smallest width: the label of the month is in the image';
SELECT toDate('2026-01-02') + number * 88 AS time, number AS value FROM numbers(2)
FORMAT Chart SETTINGS chart_output = 'svg', chart_type = 'scatter', chart_image_width = 100, chart_image_height = 120;
