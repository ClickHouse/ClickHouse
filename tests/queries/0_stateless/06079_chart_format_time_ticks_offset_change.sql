-- The ticks of a time axis of the `Chart` format around a change of the offset of the time zone.
-- They are at the times when the clock of the time zone shows a round time, in the order of the time itself:
-- the hour that is repeated when the clocks are set back has its ticks twice, and the hour that is skipped has none.
-- In Europe/Berlin the clocks were set back at 2026-10-25 03:00 (1792890000) and forward at 2026-03-29 02:00.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 70, chart_text_height = 8;

SELECT '-- ten minutes at noon of the day when the clocks were set back';
SELECT toDateTime('2026-10-25 12:00:00', 'Europe/Berlin') + number * 60 AS time, number AS value FROM numbers(11) FORMAT Chart;

SELECT '-- seconds of the same day';
SELECT toDateTime('2026-10-25 12:00:00', 'Europe/Berlin') + number AS time, number AS value FROM numbers(31) FORMAT Chart;

SELECT '-- from 01:30 to 03:30 over the repeated hour: three hours';
SELECT toDateTime(1792884600 + number * 600, 'Europe/Berlin') AS time, number AS value FROM numbers(19) FORMAT Chart;

SELECT '-- from 02:30 before the change to 03:30 after it';
SELECT toDateTime(1792888200 + number * 600, 'Europe/Berlin') AS time, number AS value FROM numbers(13) FORMAT Chart;

SELECT '-- half an hour inside the first pass of the repeated hour';
SELECT toDateTime(1792887000 + number * 60, 'Europe/Berlin') AS time, number AS value FROM numbers(31) FORMAT Chart;

SELECT '-- and inside the second pass';
SELECT toDateTime(1792890600 + number * 60, 'Europe/Berlin') AS time, number AS value FROM numbers(31) FORMAT Chart;

SELECT '-- the whole day of 25 hours';
SELECT toDateTime('2026-10-25 00:00:00', 'Europe/Berlin') + number * 1800 AS time, number AS value FROM numbers(51) FORMAT Chart;

SELECT '-- over the skipped hour: there is no 02:00 and no 02:30';
SELECT toDateTime('2026-03-29 01:00:00', 'Europe/Berlin') + number * 600 AS time, number AS value FROM numbers(13) FORMAT Chart;

SELECT '-- the whole day of 23 hours';
SELECT toDateTime('2026-03-29 00:00:00', 'Europe/Berlin') + number * 1800 AS time, number AS value FROM numbers(47) FORMAT Chart;

SELECT '-- a change of half an hour: the clocks of Lord Howe were set back from 02:00 to 01:30';
SELECT toDateTime('2026-04-05 01:00:00', 'Australia/Lord_Howe') + number * 600 AS time, number AS value FROM numbers(19) FORMAT Chart;

SELECT '-- an offset that is not a whole number of hours';
SELECT toDateTime('2026-06-01 10:00:00', 'Asia/Kathmandu') + number * 600 AS time, number AS value FROM numbers(37) FORMAT Chart;

SELECT '-- a time before 1970';
SELECT toDateTime64('1965-05-05 10:00:00', 0, 'Europe/Berlin') + number * 600 AS time, number AS value FROM numbers(13) FORMAT Chart;
