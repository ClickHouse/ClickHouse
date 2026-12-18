-- `%e` with `formatdatetime_e_with_space_padding` together with a formatter of a variable width
-- (the name of the month or of the weekday): the space in front of a one-digit day was not written.

SET formatdatetime_e_with_space_padding = 1;

SELECT '-- %e and a formatter of a variable width';
SELECT format('[{}]', formatDateTime(toDate('2026-01-05'), '%e %M'));
SELECT format('[{}]', formatDateTime(toDate('2026-01-05'), '%M %e'));
SELECT format('[{}]', formatDateTime(toDate('2026-01-15'), '%e %M'));
SELECT format('[{}]', formatDateTime(toDateTime('2026-01-05 03:04:05', 'UTC'), '%W, %e %M %Y'));
SELECT format('[{}]', formatDateTime(toDateTime64('2026-01-05 03:04:05.678', 3, 'UTC'), '%e %W %T'));
SELECT format('[{}]', formatDateTime(toDate32('1925-02-03'), '%W %e'));
SELECT hex(formatDateTime(toDate('2026-01-05'), '%e %M'));

SELECT '-- not constant';
SELECT format('[{}]', formatDateTime(toDate('2026-01-07') + number, '%e %M')) FROM numbers(5);
SELECT format('[{}]', formatDateTime(toDateTime('2026-02-08 00:00:00', 'UTC') + number * 86400, '%W %e')) FROM numbers(4);

SELECT '-- the result does not depend on the other formatters';
SELECT count() FROM
(
    SELECT toDate('2026-01-01') + number AS d, formatDateTime(d, '%e%W') AS a, concat(formatDateTime(d, '%e'), formatDateTime(d, '%W')) AS b
    FROM numbers(100)
)
WHERE a != b;

SELECT '-- %e with only fixed-width formatters, and without the setting';
SELECT format('[{}]', formatDateTime(toDate('2026-01-05'), '%e/%m/%Y'));
SELECT format('[{}]', formatDateTime(toDate('2026-01-05'), '%e %M')) SETTINGS formatdatetime_e_with_space_padding = 0;
