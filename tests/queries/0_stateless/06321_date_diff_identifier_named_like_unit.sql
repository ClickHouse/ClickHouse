-- An identifier named like an interval kind (`second`, `d`, ...) as the first argument of `dateDiff` was formatted
-- unquoted, and the parser read it back as the unit: the formatted query meant another unit or did not parse at all.

-- The alias is the unit, not the interval kind `second` (a debug build also checks the formatting of each query).
WITH 'day' AS second SELECT dateDiff("second", toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-02 00:00:00', 'UTC'));
WITH 'day' AS d SELECT timestampDiff(`d`, toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-02 00:00:00', 'UTC'));
-- A bare interval kind is still the unit.
SELECT dateDiff(second, toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-02 00:00:00', 'UTC'));

-- A view stores the formatted query and parses it back on ATTACH.
CREATE VIEW v_date_diff AS
WITH 'day' AS second SELECT dateDiff("second", toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-02 00:00:00', 'UTC'));
DETACH VIEW v_date_diff;
ATTACH TABLE v_date_diff;
SELECT * FROM v_date_diff;
DROP VIEW v_date_diff;

-- A bare interval kind that is not followed by a comma starts an ordinary expression, such as a column of the table `d`.
SELECT date_add(d.a, INTERVAL 1 DAY), dateAdd(day, 1, d.a) FROM (SELECT toDateTime('2026-01-01 00:00:00', 'UTC') AS a) AS d;
WITH tuple('hour') AS d, 'minute' AS s
SELECT dateDiff(d.1, toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-02 00:00:00', 'UTC')),
    dateDiff(s || '', toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-02 00:00:00', 'UTC'));

SELECT q, formatQuery(q) AS formatted, formatQuery(formatted) = formatted AS parses_back
FROM
(
    SELECT arrayJoin([
        'SELECT dateDiff("second", a, b)',
        'SELECT DATE_DIFF(`D`, a, b)',
        'SELECT dateDiff(("m"), a, b)',
        'SELECT dateDiff("s", a)',
        'SELECT dateDiff("s" AS x, a, b)',
        'SELECT dateDiff("second" + 1, a, b)',
        'SELECT dateDiff("second".x, a, b)',
        'SELECT dateDiff(second, a, b)',
        'SELECT dateDiff(d.x, a, b) FROM t AS d',
        'SELECT dateAdd(d.x, 1) FROM t AS d']) AS q
);

-- Every interval kind as an identifier in every form of the first argument parses back to the same query.
WITH
    ['nanosecond', 'nanoseconds', 'sql_tsi_nanosecond', 'ns', 'microsecond', 'microseconds', 'sql_tsi_microsecond',
     'millisecond', 'milliseconds', 'sql_tsi_millisecond', 'ms', 'second', 'seconds', 'sql_tsi_second', 'ss', 's',
     'minute', 'minutes', 'sql_tsi_minute', 'mi', 'n', 'hour', 'hours', 'sql_tsi_hour', 'hh', 'h',
     'day', 'days', 'sql_tsi_day', 'dd', 'd', 'week', 'weeks', 'sql_tsi_week', 'wk', 'ww',
     'month', 'months', 'sql_tsi_month', 'mm', 'm', 'quarter', 'quarters', 'sql_tsi_quarter', 'qq', 'q',
     'year', 'years', 'sql_tsi_year', 'yyyy', 'yy'] AS units,
    ['"{}", a, b', '`{}`, a, b', '("{}"), a, b', '"{}", a', '"{}"', '"{}" AS x, a, b', '"{}" + 1, a, b', '"{}".x, a, b', '{}.x, a, b'] AS forms
SELECT count(), countIf(formatQueryOrNull(formatted) = formatted)
FROM
(
    SELECT formatQuery('SELECT dateDiff(' || replace(form, '{}', unit) || ')') AS formatted
    FROM (SELECT arrayJoin(units) AS unit) CROSS JOIN (SELECT arrayJoin(forms) AS form)
);
