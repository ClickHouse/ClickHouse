-- 2026-12-21 is Monday.

SELECT 'Monday to Friday';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'));
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2026-12-21'));
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2026-12-22'));
SELECT workdaysBetween(toDate('2026-12-25'), toDate('2026-12-26'));
SELECT workdaysBetween(toDate('2026-12-26'), toDate('2026-12-28'));
SELECT workdaysBetween(toDate('2026-12-26'), toDate('2026-12-29'));

SELECT 'Start after end';
SELECT workdaysBetween(toDate('2027-01-04'), toDate('2026-12-21'));

SELECT 'Holidays';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [toDate('2026-12-24'), toDate('2026-12-25'), toDate('2027-01-01')]);
SELECT 'on a weekend, repeated, unsorted, outside of the range';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [toDate('2027-01-01'), toDate('2026-12-26'), toDate('2026-12-24'), toDate('2026-12-24'), toDate('2026-12-25'), toDate('2027-01-04'), toDate('2026-12-18')]);
SELECT 'the start is a holiday, the end is a holiday';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2026-12-23'), [toDate('2026-12-21')]);
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2026-12-23'), [toDate('2026-12-23')]);
SELECT 'start after end';
SELECT workdaysBetween(toDate('2027-01-04'), toDate('2026-12-21'), [toDate('2026-12-24'), toDate('2026-12-25'), toDate('2027-01-01')]);
SELECT 'empty, Date32, from a subquery';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), []);
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [toDate32('2026-12-24')]);
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), (SELECT groupArray(toDate('2026-12-24') + number) FROM numbers(2)));
SELECT 'a constant from a subquery';
SELECT workdaysBetween(d, toDate('2027-01-04'), h, w) FROM (SELECT toDate('2026-12-21') + number AS d, [toDate('2026-12-24')] AS h, [6, 7] AS w FROM numbers(2)) ORDER BY d;

SELECT 'Weekend';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [5, 6]);
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [7]);
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], []);
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [1, 2, 3, 4, 5, 6, 7]);
SELECT 'a holiday on Sunday counts when Sunday is a workday';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [toDate('2026-12-27'), toDate('2026-12-25')], [5, 6]);

SELECT 'Types';
SELECT workdaysBetween(toDate32('2026-12-21'), toDateTime('2027-01-04 23:59:59', 'UTC'));
SELECT workdaysBetween(toDateTime64('2026-12-21 00:00:00.123', 3, 'UTC'), toDate('2027-01-04'));
SELECT toTypeName(workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04')));
SELECT workdaysBetween(toDate('2026-12-21'), CAST(NULL AS Nullable(Date)));
SELECT 'the date is taken in the time zone of the argument';
SELECT workdaysBetween(toDate('2026-12-21'), toDateTime('2026-12-21 23:00:00', 'UTC'));
SELECT workdaysBetween(toDate('2026-12-21'), toTimeZone(toDateTime('2026-12-21 23:00:00', 'UTC'), 'Asia/Tokyo'));
SELECT 'counting the end date too';
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2026-12-21') + INTERVAL 1 DAY);
SELECT workdaysBetween(toDateTime('2026-12-21 12:00:00', 'UTC'), toDateTime('2026-12-21 12:00:00', 'UTC') + INTERVAL 1 DAY);
SELECT workdaysBetween(toDateTime64('2026-12-21 12:00:00.123', 3, 'UTC'), toDateTime64('2026-12-21 12:00:00.123', 3, 'UTC') + INTERVAL 1 DAY);
SELECT 'before 1970';
SELECT workdaysBetween(toDate32('1900-01-01'), toDate32('1900-01-08'));
SELECT workdaysBetween(toDate32('1969-12-27'), toDate32('1970-01-03'), [toDate32('1970-01-01')]);

SELECT 'Non-constant dates';
SELECT number, workdaysBetween(toDate('2026-12-21') + number, toDate('2027-01-04'), [toDate('2026-12-25')]) FROM numbers(8) ORDER BY number;
SELECT number, workdaysBetween(toDate('2026-12-21'), toDate('2026-12-21') + number, [toDate('2026-12-25')]) FROM numbers(8) ORDER BY number;

SELECT 'Same as counting day by day';
WITH
    toDate32('1965-01-01') + toInt32(cityHash64(number, 1) % 5000) AS d1,
    toInt32(cityHash64(number, 2) % 200) AS length,
    d1 + length AS d2,
    (SELECT groupArray(toDate32('1965-01-01') + toInt32(cityHash64(number, 3) % 5200)) FROM numbers(300)) AS holidays,
    arrayMap(i -> d1 + i, range(length)) AS days
SELECT
    countIf(workdaysBetween(d1, d2) != arrayCount(d -> toDayOfWeek(d) <= 5, days)),
    countIf(workdaysBetween(d1, d2, holidays) != arrayCount(d -> toDayOfWeek(d) <= 5 AND NOT has(holidays, d), days)),
    countIf(workdaysBetween(d2, d1, holidays) != -arrayCount(d -> toDayOfWeek(d) <= 5 AND NOT has(holidays, d), days)),
    countIf(workdaysBetween(d1, d2, holidays, [1, 5]) != arrayCount(d -> toDayOfWeek(d) NOT IN (1, 5) AND NOT has(holidays, d), days))
FROM numbers(1000);

SELECT 'Errors';
SELECT workdaysBetween(toDate('2026-12-21')); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [], []); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT workdaysBetween('2026-12-21', toDate('2027-01-04')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT workdaysBetween(toDate('2026-12-21'), 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), toDate('2026-12-24')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), ['2026-12-24']); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], ['Sunday']); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [0]); -- { serverError BAD_ARGUMENTS }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [8]); -- { serverError BAD_ARGUMENTS }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [toDate('2026-12-24') + number]) FROM numbers(2); -- { serverError ILLEGAL_COLUMN }
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [number + 1]) FROM numbers(2); -- { serverError ILLEGAL_COLUMN }
