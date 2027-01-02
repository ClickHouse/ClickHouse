-- The comparison rewrites must not take a `Date` inside an `Array`, a `Tuple` or a `Map` constant for the time point
-- of a `DateTime` element: each query counts the rows where the condition holds, with and without the rewrites.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_array;
DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_map;

CREATE TABLE t_array (x Array(DateTime('UTC'))) ENGINE = Memory;
CREATE TABLE t_tuple (x Tuple(DateTime('UTC'))) ENGINE = Memory;
CREATE TABLE t_map (x Map(String, DateTime('UTC'))) ENGINE = Memory;

INSERT INTO t_array VALUES (['2024-01-01 00:00:00']);
INSERT INTO t_tuple VALUES (tuple('2024-01-01 00:00:00'));
INSERT INTO t_map VALUES (map('a', '2024-01-01 00:00:00'));

SELECT '-- Array';
SELECT count() FROM t_array WHERE NOT (NOT (x != [toDateTime('2024-01-01 00:00:00', 'UTC')]) OR x != [toDate('2024-01-01')]);
SELECT count() FROM t_array WHERE NOT (NOT (x != [toDate('2024-01-01')]) OR x != [toDateTime('2024-01-01 00:00:00', 'UTC')]);
SELECT count() FROM t_array WHERE NOT (NOT (x != [toDateTime('2024-01-01 00:00:00', 'UTC')]) OR x != [toDate32('2024-01-01')]);
SELECT count() FROM t_array WHERE x != [toDateTime('2024-01-01 00:00:00', 'UTC')] AND x = [toDate('2024-01-01')];
SELECT count() FROM t_array WHERE x = [toDate('2024-01-01')] AND x = [toDateTime('2024-01-01 00:00:00', 'UTC')];
SELECT count() FROM t_array WHERE x = [toDate('1970-01-01')] OR x = [toDateTime('2024-01-01 00:00:00', 'UTC')];
SELECT NOT (NOT (x != [toDateTime('2024-01-01 00:00:00', 'UTC')]) OR x != [toDate('2024-01-01')]) FROM t_array;
SELECT count() FROM t_array WHERE NOT (NOT (x != [toDateTime('2024-01-01 00:00:00', 'UTC')]) OR x != [toDate('2024-01-01')])
SETTINGS optimize_push_down_not = 0;

SELECT '-- Tuple';
SELECT count() FROM t_tuple WHERE NOT (NOT (x != tuple(toDateTime('2024-01-01 00:00:00', 'UTC'))) OR x != tuple(toDate('2024-01-01')));
SELECT count() FROM t_tuple WHERE NOT (NOT (x != tuple(toDate('2024-01-01'))) OR x != tuple(toDateTime('2024-01-01 00:00:00', 'UTC')));
SELECT count() FROM t_tuple WHERE x != tuple(toDateTime('2024-01-01 00:00:00', 'UTC')) AND x = tuple(toDate('2024-01-01'));

SELECT '-- Map';
SELECT count() FROM t_map WHERE NOT (NOT (x != map('a', toDateTime('2024-01-01 00:00:00', 'UTC'))) OR x != map('a', toDate('2024-01-01')));
SELECT count() FROM t_map WHERE NOT (NOT (x != map('a', toDate('2024-01-01'))) OR x != map('a', toDateTime('2024-01-01 00:00:00', 'UTC')));
SELECT NOT (NOT (x != map('a', toDateTime('2024-01-01 00:00:00', 'UTC'))) OR x != map('a', toDate('2024-01-01'))) FROM t_map;

DROP TABLE t_array;
DROP TABLE t_tuple;
DROP TABLE t_map;
