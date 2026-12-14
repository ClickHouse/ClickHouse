-- Verify that ALTER DELETE/UPDATE with DateTime comparisons works correctly
-- when session_timezone differs from server timezone. String literals in the
-- mutation predicate must be interpreted in the session timezone, not the
-- server default. The fix wraps them with toDateTime('...', '<tz>') at ALTER
-- time so the background mutation thread evaluates them consistently.
--
-- Covered predicate shapes: a plain comparison in either operand order, UPDATE SET,
-- a literal list on the right of IN / NOT IN / GLOBAL IN / nullIn / notNullIn
-- (whether written with parentheses or as an array, with or without NULL), a
-- table- or database-qualified column name, DateTime64, Nullable and
-- LowCardinality columns, and lightweight DELETE. Columns that declare their own
-- timezone are deliberately left alone, and a string an IN set rejects is not
-- converted, so the mutation is rejected as the identical SELECT is. A string the
-- set accepts is replaced by the value the set gives it, so a rewritten command no
-- longer holds the string.

SET session_timezone = 'America/Denver'; -- UTC-7 (far from typical UTC server default)
SET mutations_sync = 2;

-- DateTime (no explicit timezone)
DROP TABLE IF EXISTS test_mutation_tz SYNC;
CREATE TABLE test_mutation_tz (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz VALUES (1, '2000-01-01 01:02:03'), (2, '2000-01-01 04:05:06');
SELECT 'before delete', id, time FROM test_mutation_tz ORDER BY id;

ALTER TABLE test_mutation_tz DELETE WHERE time >= '2000-01-01 02:00:00';
SELECT 'after delete', id, time FROM test_mutation_tz ORDER BY id;

-- DateTime64 (no explicit timezone)
DROP TABLE IF EXISTS test_mutation_tz64 SYNC;
CREATE TABLE test_mutation_tz64 (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz64 VALUES (1, '2000-01-01 01:02:03.123'), (2, '2000-01-01 04:05:06.456');
SELECT 'before delete dt64', id, time FROM test_mutation_tz64 ORDER BY id;

ALTER TABLE test_mutation_tz64 DELETE WHERE time >= '2000-01-01 02:00:00';
SELECT 'after delete dt64', id, time FROM test_mutation_tz64 ORDER BY id;

-- ALTER UPDATE with DateTime comparison in WHERE
DROP TABLE IF EXISTS test_mutation_tz_upd SYNC;
CREATE TABLE test_mutation_tz_upd (id UInt32, time DateTime, val String) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz_upd VALUES (1, '2000-01-01 01:02:03', 'old'), (2, '2000-01-01 04:05:06', 'old');
ALTER TABLE test_mutation_tz_upd UPDATE val = 'new' WHERE time >= '2000-01-01 02:00:00';
SELECT 'after update', id, val FROM test_mutation_tz_upd ORDER BY id;

-- Nullable(DateTime) — the wrapper must be unwrapped before the timezone check
DROP TABLE IF EXISTS test_mutation_tz_nullable SYNC;
CREATE TABLE test_mutation_tz_nullable (id UInt32, time Nullable(DateTime)) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz_nullable VALUES (1, '2000-01-01 01:02:03'), (2, '2000-01-01 04:05:06');
SELECT 'before delete nullable', id, time FROM test_mutation_tz_nullable ORDER BY id;

ALTER TABLE test_mutation_tz_nullable DELETE WHERE time >= '2000-01-01 02:00:00';
SELECT 'after delete nullable', id, time FROM test_mutation_tz_nullable ORDER BY id;

-- LowCardinality(DateTime) — same unwrapping logic
SET allow_suspicious_low_cardinality_types = 1;
DROP TABLE IF EXISTS test_mutation_tz_lc SYNC;
CREATE TABLE test_mutation_tz_lc (id UInt32, time LowCardinality(DateTime)) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz_lc VALUES (1, '2000-01-01 01:02:03'), (2, '2000-01-01 04:05:06');
SELECT 'before delete lc', id, time FROM test_mutation_tz_lc ORDER BY id;

ALTER TABLE test_mutation_tz_lc DELETE WHERE time >= '2000-01-01 02:00:00';
SELECT 'after delete lc', id, time FROM test_mutation_tz_lc ORDER BY id;

-- Nullable(DateTime64) — unwrapping for DateTime64
DROP TABLE IF EXISTS test_mutation_tz64_nullable SYNC;
CREATE TABLE test_mutation_tz64_nullable (id UInt32, time Nullable(DateTime64(3))) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz64_nullable VALUES (1, '2000-01-01 01:02:03.123'), (2, '2000-01-01 04:05:06.456');
SELECT 'before delete nullable dt64', id, time FROM test_mutation_tz64_nullable ORDER BY id;

ALTER TABLE test_mutation_tz64_nullable DELETE WHERE time >= '2000-01-01 02:00:00';
SELECT 'after delete nullable dt64', id, time FROM test_mutation_tz64_nullable ORDER BY id;

-- ALTER UPDATE SET DateTime column to a string literal — the literal must be
-- interpreted in session timezone, not server timezone
DROP TABLE IF EXISTS test_mutation_tz_set SYNC;
CREATE TABLE test_mutation_tz_set (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz_set VALUES (1, '2000-01-01 00:00:00');
ALTER TABLE test_mutation_tz_set UPDATE time = '2000-01-01 07:00:00' WHERE id = 1;
-- Verify UPDATE SET used session timezone: insert the same literal and compare unix timestamps
INSERT INTO test_mutation_tz_set VALUES (2, '2000-01-01 07:00:00');
SELECT 'update set dt', id, toUnixTimestamp(time) FROM test_mutation_tz_set ORDER BY id;

-- Same for DateTime64
DROP TABLE IF EXISTS test_mutation_tz64_set SYNC;
CREATE TABLE test_mutation_tz64_set (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz64_set VALUES (1, '2000-01-01 00:00:00.000');
ALTER TABLE test_mutation_tz64_set UPDATE time = '2000-01-01 07:00:00.123' WHERE id = 1;
INSERT INTO test_mutation_tz64_set VALUES (2, '2000-01-01 07:00:00.123');
SELECT 'update set dt64', id, toUnixTimestamp(time) FROM test_mutation_tz64_set ORDER BY id;

-- DateTime with explicit timezone should NOT be rewritten (timezone is already determined)
DROP TABLE IF EXISTS test_mutation_tz_explicit SYNC;
CREATE TABLE test_mutation_tz_explicit (id UInt32, time DateTime('UTC')) ENGINE = MergeTree ORDER BY id;

INSERT INTO test_mutation_tz_explicit VALUES (1, '2000-01-01 01:02:03'), (2, '2000-01-01 04:05:06');
ALTER TABLE test_mutation_tz_explicit DELETE WHERE time >= '2000-01-01 02:00:00';
SELECT 'explicit tz', id, time FROM test_mutation_tz_explicit ORDER BY id;

DROP TABLE test_mutation_tz SYNC;
DROP TABLE test_mutation_tz64 SYNC;
DROP TABLE test_mutation_tz_upd SYNC;
DROP TABLE test_mutation_tz_nullable SYNC;
DROP TABLE test_mutation_tz_lc SYNC;
DROP TABLE test_mutation_tz64_nullable SYNC;
DROP TABLE test_mutation_tz_set SYNC;
DROP TABLE test_mutation_tz64_set SYNC;
DROP TABLE test_mutation_tz_explicit SYNC;

-- ===========================================================================
-- A literal list on the right of IN, and a qualified column name (issue #121991)
--
-- Fixture, per case: two rows holding the two absolute instants the literal
-- '2000-01-01 01:00:00' can denote -- id 1 reads it in the session timezone,
-- id 9 in UTC. Every assertion below therefore holds whatever timezone the
-- server runs in.
--
-- Oracle, per case: the mutation must affect exactly the rows the identical
-- SELECT matches, so 'selected' and the complement of 'survivors' agree.
-- ===========================================================================

SET session_timezone = 'America/Denver';
SET mutations_sync = 2;

-- IN with a single literal: the parser folds the list to one string literal.
DROP TABLE IF EXISTS mut_tz_in_one SYNC;
CREATE TABLE mut_tz_in_one (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_one VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in one selected', arraySort(groupArray(id)) FROM mut_tz_in_one WHERE time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_one DELETE WHERE time IN ('2000-01-01 01:00:00');
SELECT 'in one survivors', arraySort(groupArray(id)) FROM mut_tz_in_one;

-- IN with several literals: the parser folds the list to one tuple literal.
DROP TABLE IF EXISTS mut_tz_in_many SYNC;
CREATE TABLE mut_tz_in_many (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_many VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in many selected', arraySort(groupArray(id)) FROM mut_tz_in_many WHERE time IN ('2000-01-01 01:00:00', '2000-01-01 02:00:00');
ALTER TABLE mut_tz_in_many DELETE WHERE time IN ('2000-01-01 01:00:00', '2000-01-01 02:00:00');
SELECT 'in many survivors', arraySort(groupArray(id)) FROM mut_tz_in_many;

-- IN with an array literal.
DROP TABLE IF EXISTS mut_tz_in_array SYNC;
CREATE TABLE mut_tz_in_array (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_array VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in array selected', arraySort(groupArray(id)) FROM mut_tz_in_array WHERE time IN ['2000-01-01 01:00:00'];
ALTER TABLE mut_tz_in_array DELETE WHERE time IN ['2000-01-01 01:00:00'];
SELECT 'in array survivors', arraySort(groupArray(id)) FROM mut_tz_in_array;

-- NOT IN deletes the complement.
DROP TABLE IF EXISTS mut_tz_not_in SYNC;
CREATE TABLE mut_tz_not_in (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_not_in VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'not in selected', arraySort(groupArray(id)) FROM mut_tz_not_in WHERE time NOT IN ('2000-01-01 01:00:00', '2000-01-01 02:00:00');
ALTER TABLE mut_tz_not_in DELETE WHERE time NOT IN ('2000-01-01 01:00:00', '2000-01-01 02:00:00');
SELECT 'not in survivors', arraySort(groupArray(id)) FROM mut_tz_not_in;

-- nullIn is one of the IN operators too.
DROP TABLE IF EXISTS mut_tz_null_in SYNC;
CREATE TABLE mut_tz_null_in (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_null_in VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'null in selected', arraySort(groupArray(id)) FROM mut_tz_null_in WHERE nullIn(time, tuple('2000-01-01 01:00:00'));
ALTER TABLE mut_tz_null_in DELETE WHERE nullIn(time, tuple('2000-01-01 01:00:00'));
SELECT 'null in survivors', arraySort(groupArray(id)) FROM mut_tz_null_in;

-- The same predicate in an ALTER UPDATE.
DROP TABLE IF EXISTS mut_tz_in_update SYNC;
CREATE TABLE mut_tz_in_update (id UInt32, time DateTime, val String) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_update VALUES (1, toDateTime('2000-01-01 01:00:00'), 'old'), (9, toDateTime('2000-01-01 01:00:00', 'UTC'), 'old');
SELECT 'in update selected', arraySort(groupArray(id)) FROM mut_tz_in_update WHERE time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_update UPDATE val = 'new' WHERE time IN ('2000-01-01 01:00:00');
SELECT 'in update changed', arraySort(groupArray(id)) FROM mut_tz_in_update WHERE val = 'new';

-- A table-qualified column name, comparison and IN.
DROP TABLE IF EXISTS mut_tz_qual SYNC;
CREATE TABLE mut_tz_qual (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_qual VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'qualified selected', arraySort(groupArray(id)) FROM mut_tz_qual WHERE mut_tz_qual.time = '2000-01-01 01:00:00';
ALTER TABLE mut_tz_qual DELETE WHERE mut_tz_qual.time = '2000-01-01 01:00:00';
SELECT 'qualified survivors', arraySort(groupArray(id)) FROM mut_tz_qual;

DROP TABLE IF EXISTS mut_tz_qual_in SYNC;
CREATE TABLE mut_tz_qual_in (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_qual_in VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'qualified in selected', arraySort(groupArray(id)) FROM mut_tz_qual_in WHERE mut_tz_qual_in.time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_qual_in DELETE WHERE mut_tz_qual_in.time IN ('2000-01-01 01:00:00');
SELECT 'qualified in survivors', arraySort(groupArray(id)) FROM mut_tz_qual_in;

DROP TABLE IF EXISTS mut_tz_db_qual SYNC;
CREATE TABLE mut_tz_db_qual (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_db_qual VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'db qualified selected', arraySort(groupArray(id)) FROM mut_tz_db_qual WHERE {CLICKHOUSE_DATABASE:Identifier}.mut_tz_db_qual.time = '2000-01-01 01:00:00';
ALTER TABLE mut_tz_db_qual DELETE WHERE {CLICKHOUSE_DATABASE:Identifier}.mut_tz_db_qual.time = '2000-01-01 01:00:00';
SELECT 'db qualified survivors', arraySort(groupArray(id)) FROM mut_tz_db_qual;

-- DateTime64 takes the scale-aware conversion.
DROP TABLE IF EXISTS mut_tz_in_dt64 SYNC;
CREATE TABLE mut_tz_in_dt64 (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_dt64 VALUES (1, toDateTime64('2000-01-01 01:00:00', 3)), (9, toDateTime64('2000-01-01 01:00:00', 3, 'UTC'));
SELECT 'in dt64 selected', arraySort(groupArray(id)) FROM mut_tz_in_dt64 WHERE time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_dt64 DELETE WHERE time IN ('2000-01-01 01:00:00');
SELECT 'in dt64 survivors', arraySort(groupArray(id)) FROM mut_tz_in_dt64;

-- Lightweight DELETE reaches the same rewrite.
DROP TABLE IF EXISTS mut_tz_in_lightweight SYNC;
CREATE TABLE mut_tz_in_lightweight (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_lightweight VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'lightweight selected', arraySort(groupArray(id)) FROM mut_tz_in_lightweight WHERE time IN ('2000-01-01 01:00:00');
DELETE FROM mut_tz_in_lightweight WHERE time IN ('2000-01-01 01:00:00');
SELECT 'lightweight survivors', arraySort(groupArray(id)) FROM mut_tz_in_lightweight;

-- An empty list has no literal to rewrite: no error, and no row is affected.
DROP TABLE IF EXISTS mut_tz_in_empty SYNC;
CREATE TABLE mut_tz_in_empty (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_empty VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in empty selected', arraySort(groupArray(id)) FROM mut_tz_in_empty WHERE time IN [];
ALTER TABLE mut_tz_in_empty DELETE WHERE time IN [];
SELECT 'in empty survivors', arraySort(groupArray(id)) FROM mut_tz_in_empty;
SELECT 'in empty rewritten', countIf(command LIKE '%America/Denver%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_in_empty';

-- A column declaring its own timezone keeps it: the literal must not be rewritten.
DROP TABLE IF EXISTS mut_tz_in_explicit SYNC;
CREATE TABLE mut_tz_in_explicit (id UInt32, time DateTime('UTC')) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_explicit VALUES (1, '2000-01-01 01:00:00'), (9, '2000-01-01 02:00:00');
SELECT 'in explicit selected', arraySort(groupArray(id)) FROM mut_tz_in_explicit WHERE time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_explicit DELETE WHERE time IN ('2000-01-01 01:00:00');
SELECT 'in explicit survivors', arraySort(groupArray(id)) FROM mut_tz_in_explicit;
SELECT 'in explicit rewritten', countIf(command NOT LIKE '%2000-01-01 01:00:00%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_in_explicit';

-- A dotted name that resolves to a subcolumn keeps that subcolumn's own timezone.
-- Here the Tuple column is named after the table, so stripping that qualifier would
-- reach the zone-less top-level `time` and give the literal the session timezone.
DROP TABLE IF EXISTS mut_tz_sub SYNC;
CREATE TABLE mut_tz_sub (id UInt32, time DateTime, mut_tz_sub Tuple(time DateTime('UTC'))) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_sub VALUES (1, toDateTime('2000-01-01 01:00:00'), tuple(toDateTime('2000-01-01 01:00:00', 'UTC'))),
                             (9, toDateTime('2000-01-01 01:00:00', 'UTC'), tuple(toDateTime('2000-01-01 09:00:00', 'UTC')));
SELECT 'sub selected', arraySort(groupArray(id)) FROM mut_tz_sub WHERE mut_tz_sub.time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_sub DELETE WHERE mut_tz_sub.time IN ('2000-01-01 01:00:00');
SELECT 'sub survivors', arraySort(groupArray(id)) FROM mut_tz_sub;

DROP TABLE IF EXISTS mut_tz_sub_qual SYNC;
CREATE TABLE mut_tz_sub_qual (id UInt32, time DateTime, x Tuple(time DateTime('UTC'))) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_sub_qual VALUES (1, toDateTime('2000-01-01 01:00:00'), tuple(toDateTime('2000-01-01 01:00:00', 'UTC'))),
                                  (9, toDateTime('2000-01-01 01:00:00', 'UTC'), tuple(toDateTime('2000-01-01 09:00:00', 'UTC')));
SELECT 'sub qual selected', arraySort(groupArray(id)) FROM mut_tz_sub_qual WHERE mut_tz_sub_qual.x.time = '2000-01-01 01:00:00';
ALTER TABLE mut_tz_sub_qual DELETE WHERE mut_tz_sub_qual.x.time IN ('2000-01-01 01:00:00');
SELECT 'sub qual survivors', arraySort(groupArray(id)) FROM mut_tz_sub_qual;

SELECT 'sub rewritten', countIf(command NOT LIKE '%2000-01-01 01:00:00%') FROM system.mutations
    WHERE database = currentDatabase() AND table IN ('mut_tz_sub', 'mut_tz_sub_qual');

-- A list holding both a string and a number has no common element type, so each
-- string is converted on its own. 946688400 is '2000-01-01 01:00:00' UTC, the
-- instant id 9 holds, so the mutation must delete both rows.
DROP TABLE IF EXISTS mut_tz_in_mixed SYNC;
CREATE TABLE mut_tz_in_mixed (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_mixed VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in mixed selected', arraySort(groupArray(id)) FROM mut_tz_in_mixed WHERE time IN ('2000-01-01 01:00:00', 946688400);
ALTER TABLE mut_tz_in_mixed DELETE WHERE time IN ('2000-01-01 01:00:00', 946688400);
SELECT 'in mixed survivors', arraySort(groupArray(id)) FROM mut_tz_in_mixed;

-- A NULL beside the string makes the list mixed as well, in the parenthesized and the
-- array spelling alike. The two ALTERs reach disjoint pairs of rows, and NULL matches nothing.
DROP TABLE IF EXISTS mut_tz_in_null SYNC;
CREATE TABLE mut_tz_in_null (id UInt32, time Nullable(DateTime)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_null VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC')),
                                  (2, toDateTime('2000-01-01 02:00:00')), (8, toDateTime('2000-01-01 02:00:00', 'UTC')), (5, NULL);
SELECT 'in null tuple selected', arraySort(groupArray(id)) FROM mut_tz_in_null WHERE time IN ('2000-01-01 01:00:00', NULL);
SELECT 'in null array selected', arraySort(groupArray(id)) FROM mut_tz_in_null WHERE time IN ['2000-01-01 02:00:00', NULL];
ALTER TABLE mut_tz_in_null DELETE WHERE time IN ('2000-01-01 01:00:00', NULL);
ALTER TABLE mut_tz_in_null DELETE WHERE time IN ['2000-01-01 02:00:00', NULL];
SELECT 'in null survivors', arraySort(groupArray(id)) FROM mut_tz_in_null;

-- The other IN operators. Each ALTER reaches its own pair of rows: the id filter keeps
-- the negated ones from reaching the other pairs.
DROP TABLE IF EXISTS mut_tz_in_ops SYNC;
CREATE TABLE mut_tz_in_ops (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_ops VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC')),
                                 (2, toDateTime('2000-01-01 02:00:00')), (8, toDateTime('2000-01-01 02:00:00', 'UTC')),
                                 (3, toDateTime('2000-01-01 03:00:00')), (7, toDateTime('2000-01-01 03:00:00', 'UTC'));
SELECT 'global in selected', arraySort(groupArray(id)) FROM mut_tz_in_ops WHERE time GLOBAL IN ('2000-01-01 01:00:00');
SELECT 'global not in selected', arraySort(groupArray(id)) FROM mut_tz_in_ops WHERE id IN (2, 8) AND time GLOBAL NOT IN ('2000-01-01 02:00:00');
SELECT 'not null in selected', arraySort(groupArray(id)) FROM mut_tz_in_ops WHERE id IN (3, 7) AND notNullIn(time, '2000-01-01 03:00:00');
ALTER TABLE mut_tz_in_ops DELETE WHERE time GLOBAL IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_ops DELETE WHERE id IN (2, 8) AND time GLOBAL NOT IN ('2000-01-01 02:00:00');
ALTER TABLE mut_tz_in_ops DELETE WHERE id IN (3, 7) AND notNullIn(time, '2000-01-01 03:00:00');
SELECT 'in operators survivors', arraySort(groupArray(id)) FROM mut_tz_in_ops;

-- A string the IN set rejects is not converted, so the ALTER fails as the SELECT does
-- rather than taking the more lenient reading of a conversion function.
DROP TABLE IF EXISTS mut_tz_in_strict SYNC;
CREATE TABLE mut_tz_in_strict (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_strict VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT id FROM mut_tz_in_strict WHERE time IN ('2000-01-01T01:00:00Z'); -- { serverError TYPE_MISMATCH }
ALTER TABLE mut_tz_in_strict DELETE WHERE time IN ('2000-01-01T01:00:00Z'); -- { serverError TYPE_MISMATCH }
SELECT id FROM mut_tz_in_strict WHERE time IN ('2000-01-01 01:00', 946688400); -- { serverError CANNOT_PARSE_DATETIME }
ALTER TABLE mut_tz_in_strict DELETE WHERE time IN ('2000-01-01 01:00', 946688400); -- { serverError CANNOT_PARSE_DATETIME }
SELECT id FROM mut_tz_in_strict WHERE time IN tuple('2000-01-01T01:00:00Z'); -- { serverError TYPE_MISMATCH }
ALTER TABLE mut_tz_in_strict DELETE WHERE time IN tuple('2000-01-01T01:00:00Z'); -- { serverError TYPE_MISMATCH }
SELECT 'strict survivors', arraySort(groupArray(id)) FROM mut_tz_in_strict;

-- A numeric string is an epoch to the IN set and a date to CAST and toDateTime, so the
-- mutation must keep the set's reading: id 1 holds that epoch, id 9 the date.
DROP TABLE IF EXISTS mut_tz_in_numeric SYNC;
CREATE TABLE mut_tz_in_numeric (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_numeric VALUES (1, 20000101), (9, toDateTime('2000-01-01 00:00:00'));
SELECT 'in numeric selected', arraySort(groupArray(id)) FROM mut_tz_in_numeric WHERE time IN ('20000101');
ALTER TABLE mut_tz_in_numeric DELETE WHERE time IN ('20000101');
SELECT 'in numeric survivors', arraySort(groupArray(id)) FROM mut_tz_in_numeric;

DROP TABLE IF EXISTS mut_tz_in_numeric64 SYNC;
CREATE TABLE mut_tz_in_numeric64 (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_numeric64 VALUES (1, 20000101), (9, toDateTime64('2000-01-01 00:00:00', 3));
SELECT 'in numeric dt64 selected', arraySort(groupArray(id)) FROM mut_tz_in_numeric64 WHERE time IN ('20000101');
ALTER TABLE mut_tz_in_numeric64 DELETE WHERE time IN ('20000101');
SELECT 'in numeric dt64 survivors', arraySort(groupArray(id)) FROM mut_tz_in_numeric64;

-- The same in the explicit tuple spelling, which takes a separate path.
DROP TABLE IF EXISTS mut_tz_in_numeric_tuple SYNC;
CREATE TABLE mut_tz_in_numeric_tuple (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_numeric_tuple VALUES (1, 20000101), (9, toDateTime('2000-01-01 00:00:00'));
SELECT 'in numeric tuple selected', arraySort(groupArray(id)) FROM mut_tz_in_numeric_tuple WHERE time IN tuple('20000101');
ALTER TABLE mut_tz_in_numeric_tuple DELETE WHERE time IN tuple('20000101');
SELECT 'in numeric tuple survivors', arraySort(groupArray(id)) FROM mut_tz_in_numeric_tuple;

DROP TABLE IF EXISTS mut_tz_in_numeric64_tuple SYNC;
CREATE TABLE mut_tz_in_numeric64_tuple (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_numeric64_tuple VALUES (1, 20000101), (9, toDateTime64('2000-01-01 00:00:00', 3));
SELECT 'in numeric dt64 tuple selected', arraySort(groupArray(id)) FROM mut_tz_in_numeric64_tuple WHERE time IN tuple('20000101');
ALTER TABLE mut_tz_in_numeric64_tuple DELETE WHERE time IN tuple('20000101');
SELECT 'in numeric dt64 tuple survivors', arraySort(groupArray(id)) FROM mut_tz_in_numeric64_tuple;

-- A list holding a non-literal element is no constant set, so the numeric string keeps
-- the reading CAST gives it, the date that id 9 holds.
DROP TABLE IF EXISTS mut_tz_in_nonconst SYNC;
CREATE TABLE mut_tz_in_nonconst (id UInt32, time DateTime, other DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_nonconst VALUES (1, 20000101, 1), (9, toDateTime('2000-01-01 00:00:00'), 1);
SELECT 'in nonconst selected', arraySort(groupArray(id)) FROM mut_tz_in_nonconst WHERE time IN tuple('20000101', other);
ALTER TABLE mut_tz_in_nonconst DELETE WHERE time IN tuple('20000101', other);
SELECT 'in nonconst survivors', arraySort(groupArray(id)) FROM mut_tz_in_nonconst;

-- A DateTime64 instant in the second before 1970 has a negative fraction.
DROP TABLE IF EXISTS mut_tz_in_dt64_before_1970 SYNC;
CREATE TABLE mut_tz_in_dt64_before_1970 (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_dt64_before_1970 VALUES (1, toDateTime64('1969-12-31 16:59:59.500', 3)), (9, toDateTime64('1969-12-31 16:59:59.500', 3, 'UTC'));
SELECT 'in dt64 before 1970 selected', arraySort(groupArray(id)) FROM mut_tz_in_dt64_before_1970 WHERE time IN ('1969-12-31 16:59:59.500');
ALTER TABLE mut_tz_in_dt64_before_1970 DELETE WHERE time IN ('1969-12-31 16:59:59.500');
SELECT 'in dt64 before 1970 survivors', arraySort(groupArray(id)) FROM mut_tz_in_dt64_before_1970;

-- A DateTime64 list mixing a string and a number. 946688400 is the instant id 9 holds.
DROP TABLE IF EXISTS mut_tz_in_dt64_mixed SYNC;
CREATE TABLE mut_tz_in_dt64_mixed (id UInt32, time DateTime64(3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_dt64_mixed VALUES (1, toDateTime64('2000-01-01 01:00:00', 3)), (9, toDateTime64('2000-01-01 01:00:00', 3, 'UTC'));
SELECT 'in dt64 mixed selected', arraySort(groupArray(id)) FROM mut_tz_in_dt64_mixed WHERE time IN ('2000-01-01 01:00:00', 946688400);
ALTER TABLE mut_tz_in_dt64_mixed DELETE WHERE time IN ('2000-01-01 01:00:00', 946688400);
SELECT 'in dt64 mixed survivors', arraySort(groupArray(id)) FROM mut_tz_in_dt64_mixed;

-- ---------------------------------------------------------------------------
-- A lambda parameter shadowing a DateTime column
--
-- A lambda keeps its parameters as plain identifiers, so a name bound by one is
-- the array element and not the column of that name. The literal list of an IN
-- is therefore left alone for such a name, while the rewrite must still reach a
-- real column named in the same body and must resume after the lambda ends. The
-- comparison arm resolves names as it did before this change, which is what keeps
-- an unzoned DateTime element agreeing with the identical SELECT.
-- ---------------------------------------------------------------------------

-- The parameter shadows the column: the elements are strings, so the literal list
-- must not be converted to the column's timezone.
DROP TABLE IF EXISTS mut_tz_lambda_in SYNC;
CREATE TABLE mut_tz_lambda_in (id UInt32, time DateTime, arr Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_in VALUES (1, toDateTime('2000-01-01 01:00:00'), ['2000-01-01 01:00:00']),
                                    (9, toDateTime('2000-01-01 01:00:00', 'UTC'), ['2000-01-01 09:00:00']);
SELECT 'lambda shadow in selected', arraySort(groupArray(id)) FROM mut_tz_lambda_in
    WHERE arrayExists(time -> time IN ('2000-01-01 01:00:00'), arr);
ALTER TABLE mut_tz_lambda_in DELETE WHERE arrayExists(time -> time IN ('2000-01-01 01:00:00'), arr);
SELECT 'lambda shadow in survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_in;

SELECT 'lambda shadow rewritten', countIf(command NOT LIKE '%2000-01-01 01:00:00%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_lambda_in';

-- The same shadowed name written as an explicit tuple: that spelling resolves the name
-- as it did before this change, so an unzoned DateTime element is still converted.
DROP TABLE IF EXISTS mut_tz_lambda_tuple SYNC;
CREATE TABLE mut_tz_lambda_tuple (id UInt32, time DateTime, arr Array(DateTime)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_tuple VALUES (1, toDateTime('2000-01-01 01:00:00'), [toDateTime('2000-01-01 01:00:00')]),
                                       (9, toDateTime('2000-01-01 01:00:00', 'UTC'), [toDateTime('2000-01-01 01:00:00', 'UTC')]);
SELECT 'lambda tuple selected', arraySort(groupArray(id)) FROM mut_tz_lambda_tuple
    WHERE arrayExists(time -> time IN tuple('2000-01-01 01:00:00'), arr);
ALTER TABLE mut_tz_lambda_tuple DELETE WHERE arrayExists(time -> time IN tuple('2000-01-01 01:00:00'), arr);
SELECT 'lambda tuple survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_tuple;
SELECT 'lambda tuple rewritten', countIf(command LIKE '%America/Denver%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_lambda_tuple';

-- The parameter is bound to an unzoned DateTime element, whose own reading of a
-- bare literal is the server timezone, so the comparison must still be converted
-- or the mutation stops agreeing with the identical SELECT.
DROP TABLE IF EXISTS mut_tz_lambda_dt SYNC;
CREATE TABLE mut_tz_lambda_dt (id UInt32, time DateTime, arr Array(DateTime)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_dt VALUES (1, toDateTime('2000-01-01 01:00:00'), [toDateTime('2000-01-01 01:00:00')]),
                                    (9, toDateTime('2000-01-01 01:00:00', 'UTC'), [toDateTime('2000-01-01 01:00:00', 'UTC')]);
SELECT 'lambda datetime array selected', arraySort(groupArray(id)) FROM mut_tz_lambda_dt
    WHERE arrayExists(time -> time = '2000-01-01 01:00:00', arr);
ALTER TABLE mut_tz_lambda_dt DELETE WHERE arrayExists(time -> time = '2000-01-01 01:00:00', arr);
SELECT 'lambda datetime array survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_dt;
SELECT 'lambda datetime array rewritten', countIf(command LIKE '%America/Denver%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_lambda_dt';

-- A dotted name whose first part is the parameter is a field of that parameter, not the
-- table's subcolumn of the same spelling, so the string element keeps its own reading.
DROP TABLE IF EXISTS mut_tz_lambda_field SYNC;
CREATE TABLE mut_tz_lambda_field (id UInt32, x Tuple(time DateTime), arr Array(Tuple(time String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_field VALUES (1, tuple(toDateTime('2000-01-01 01:00:00')), [tuple('2000-01-01 01:00:00')]),
                                       (9, tuple(toDateTime('2000-01-01 01:00:00')), [tuple('2000-01-01 09:00:00')]);
SELECT 'lambda field selected', arraySort(groupArray(id)) FROM mut_tz_lambda_field
    WHERE arrayExists(x -> x.time = '2000-01-01 01:00:00', arr);
ALTER TABLE mut_tz_lambda_field DELETE WHERE arrayExists(x -> x.time = '2000-01-01 01:00:00', arr);
SELECT 'lambda field survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_field;
SELECT 'lambda field rewritten', countIf(command LIKE '%America/Denver%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_lambda_field';

-- The parameter is x, so the `time` in the same body is the column and its literal
-- list must still be rewritten: a guard that skipped lambda bodies outright would
-- trade one set of wrong rows for another.
DROP TABLE IF EXISTS mut_tz_lambda_column SYNC;
CREATE TABLE mut_tz_lambda_column (id UInt32, time DateTime, arr Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_column VALUES (1, toDateTime('2000-01-01 01:00:00'), ['k']),
                                        (9, toDateTime('2000-01-01 01:00:00', 'UTC'), ['k']);
SELECT 'lambda column selected', arraySort(groupArray(id)) FROM mut_tz_lambda_column
    WHERE arrayExists(x -> x = 'k' AND time IN ('2000-01-01 01:00:00'), arr);
ALTER TABLE mut_tz_lambda_column DELETE WHERE arrayExists(x -> x = 'k' AND time IN ('2000-01-01 01:00:00'), arr);
SELECT 'lambda column survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_column;
SELECT 'lambda column rewritten', countIf(command NOT LIKE '%2000-01-01 01:00:00%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_lambda_column';

-- The bound name must stop binding when the lambda ends: the occurrence inside
-- it is left alone while the trailing top-level one is rewritten, so the stored
-- command keeps exactly one of the two strings.
DROP TABLE IF EXISTS mut_tz_lambda_pop SYNC;
CREATE TABLE mut_tz_lambda_pop (id UInt32, time DateTime, arr Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_pop VALUES (1, toDateTime('2000-01-01 01:00:00'), ['2000-01-01 01:00:00']),
                                     (9, toDateTime('2000-01-01 01:00:00', 'UTC'), ['2000-01-01 01:00:00']);
SELECT 'lambda scope pop selected', arraySort(groupArray(id)) FROM mut_tz_lambda_pop
    WHERE arrayExists(time -> time IN ('2000-01-01 01:00:00'), arr) AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_lambda_pop DELETE WHERE arrayExists(time -> time IN ('2000-01-01 01:00:00'), arr) AND time IN ('2000-01-01 01:00:00');
SELECT 'lambda scope pop survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_pop;
SELECT 'lambda scope pop strings kept', sum(countMatches(command, '2000-01-01 01:00:00')) FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_lambda_pop';

-- The same shadowing under notNullIn: the parameter is a string, so its tuple is left alone.
DROP TABLE IF EXISTS mut_tz_lambda_not_null_in SYNC;
CREATE TABLE mut_tz_lambda_not_null_in (id UInt32, time DateTime, arr Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_lambda_not_null_in VALUES (1, toDateTime('2000-01-01 01:00:00'), ['2000-01-01 01:00:00']),
                                             (9, toDateTime('2000-01-01 01:00:00', 'UTC'), ['other']);
SELECT 'lambda shadow not null in selected', arraySort(groupArray(id)) FROM mut_tz_lambda_not_null_in
    WHERE arrayExists(time -> notNullIn(time, tuple('2000-01-01 01:00:00')), arr);
ALTER TABLE mut_tz_lambda_not_null_in DELETE WHERE arrayExists(time -> notNullIn(time, tuple('2000-01-01 01:00:00')), arr);
SELECT 'lambda shadow not null in survivors', arraySort(groupArray(id)) FROM mut_tz_lambda_not_null_in;

-- An alias keeps naming what it names in the identical SELECT: the string an
-- element of the list is given, or, for an alias named like the column, its own
-- expression rather than the column.
DROP TABLE IF EXISTS mut_tz_in_alias SYNC;
CREATE TABLE mut_tz_in_alias (id UInt32, time DateTime, tag String) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias VALUES (1, toDateTime('2000-01-01 01:00:00'), 'xxxxxxxxxxxxxxxxxxx'), (9, toDateTime('2000-01-01 01:00:00'), 'x');
SELECT 'in alias selected', arraySort(groupArray(id)) FROM mut_tz_in_alias WHERE time IN ('2000-01-01 01:00:00' AS tag) AND length(tag) = 1;
ALTER TABLE mut_tz_in_alias DELETE WHERE time IN ('2000-01-01 01:00:00' AS tag) AND length(tag) = 1;
SELECT 'in alias tuple selected', arraySort(groupArray(id)) FROM mut_tz_in_alias WHERE time IN tuple('2000-01-01 01:00:00' AS tag) AND length(tag) = 1;
ALTER TABLE mut_tz_in_alias DELETE WHERE time IN tuple('2000-01-01 01:00:00' AS tag) AND length(tag) = 1;
SELECT 'in alias survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias;

DROP TABLE IF EXISTS mut_tz_in_alias_ref SYNC;
CREATE TABLE mut_tz_in_alias_ref (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_ref VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias ref selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_ref WHERE time IN tuple('2000-01-01 01:00:00' AS lit) AND length(lit) = 19;
ALTER TABLE mut_tz_in_alias_ref DELETE WHERE time IN tuple('2000-01-01 01:00:00' AS lit) AND length(lit) = 19;
SELECT 'in alias ref survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_ref;

DROP TABLE IF EXISTS mut_tz_in_alias_shadow SYNC;
CREATE TABLE mut_tz_in_alias_shadow (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_shadow VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias shadow selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_shadow
    WHERE length(('2000-01-01 01:00:00' AS time)) = 19 AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_shadow DELETE WHERE length(('2000-01-01 01:00:00' AS time)) = 19 AND time IN ('2000-01-01 01:00:00');
SELECT 'in alias shadow survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_shadow;

-- An alias inside a lambda or a subquery names nothing outside it, a lambda's own
-- alias names no expression, and an alias inside a lambda body shadows the column
-- only there.
DROP TABLE IF EXISTS mut_tz_in_alias_lambda SYNC;
CREATE TABLE mut_tz_in_alias_lambda (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_lambda VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias lambda selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda
    WHERE arrayExists(x -> length(('k' AS time)) = 1, ['x']) AND notEmpty(arrayMap((y -> y) AS time, [1])) AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_lambda DELETE
    WHERE arrayExists(x -> length(('k' AS time)) = 1, ['x']) AND notEmpty(arrayMap((y -> y) AS time, [1])) AND time IN ('2000-01-01 01:00:00');
SELECT 'in alias lambda survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda;

DROP TABLE IF EXISTS mut_tz_in_alias_subquery SYNC;
CREATE TABLE mut_tz_in_alias_subquery (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_subquery VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias subquery selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_subquery
    WHERE 1 IN (SELECT 1 AS time) AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_subquery DELETE WHERE 1 IN (SELECT 1 AS time) AND time IN ('2000-01-01 01:00:00');
SELECT 'in alias subquery survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_subquery;

DROP TABLE IF EXISTS mut_tz_in_alias_lambda_shadow SYNC;
CREATE TABLE mut_tz_in_alias_lambda_shadow (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_lambda_shadow VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias lambda shadow selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda_shadow
    WHERE arrayExists(x -> length(('2000-01-01 01:00:00' AS time)) = 19 AND time IN ('2000-01-01 01:00:00'), ['x']);
ALTER TABLE mut_tz_in_alias_lambda_shadow DELETE
    WHERE arrayExists(x -> length(('2000-01-01 01:00:00' AS time)) = 19 AND time IN ('2000-01-01 01:00:00'), ['x']);
SELECT 'in alias lambda shadow survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda_shadow;

-- An alias of the column itself does not hide the column.
DROP TABLE IF EXISTS mut_tz_in_alias_column SYNC;
CREATE TABLE mut_tz_in_alias_column (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_column VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias column selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_column WHERE (time AS time) IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_column DELETE WHERE (time AS time) IN ('2000-01-01 01:00:00');
SELECT 'in alias column survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_column;

-- An alias named like the column or like the first part of a qualified name keeps
-- master's rewrite, whatever it binds: here a `String` subcolumn and `String` tuples.
DROP TABLE IF EXISTS mut_tz_in_alias_subcolumn SYNC;
CREATE TABLE mut_tz_in_alias_subcolumn (id UInt32, time DateTime, x Tuple(time String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_subcolumn VALUES (1, toDateTime('2000-01-01 01:00:00'), tuple('2000-01-01 01:00:00')),
                                             (9, toDateTime('2000-01-01 01:00:00'), tuple('2000-01-01 02:00:00'));
SELECT 'in alias subcolumn selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_subcolumn
    WHERE length((x.time AS time)) = 19 AND time NOT IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_subcolumn DELETE WHERE length((x.time AS time)) = 19 AND time NOT IN ('2000-01-01 01:00:00');
SELECT 'in alias subcolumn survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_subcolumn;

DROP TABLE IF EXISTS mut_tz_in_alias_qualified SYNC;
CREATE TABLE mut_tz_in_alias_qualified (id UInt32, x Tuple(time DateTime)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_qualified VALUES (1, tuple(toDateTime('2000-01-01 01:00:00'))), (2, tuple(toDateTime('2000-01-01 01:00:00')));
SELECT 'in alias qualified selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_qualified
    WHERE notEmpty(toString(CAST(tuple('2000-01-01 01:00:00'), 'Tuple(time String)') AS x)) AND x.time NOT IN ('2000-01-01 01:00:00') AND id = 1;
ALTER TABLE mut_tz_in_alias_qualified DELETE
    WHERE notEmpty(toString(CAST(tuple('2000-01-01 01:00:00'), 'Tuple(time String)') AS x)) AND x.time NOT IN ('2000-01-01 01:00:00') AND id = 1;
SELECT 'in alias qualified equals selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_qualified
    WHERE notEmpty(toString(CAST(tuple('2000-01-01T01:00:00'), 'Tuple(time String)') AS x)) AND x.time = '2000-01-01 01:00:00' AND id = 2;
ALTER TABLE mut_tz_in_alias_qualified DELETE
    WHERE notEmpty(toString(CAST(tuple('2000-01-01T01:00:00'), 'Tuple(time String)') AS x)) AND x.time = '2000-01-01 01:00:00' AND id = 2;
SELECT 'in alias qualified survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_qualified;

DROP TABLE IF EXISTS mut_tz_in_alias_table SYNC;
CREATE TABLE mut_tz_in_alias_table (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_table VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias table selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_table
    WHERE notEmpty(toString(CAST(tuple('2000-01-01 01:00:00'), 'Tuple(time String)') AS mut_tz_in_alias_table))
        AND mut_tz_in_alias_table.time NOT IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_table DELETE
    WHERE notEmpty(toString(CAST(tuple('2000-01-01 01:00:00'), 'Tuple(time String)') AS mut_tz_in_alias_table))
        AND mut_tz_in_alias_table.time NOT IN ('2000-01-01 01:00:00');
SELECT 'in alias table survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_table;

-- An aliased list or string that nullIn, notNullIn or a qualified name is given stays as
-- written, so the set keeps reading the numeric string as the epoch that ids 1-3 hold.
DROP TABLE IF EXISTS mut_tz_in_alias_numeric SYNC;
CREATE TABLE mut_tz_in_alias_numeric (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_alias_numeric VALUES (1, 20000101), (9, toDateTime('2000-01-01 00:00:00')),
                                           (2, 20000101), (8, toDateTime('2000-01-01 00:00:00')),
                                           (3, 20000101), (7, toDateTime('2000-01-01 00:00:00'));
SELECT 'in alias not null in selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_numeric
    WHERE id IN (1, 9) AND notNullIn(time, tuple('20000101') AS st) AND length(st.1) = 8;
SELECT 'in alias null in selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_numeric
    WHERE id IN (2, 8) AND nullIn(time, tuple('20000101' AS lit)) AND length(lit) = 8;
SELECT 'in alias qualified numeric selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_numeric
    WHERE id IN (3, 7) AND mut_tz_in_alias_numeric.time IN tuple('20000101' AS lit) AND length(lit) = 8;
ALTER TABLE mut_tz_in_alias_numeric DELETE WHERE id IN (1, 9) AND notNullIn(time, tuple('20000101') AS st) AND length(st.1) = 8;
ALTER TABLE mut_tz_in_alias_numeric DELETE WHERE id IN (2, 8) AND nullIn(time, tuple('20000101' AS lit)) AND length(lit) = 8;
ALTER TABLE mut_tz_in_alias_numeric DELETE
    WHERE id IN (3, 7) AND mut_tz_in_alias_numeric.time IN tuple('20000101' AS lit) AND length(lit) = 8;
SELECT 'in alias numeric survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_numeric;

-- One case under a second session timezone, so that the file stays discriminating
-- even for a server whose own timezone is America/Denver.
SET session_timezone = 'Asia/Tokyo';

DROP TABLE IF EXISTS mut_tz_in_tokyo SYNC;
CREATE TABLE mut_tz_in_tokyo (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_tokyo VALUES (1, toDateTime('2000-01-01 01:00:00', 'America/Denver')),
                                   (5, toDateTime('2000-01-01 01:00:00')),
                                   (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'tokyo selected', arraySort(groupArray(id)) FROM mut_tz_in_tokyo WHERE time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_tokyo DELETE WHERE time IN ('2000-01-01 01:00:00');
SELECT 'tokyo survivors', arraySort(groupArray(id)) FROM mut_tz_in_tokyo;

-- The heterogeneous list under that second session timezone too: the string
-- names the Tokyo reading and 946688400 the UTC one, so this pair stays
-- discriminating whatever timezone the server runs in.
DROP TABLE IF EXISTS mut_tz_in_tokyo_mixed SYNC;
CREATE TABLE mut_tz_in_tokyo_mixed (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_tokyo_mixed VALUES (1, toDateTime('2000-01-01 01:00:00', 'America/Denver')),
                                         (5, toDateTime('2000-01-01 01:00:00')),
                                         (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'tokyo mixed selected', arraySort(groupArray(id)) FROM mut_tz_in_tokyo_mixed WHERE time IN ('2000-01-01 01:00:00', 946688400);
ALTER TABLE mut_tz_in_tokyo_mixed DELETE WHERE time IN ('2000-01-01 01:00:00', 946688400);
SELECT 'tokyo mixed survivors', arraySort(groupArray(id)) FROM mut_tz_in_tokyo_mixed;

DROP TABLE mut_tz_in_one SYNC;
DROP TABLE mut_tz_in_many SYNC;
DROP TABLE mut_tz_in_array SYNC;
DROP TABLE mut_tz_not_in SYNC;
DROP TABLE mut_tz_null_in SYNC;
DROP TABLE mut_tz_in_update SYNC;
DROP TABLE mut_tz_qual SYNC;
DROP TABLE mut_tz_qual_in SYNC;
DROP TABLE mut_tz_db_qual SYNC;
DROP TABLE mut_tz_in_dt64 SYNC;
DROP TABLE mut_tz_in_lightweight SYNC;
DROP TABLE mut_tz_in_empty SYNC;
DROP TABLE mut_tz_in_explicit SYNC;
DROP TABLE mut_tz_sub SYNC;
DROP TABLE mut_tz_sub_qual SYNC;
DROP TABLE mut_tz_in_mixed SYNC;
DROP TABLE mut_tz_in_null SYNC;
DROP TABLE mut_tz_in_ops SYNC;
DROP TABLE mut_tz_in_strict SYNC;
DROP TABLE mut_tz_in_numeric SYNC;
DROP TABLE mut_tz_in_numeric64 SYNC;
DROP TABLE mut_tz_in_numeric_tuple SYNC;
DROP TABLE mut_tz_in_numeric64_tuple SYNC;
DROP TABLE mut_tz_in_nonconst SYNC;
DROP TABLE mut_tz_in_dt64_before_1970 SYNC;
DROP TABLE mut_tz_in_dt64_mixed SYNC;
DROP TABLE mut_tz_lambda_in SYNC;
DROP TABLE mut_tz_lambda_tuple SYNC;
DROP TABLE mut_tz_lambda_dt SYNC;
DROP TABLE mut_tz_lambda_field SYNC;
DROP TABLE mut_tz_lambda_column SYNC;
DROP TABLE mut_tz_lambda_pop SYNC;
DROP TABLE mut_tz_lambda_not_null_in SYNC;
DROP TABLE mut_tz_in_alias SYNC;
DROP TABLE mut_tz_in_alias_ref SYNC;
DROP TABLE mut_tz_in_alias_shadow SYNC;
DROP TABLE mut_tz_in_alias_lambda SYNC;
DROP TABLE mut_tz_in_alias_subquery SYNC;
DROP TABLE mut_tz_in_alias_lambda_shadow SYNC;
DROP TABLE mut_tz_in_alias_column SYNC;
DROP TABLE mut_tz_in_alias_subcolumn SYNC;
DROP TABLE mut_tz_in_alias_qualified SYNC;
DROP TABLE mut_tz_in_alias_table SYNC;
DROP TABLE mut_tz_in_alias_numeric SYNC;
DROP TABLE mut_tz_in_tokyo SYNC;
DROP TABLE mut_tz_in_tokyo_mixed SYNC;
