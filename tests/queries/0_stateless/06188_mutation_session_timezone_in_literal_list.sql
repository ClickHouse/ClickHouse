-- A literal list on the right of IN, and a qualified column name, in an ALTER
-- DELETE/UPDATE predicate under a session_timezone that differs from the server's
-- (issue #121991). A string the IN set accepts is replaced by the value the set
-- gives it, so a rewritten command no longer holds the string; a string the set
-- rejects is not converted, so the mutation is rejected as the identical SELECT is.
--
-- Fixture, per case: two rows holding the two absolute instants the literal
-- '2000-01-01 01:00:00' can denote -- id 1 reads it in the session timezone,
-- id 9 in UTC. Every assertion below therefore holds whatever timezone the
-- server runs in.
--
-- Oracle, per case: the mutation must affect exactly the rows the identical
-- SELECT matches, so 'selected' and the complement of 'survivors' agree.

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

-- A mutation of an Alias table runs on its target, whose name qualifies the column.
DROP TABLE IF EXISTS mut_tz_alias SYNC;
DROP TABLE IF EXISTS mut_tz_alias_target SYNC;
CREATE TABLE mut_tz_alias_target (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
CREATE TABLE mut_tz_alias ENGINE = Alias(mut_tz_alias_target);
INSERT INTO mut_tz_alias_target VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'alias table selected', arraySort(groupArray(id)) FROM mut_tz_alias_target WHERE mut_tz_alias_target.time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_alias DELETE WHERE mut_tz_alias_target.time IN ('2000-01-01 01:00:00');
SELECT 'alias table survivors', arraySort(groupArray(id)) FROM mut_tz_alias_target;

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

-- An ALIAS column is computed when the mutation runs, in the server timezone, so its
-- literal is left as written, to be read in that timezone too.
DROP TABLE IF EXISTS mut_tz_in_computed SYNC;
CREATE TABLE mut_tz_in_computed (id UInt32, s String, time DateTime ALIAS toDateTime(s)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_in_computed (id, s) SELECT number + 1, ['2000-01-01 01:00:00', '2000-06-01 01:00:00'][number % 2 + 1] FROM numbers(6);
SELECT 'in computed selected', arraySort(groupArray(id)) FROM mut_tz_in_computed WHERE time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_computed DELETE WHERE id IN (1, 2) AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_computed DELETE WHERE id IN (3, 4) AND mut_tz_in_computed.time = '2000-01-01 01:00:00';
ALTER TABLE mut_tz_in_computed DELETE WHERE id IN (5, 6) AND mut_tz_in_computed.time IN tuple('2000-01-01 01:00:00');
SELECT 'in computed survivors', arraySort(groupArray(id)) FROM mut_tz_in_computed;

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
DROP TABLE mut_tz_in_computed SYNC;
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
DROP TABLE mut_tz_in_tokyo SYNC;
DROP TABLE mut_tz_in_tokyo_mixed SYNC;
DROP TABLE mut_tz_alias SYNC;
DROP TABLE mut_tz_alias_target SYNC;
