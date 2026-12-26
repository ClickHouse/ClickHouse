-- A lambda parameter or an alias in an ALTER DELETE predicate under a
-- session_timezone that differs from the server's (issue #121991).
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
INSERT INTO mut_tz_in_alias_lambda VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC')),
                                          (2, toDateTime('2000-01-01 01:00:00')), (8, toDateTime('2000-01-01 01:00:00', 'UTC'));
SELECT 'in alias lambda body selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda
    WHERE id IN (1, 9) AND arrayExists(x -> length(('k' AS time)) = 1, ['x']) AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_lambda DELETE
    WHERE id IN (1, 9) AND arrayExists(x -> length(('k' AS time)) = 1, ['x']) AND time IN ('2000-01-01 01:00:00');
SELECT 'in alias lambda selected', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda
    WHERE id IN (2, 8) AND notEmpty(arrayMap((y -> y) AS time, [1])) AND time IN ('2000-01-01 01:00:00');
ALTER TABLE mut_tz_in_alias_lambda DELETE
    WHERE id IN (2, 8) AND notEmpty(arrayMap((y -> y) AS time, [1])) AND time IN ('2000-01-01 01:00:00');
SELECT 'in alias lambda survivors', arraySort(groupArray(id)) FROM mut_tz_in_alias_lambda;
SELECT 'in alias lambda rewritten', countIf(command NOT LIKE '%2000-01-01 01:00:00%') FROM system.mutations
    WHERE database = currentDatabase() AND table = 'mut_tz_in_alias_lambda';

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
