-- Tags: no-replicated-database
-- no-replicated-database: the test shows the names of the parts in the messages of `CHECK TABLE`.

-- `CHECK TABLE` with `check_query_verify_projection_deleted_rows` does not verify the projections whose calculation cannot be
-- repeated with the same result, and reports them as not verified: the projection part keeps the result of one calculation.

SET send_logs_level = 'fatal'; -- `CHECK TABLE` logs a warning for every part which fails it.
SET check_query_single_value_result = 0;
SET max_threads = 1;
SET mutations_sync = 2;
SET lightweight_deletes_sync = 2;

-- A column with a nondeterministic default which the parts do not store is not compared, because every read calculates its
-- default again: in the projection parts written before the column was added, and in the ones written after it. Whether the
-- mutation which materializes a projection writes the column into the part depends on the randomized settings, so only the
-- result of the check is shown: a projection which uses the column is either verified or reported as not verified.
SELECT 'column with a nondeterministic default';

DROP TABLE IF EXISTS t_check_proj_default;

CREATE TABLE t_check_proj_default
(
    k UInt64,
    v UInt64,
    PROJECTION p (SELECT * ORDER BY v)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_check_proj_default VALUES (1, 11), (2, 22), (3, 33);
DELETE FROM t_check_proj_default WHERE k = 1;
ALTER TABLE t_check_proj_default ADD COLUMN w UInt64 DEFAULT rand64();
CHECK TABLE t_check_proj_default SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

ALTER TABLE t_check_proj_default ADD PROJECTION p_after (SELECT k, w ORDER BY w);
ALTER TABLE t_check_proj_default MATERIALIZE PROJECTION p_after;
CHECK TABLE t_check_proj_default SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

ALTER TABLE t_check_proj_default ADD PROJECTION p_after_count (SELECT w % 2, count() GROUP BY w % 2);
ALTER TABLE t_check_proj_default MATERIALIZE PROJECTION p_after_count;
CHECK TABLE t_check_proj_default SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj_default;

-- A projection with a nondeterministic query cannot be calculated again with the same result, so it is not verified.
SELECT 'projection with a nondeterministic query';

DROP TABLE IF EXISTS t_check_proj_rand;

CREATE TABLE t_check_proj_rand
(
    k UInt64,
    v UInt64,
    PROJECTION p (SELECT k, v WHERE rand64() % 2 = 0 ORDER BY v)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_check_proj_rand SELECT number, number FROM numbers(1000);
DELETE FROM t_check_proj_rand WHERE k = 0;
CHECK TABLE t_check_proj_rand SETTINGS check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj_rand;

-- A function can be nondeterministic depending on its arguments: here `arrayReduce` calls `groupArraySample`.
DROP TABLE IF EXISTS t_check_proj_array_reduce;
CREATE TABLE t_check_proj_array_reduce
(
    k UInt64,
    v UInt64,
    PROJECTION p (SELECT k, v WHERE arrayReduce('groupArraySample(1)', [k, k + 1])[1] % 2 = 0 ORDER BY v)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_array_reduce SELECT number, number FROM numbers(1000);
DELETE FROM t_check_proj_array_reduce WHERE k = 0;
CHECK TABLE t_check_proj_array_reduce SETTINGS check_query_verify_projection_deleted_rows = 1;
DROP TABLE t_check_proj_array_reduce;

-- A projection which reads another table is not verified either, because the table can change after the projection is built.
SELECT 'projection which reads another table';

DROP TABLE IF EXISTS t_check_proj_allowed;
DROP TABLE IF EXISTS t_check_proj_in;

CREATE TABLE t_check_proj_allowed (k UInt64) ENGINE = Memory;
INSERT INTO t_check_proj_allowed VALUES (1), (2);

CREATE TABLE t_check_proj_in
(
    k UInt64,
    v UInt64,
    PROJECTION p_subquery (SELECT k, v WHERE k IN (SELECT k FROM t_check_proj_allowed) ORDER BY v),
    PROJECTION p_table (SELECT k, v WHERE k IN t_check_proj_allowed ORDER BY v)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_check_proj_in VALUES (1, 11), (2, 22), (3, 33);
DELETE FROM t_check_proj_in WHERE k = 3;
TRUNCATE TABLE t_check_proj_allowed;
INSERT INTO t_check_proj_allowed VALUES (1);
CHECK TABLE t_check_proj_in SETTINGS check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj_in;
DROP TABLE t_check_proj_allowed;

-- The projections are calculated with the context of background operations, as a mutation calculates them, so the settings of
-- the session which runs the check do not change the result.
SELECT 'session settings';

DROP TABLE IF EXISTS t_check_proj_session;

CREATE TABLE t_check_proj_session
(
    k UInt64,
    v UInt64,
    s String,
    PROJECTION p (SELECT v WHERE toUnixTimestamp(s) = 1767225600 ORDER BY v)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';

-- A row for every 15 minutes from 14 hours before to 14 hours after the instant, so that exactly one row matches the `WHERE` of
-- the projection in any time zone. The lightweight delete rebuilds the projection in the time zone of the server, and the checks
-- below run in other time zones. The deleted row matches the `WHERE` in no time zone.
INSERT INTO t_check_proj_session SELECT number, number, toString(toDateTime(1767225600 + (number - 56) * 900, 'UTC') + 0) FROM numbers(113)
    UNION ALL SELECT 1000, 1000, '2000-01-01 00:00:00';
DELETE FROM t_check_proj_session WHERE k = 1000;
SELECT name, rows, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 't_check_proj_session' AND active;
SET session_timezone = 'UTC';
CHECK TABLE t_check_proj_session SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SET session_timezone = 'Europe/Berlin';
CHECK TABLE t_check_proj_session SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SET session_timezone = 'Asia/Tokyo';
CHECK TABLE t_check_proj_session SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SET session_timezone = '';
SELECT name, rows, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_session' AND active;

DROP TABLE t_check_proj_session;

-- The calculation from all rows evaluates the projection on the deleted rows too, where it can fail: here the deleted row
-- divides by zero. The projection is then compared only with the calculation from the existing rows, and it is correct.
SELECT 'calculation failing on deleted rows';

DROP TABLE IF EXISTS t_check_proj_deleted_fail;
CREATE TABLE t_check_proj_deleted_fail (k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_deleted_fail VALUES (1, 0), (2, 2), (3, 4);
DELETE FROM t_check_proj_deleted_fail WHERE k = 1;
ALTER TABLE t_check_proj_deleted_fail ADD PROJECTION p (SELECT sum(intDiv(100, v)));
ALTER TABLE t_check_proj_deleted_fail MATERIALIZE PROJECTION p;
CHECK TABLE t_check_proj_deleted_fail SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_deleted_fail' AND active;
DROP TABLE t_check_proj_deleted_fail;

-- A scalar subquery is replaced with its value in the description of the projection, which is built again from the definition
-- by a metadata-only `ALTER`, with the current value. The definition keeps the subquery, so the projection is not verified.
SELECT 'scalar subquery';

DROP TABLE IF EXISTS t_check_proj_scalar;
DROP TABLE IF EXISTS t_check_proj_scalar_allowed;
CREATE TABLE t_check_proj_scalar_allowed (k UInt64) ENGINE = Memory;
INSERT INTO t_check_proj_scalar_allowed VALUES (1);
CREATE TABLE t_check_proj_scalar
(
    k UInt64,
    v UInt64,
    PROJECTION p (SELECT k, v WHERE k = (SELECT max(k) FROM t_check_proj_scalar_allowed) ORDER BY v)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_scalar VALUES (1, 11), (2, 22), (3, 33);
DELETE FROM t_check_proj_scalar WHERE k = 3;
TRUNCATE TABLE t_check_proj_scalar_allowed;
INSERT INTO t_check_proj_scalar_allowed VALUES (2);
ALTER TABLE t_check_proj_scalar ADD COLUMN z UInt64;
CHECK TABLE t_check_proj_scalar SETTINGS check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_scalar' AND active;
DROP TABLE t_check_proj_scalar;
DROP TABLE t_check_proj_scalar_allowed;

-- A column which the part does not store is not read, because its default would be evaluated on the deleted rows too: here
-- the deleted row divides by zero. It is left out of the comparison anyway.
SELECT 'column whose default fails on deleted rows';

DROP TABLE IF EXISTS t_check_proj_default_fail;
CREATE TABLE t_check_proj_default_fail (k UInt64, v UInt64, PROJECTION p (SELECT * ORDER BY k))
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_default_fail VALUES (1, 0), (2, 2), (3, 4);
DELETE FROM t_check_proj_default_fail WHERE k = 1;
ALTER TABLE t_check_proj_default_fail ADD COLUMN w UInt64 DEFAULT intDiv(100, v);
CHECK TABLE t_check_proj_default_fail SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_default_fail' AND active;
DROP TABLE t_check_proj_default_fail;

-- A subcolumn of a column which the part does not store is left out of the comparison together with the column: here the
-- projection is sorted by `x.a`.
SELECT 'subcolumn of a column not stored in the part';

DROP TABLE IF EXISTS t_check_proj_subcolumn;
CREATE TABLE t_check_proj_subcolumn (k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_subcolumn VALUES (1, 11), (2, 22), (3, 33);
DELETE FROM t_check_proj_subcolumn WHERE k = 1;
ALTER TABLE t_check_proj_subcolumn ADD COLUMN x Tuple(a UInt64) DEFAULT tuple(toUInt64(7));
ALTER TABLE t_check_proj_subcolumn ADD PROJECTION p (SELECT k, x ORDER BY x.a);
ALTER TABLE t_check_proj_subcolumn MATERIALIZE PROJECTION p;
CHECK TABLE t_check_proj_subcolumn SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_subcolumn' AND active;
DROP TABLE t_check_proj_subcolumn;

-- A virtual column of the table which a projection selects is not stored in the part either: it is left out of the comparison.
SELECT 'virtual column';

DROP TABLE IF EXISTS t_check_proj_virtual;
CREATE TABLE t_check_proj_virtual (k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_virtual VALUES (1, 11), (2, 22), (3, 33);
DELETE FROM t_check_proj_virtual WHERE k = 1;
ALTER TABLE t_check_proj_virtual ADD PROJECTION p (SELECT k, v, _table ORDER BY v);
ALTER TABLE t_check_proj_virtual MATERIALIZE PROJECTION p;
CHECK TABLE t_check_proj_virtual SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_virtual' AND active;
DROP TABLE t_check_proj_virtual;
