-- Tags: no-parallel, no-fasttest, no-replicated-database
-- no-parallel: the failpoint changes the projections calculated by every query of the server.
-- no-fasttest: the fast test runs tests in parallel, and the failpoint needs the test to run alone.
-- no-replicated-database: the test checks the parts of a `ReplicatedMergeTree` table by name.

-- `CHECK TABLE` with `check_query_verify_projection_deleted_rows` finds projection parts which hold lightweight-deleted
-- rows, as older versions wrote them, and marks them broken. The failpoint calculates projections from all rows of a part,
-- ignoring its lightweight delete mask, to create such projection parts.

SET send_logs_level = 'fatal'; -- `CHECK TABLE` logs a warning for every part which fails it.
SET check_query_single_value_result = 0;
SET max_threads = 1;
SET mutations_sync = 2;
SET lightweight_deletes_sync = 2;

DROP TABLE IF EXISTS t_check_proj;

CREATE TABLE t_check_proj
(
    k UInt64,
    g UInt32,
    v UInt64,
    PROJECTION p_normal (SELECT k, v ORDER BY v),
    PROJECTION p_where (SELECT k, g, v WHERE g = 2 ORDER BY v),
    PROJECTION p_count (SELECT g, sum(v), count() GROUP BY g),
    PROJECTION p_no_count (SELECT g, max(v), uniqExact(k) GROUP BY g),
    PROJECTION p_keyless (SELECT count(), sum(v))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128,
    min_parts_to_merge_at_once = 1000; -- No background merges, which would rebuild the projections.

-- all_1_1_0: its projections are rebuilt by the lightweight delete without the mask.
INSERT INTO t_check_proj SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;

-- all_3_3_0: its projections are rebuilt correctly. The delete does not touch all_1_1_0, which keeps its projections.
INSERT INTO t_check_proj SELECT number, number % 4, number FROM numbers(1000, 1000);
DELETE FROM t_check_proj WHERE k >= 1000 AND k % 5 = 0;

-- all_5_5_0: no lightweight delete, so the check does not read it.
INSERT INTO t_check_proj SELECT number, number % 4, number FROM numbers(2000, 1000);

SELECT 'parts';
SELECT name, rows, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 't_check_proj' AND active ORDER BY name;

SELECT 'existing rows of the parts: all, matching the WHERE of p_where';
SELECT _part, count(), countIf(g = 2) FROM t_check_proj GROUP BY _part ORDER BY _part SETTINGS optimize_use_projections = 0;
SELECT 'rows of the projection parts: p_normal, p_where, p_count';
SELECT _part, count() FROM mergeTreeProjection(currentDatabase(), t_check_proj, p_normal) GROUP BY _part ORDER BY _part;
SELECT _part, count() FROM mergeTreeProjection(currentDatabase(), t_check_proj, p_where) GROUP BY _part ORDER BY _part;
SELECT _part, countMerge(`count()`) FROM mergeTreeProjection(currentDatabase(), t_check_proj, p_count) GROUP BY _part ORDER BY _part;

SELECT 'existing rows by group';
SELECT g, sum(v), count() FROM t_check_proj GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;

-- The check of p_normal, which existed before, fails the part with a message which includes a stack trace, so only the
-- result for the whole table is shown. The broken projection parts show that the new check runs even so.
SELECT 'check without the setting';
CHECK TABLE t_check_proj SETTINGS check_query_single_value_result = 1;
SELECT parent_name, name FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj' AND active AND is_broken ORDER BY parent_name, name;

SELECT 'check with the setting';
CHECK TABLE t_check_proj SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

SELECT 'broken projection parts';
SELECT parent_name, name, is_broken, exception_code FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj' AND active ORDER BY parent_name, name;

SELECT 'queries do not read the broken projection parts';
SELECT g, sum(v), count() FROM t_check_proj GROUP BY g ORDER BY g SETTINGS force_optimize_projection_name = 'p_count';

SELECT 'a merge counts the broken projection parts and rebuilds them';
OPTIMIZE TABLE t_check_proj FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT name, rows, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 't_check_proj' AND active ORDER BY name;
SELECT name, rows, is_broken FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj' AND active ORDER BY name;
SELECT g, sum(v), count() FROM t_check_proj GROUP BY g ORDER BY g SETTINGS force_optimize_projection_name = 'p_count';
CHECK TABLE t_check_proj SETTINGS check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj;

-- The messages of the check, for a table without the normal projection which the check that existed before reports with a stack trace.
SELECT 'messages';

DROP TABLE IF EXISTS t_check_proj_messages;

CREATE TABLE t_check_proj_messages
(
    k UInt64,
    g UInt32,
    v UInt64,
    PROJECTION p_where (SELECT k, g, v WHERE g = 2 ORDER BY v),
    PROJECTION p_count (SELECT g, sum(v), count() GROUP BY g),
    PROJECTION p_no_count (SELECT g, max(v), uniqExact(k) GROUP BY g),
    PROJECTION p_keyless (SELECT count(), sum(v))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;

INSERT INTO t_check_proj_messages SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_messages WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;

CHECK TABLE t_check_proj_messages SETTINGS check_query_verify_projection_deleted_rows = 1;

SELECT 'the part keeps failing the check until its projection parts are rebuilt';
CHECK TABLE t_check_proj_messages SETTINGS check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj_messages;

-- Aggregate projection parts with more groups than `check_query_verify_projection_max_aggregate_groups` are not verified. They are
-- reported in the message of the part, also when the part fails the check for its other projections.
SELECT 'limit of groups';

DROP TABLE IF EXISTS t_check_proj_groups;

CREATE TABLE t_check_proj_groups
(
    k UInt64,
    g UInt32,
    v UInt64,
    PROJECTION p_where (SELECT k, g, v WHERE g = 2 ORDER BY v),
    PROJECTION p_count (SELECT g, sum(v), count() GROUP BY g),
    PROJECTION p_no_count (SELECT g, max(v), uniqExact(k) GROUP BY g),
    PROJECTION p_keyless (SELECT count(), sum(v))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;

INSERT INTO t_check_proj_groups SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_groups WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;

CHECK TABLE t_check_proj_groups SETTINGS check_query_verify_projection_deleted_rows = 1, check_query_verify_projection_max_aggregate_groups = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_groups' AND active ORDER BY name;

DROP TABLE t_check_proj_groups;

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

-- Floating-point aggregate results depend on the order in which the rows are added up, which differs between the projection part
-- and the check, so they never prove lightweight-deleted rows: a projection which differs only in them is not verified.
SELECT 'floating-point aggregates';

DROP TABLE IF EXISTS t_check_proj_float_healthy;
DROP TABLE IF EXISTS t_check_proj_float_stale;

-- A healthy projection whose sum rounds differently in the check: the sum of all rows rounds to the sum the projection part
-- stores, the sum of the existing rows does not. It is not verified, and not marked broken. Whether the sums round differently
-- depends on the randomized block sizes, so only the result of the check is shown.
CREATE TABLE t_check_proj_float_healthy (k UInt64, v Float64, PROJECTION p (SELECT sum(v)))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 2, min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_float_healthy VALUES (0, 0), (1, 0), (2, 1), (3, 1), (4, 1), (5, 1e16);
DELETE FROM t_check_proj_float_healthy WHERE k = 2;
CHECK TABLE t_check_proj_float_healthy SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_float_healthy' AND active;

-- Stale projections: with `count` the lightweight-deleted rows are certain, with only a floating-point sum they are not.
CREATE TABLE t_check_proj_float_stale
(
    k UInt64,
    g UInt32,
    f Float64,
    PROJECTION p_float (SELECT g, sum(f) GROUP BY g),
    PROJECTION p_float_count (SELECT g, sum(f), count() GROUP BY g)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;
INSERT INTO t_check_proj_float_stale SELECT number, number % 4, number / 7 FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_float_stale WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
CHECK TABLE t_check_proj_float_stale SETTINGS check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_float_stale' AND active ORDER BY name;

DROP TABLE t_check_proj_float_healthy;
DROP TABLE t_check_proj_float_stale;

-- The results which depend on the order of the rows are compared together with their keys: here the stale projection part and
-- the calculation from the existing rows have the same keys and the same averages, but in other groups.
SELECT 'results stay with their keys';

DROP TABLE IF EXISTS t_check_proj_swapped;
CREATE TABLE t_check_proj_swapped (k UInt8, g UInt8, v UInt8, PROJECTION p (SELECT g, avg(v) GROUP BY g))
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_swapped VALUES (0, 0, 1), (1, 0, 3), (2, 1, 2), (3, 1, 0);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_swapped WHERE k IN (1, 3);
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
CHECK TABLE t_check_proj_swapped SETTINGS check_query_verify_projection_deleted_rows = 1;
DROP TABLE t_check_proj_swapped;

-- The states of aggregate functions depend on the order of the rows too, so a healthy projection of states is not marked broken.
SELECT 'aggregate states';

DROP TABLE IF EXISTS t_check_proj_state;
CREATE TABLE t_check_proj_state (k UInt64, v Float64, PROJECTION p (SELECT sumState(v)))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 2, min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_state VALUES (0, 0), (1, 0), (2, 1), (3, 1), (4, 1), (5, 1e16);
DELETE FROM t_check_proj_state WHERE k = 2;
CHECK TABLE t_check_proj_state SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_state' AND active;
DROP TABLE t_check_proj_state;

-- `quantile` samples its input, so its result can differ for the same rows in another order, also for a `Date`.
SELECT 'sampling aggregate functions';

DROP TABLE IF EXISTS t_check_proj_quantile;
CREATE TABLE t_check_proj_quantile (k UInt64, d Date, PROJECTION p (SELECT quantile(d)))
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 32768, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_quantile SELECT number, toDate(20000 + intHash64(number + 8000000) % 2) FROM numbers(100000);
DELETE FROM t_check_proj_quantile WHERE k % 3 = 0;
CHECK TABLE t_check_proj_quantile SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_quantile' AND active;
DROP TABLE t_check_proj_quantile;

-- The exact aggregate functions are found also by a name in another case, by an alias, and with a combinator.
SELECT 'exact aggregate functions';

DROP TABLE IF EXISTS t_check_proj_exact;
CREATE TABLE t_check_proj_exact
(
    k UInt64,
    g UInt32,
    v UInt64,
    PROJECTION p_sum (SELECT g, SUM(v) GROUP BY g),
    PROJECTION p_count_if (SELECT g, countIf(v % 2 = 0) GROUP BY g),
    PROJECTION p_bool_and (SELECT g, bool_and(v > 0) GROUP BY g)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;
INSERT INTO t_check_proj_exact SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_exact WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
CHECK TABLE t_check_proj_exact SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_exact' AND active ORDER BY name;
DROP TABLE t_check_proj_exact;

-- The names of the parts of a `ReplicatedMergeTree` table depend on the block numbers it allocates, so they are not shown.
SELECT 'replicated';

DROP TABLE IF EXISTS t_check_proj_replicated;

CREATE TABLE t_check_proj_replicated
(
    k UInt64,
    g UInt32,
    v UInt64,
    PROJECTION p_where (SELECT k, g, v WHERE g = 2 ORDER BY v),
    PROJECTION p_count (SELECT g, sum(v), count() GROUP BY g),
    PROJECTION p_keyless (SELECT count(), sum(v))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_check_proj_replicated', '1') ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;

INSERT INTO t_check_proj_replicated SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_replicated WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;

CHECK TABLE t_check_proj_replicated SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, rows, is_broken FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_replicated' AND active ORDER BY name;
CHECK TABLE t_check_proj_replicated SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

SELECT 'materializing one projection rebuilds every broken projection part of the part';
ALTER TABLE t_check_proj_replicated MATERIALIZE PROJECTION p_where;
SELECT name, rows, is_broken FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_replicated' AND active ORDER BY name;
CHECK TABLE t_check_proj_replicated SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj_replicated;
