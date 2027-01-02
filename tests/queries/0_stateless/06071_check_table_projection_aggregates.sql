-- Tags: no-parallel, no-fasttest, no-replicated-database, no-random-detach
-- no-parallel: the failpoint changes the projections calculated by every query of the server.
-- no-fasttest: the fast test runs tests in parallel, and the failpoint needs the test to run alone.
-- no-replicated-database: the test shows the names of the parts in the messages of `CHECK TABLE`.
-- no-random-detach: the failpoint changes the projections calculated when the parts are loaded on reattach

-- `CHECK TABLE` with `check_query_verify_projection_deleted_rows` finds lightweight-deleted rows in aggregate projections only
-- by the results which do not depend on the order of the rows. The failpoint calculates projections from all rows of a part,
-- ignoring its lightweight delete mask, to create such projection parts.

SET send_logs_level = 'fatal'; -- `CHECK TABLE` logs a warning for every part which fails it.
SET check_query_single_value_result = 0;
SET max_threads = 1;
SET mutations_sync = 2;
SET lightweight_deletes_sync = 2;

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

-- The states of the results which are not exact are compared without finalizing them, which can fail for a group: here the
-- deleted group has one sample, and `mannWhitneyUTest` requires both samples to be non empty.
SELECT 'aggregate functions which cannot finalize a group';

DROP TABLE IF EXISTS t_check_proj_finalize;
CREATE TABLE t_check_proj_finalize
(
    k UInt64,
    g UInt64,
    v Float64,
    sample UInt8,
    PROJECTION p (SELECT g, mannWhitneyUTest(v, sample) GROUP BY g)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_finalize VALUES (1, 0, 1, 0), (2, 0, 2, 1), (3, 1, 3, 0);
DELETE FROM t_check_proj_finalize WHERE k = 3;
CHECK TABLE t_check_proj_finalize SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_finalize' AND active;
DROP TABLE t_check_proj_finalize;

-- The limit of groups applies to the calculations too: the calculation from all rows has a group for every key of the deleted
-- rows. A calculation from all rows with more groups than the projection part may have shows that the projection part does
-- not hold the deleted rows, so it is compared only with the calculation from the existing rows.
SELECT 'limit of groups in the calculations';

DROP TABLE IF EXISTS t_check_proj_groups_calculation;
CREATE TABLE t_check_proj_groups_calculation (k UInt64, v UInt64, PROJECTION p (SELECT k, count() GROUP BY k))
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild';
INSERT INTO t_check_proj_groups_calculation SELECT number, number FROM numbers(100);
DELETE FROM t_check_proj_groups_calculation WHERE k != 0;
CHECK TABLE t_check_proj_groups_calculation
    SETTINGS check_query_verify_projection_deleted_rows = 1, check_query_verify_projection_max_aggregate_groups = 1;
SELECT name, rows, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_check_proj_groups_calculation' AND active;
DROP TABLE t_check_proj_groups_calculation;
