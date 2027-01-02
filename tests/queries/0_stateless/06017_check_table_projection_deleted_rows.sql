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

-- The mark of a broken projection part is only in memory. The commands below give the projection parts of all_1_1_0 to a new
-- part without a change, so the new part has to keep the marks.
SELECT 'the mark is kept when the part is copied';

DROP TABLE IF EXISTS t_check_proj_copy;
DROP TABLE IF EXISTS t_check_proj_copy_to;

CREATE TABLE t_check_proj_copy
(
    k UInt64,
    g UInt32,
    v UInt64,
    INDEX idx g TYPE minmax,
    PROJECTION p_where (SELECT k, g, v WHERE g = 2 ORDER BY v),
    PROJECTION p_count (SELECT g, sum(v), count() GROUP BY g)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, lightweight_mutation_projection_mode = 'rebuild',
    index_granularity = 128, storage_policy = 'local_remote',
    min_parts_to_merge_at_once = 1000; -- No background merges, which would rebuild the projections.

CREATE TABLE t_check_proj_copy_to AS t_check_proj_copy;

INSERT INTO t_check_proj_copy SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM t_check_proj_copy WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
INSERT INTO t_check_proj_copy SELECT number, number % 4, number FROM numbers(1000, 1000);

CHECK TABLE t_check_proj_copy SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

SELECT 'a mutation which changes only the other part';
DELETE FROM t_check_proj_copy WHERE k = 1500;
SELECT parent_name, name, is_broken, exception_code FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_copy' AND active ORDER BY parent_name, name;
SELECT g, sum(v), count() FROM t_check_proj_copy GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;
SELECT g, sum(v), count() FROM t_check_proj_copy GROUP BY g ORDER BY g SETTINGS force_optimize_projection_name = 'p_count';

SELECT 'attach from another table';
ALTER TABLE t_check_proj_copy_to ATTACH PARTITION tuple() FROM t_check_proj_copy;
SELECT parent_name, name, is_broken, exception_code FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_copy_to' AND active ORDER BY parent_name, name;

SELECT 'move to another volume';
ALTER TABLE t_check_proj_copy MOVE PARTITION tuple() TO VOLUME 'remote';
SELECT parent_name, name, is_broken, exception_code FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_copy' AND active ORDER BY parent_name, name;

SELECT 'a mutation which only removes files';
ALTER TABLE t_check_proj_copy DROP INDEX idx;
SELECT parent_name, name, is_broken, exception_code FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_copy' AND active ORDER BY parent_name, name;
SELECT g, sum(v), count() FROM t_check_proj_copy GROUP BY g ORDER BY g SETTINGS force_optimize_projection_name = 'p_count';

SELECT 'a mutation which rebuilds the projections removes the mark';
ALTER TABLE t_check_proj_copy MATERIALIZE PROJECTION p_count;
SELECT parent_name, name, is_broken, exception_code FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_check_proj_copy' AND active ORDER BY parent_name, name;
SELECT g, sum(v), count() FROM t_check_proj_copy GROUP BY g ORDER BY g SETTINGS force_optimize_projection_name = 'p_count';
CHECK TABLE t_check_proj_copy SETTINGS check_query_single_value_result = 1, check_query_verify_projection_deleted_rows = 1;

DROP TABLE t_check_proj_copy;
DROP TABLE t_check_proj_copy_to;
