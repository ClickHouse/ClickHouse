-- A normal projection that does not store `_part_offset`, `_part_granule_offset`, `_block_number` or `_block_offset`
-- must not serve them: its rows are in another order (#120719, #121599).

-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order of the parts
SET force_primary_key_reverse_order = 0;
SET optimize_use_projections = 1;

DROP TABLE IF EXISTS t_proj_offset;
CREATE TABLE t_proj_offset
(
    key UInt64,
    val UInt64,
    PROJECTION p_val (SELECT key, val ORDER BY val) WITH SETTINGS (index_granularity = 1),
    PROJECTION p_sum (SELECT val, sum(key) GROUP BY val) WITH SETTINGS (index_granularity = 1)
)
ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO t_proj_offset SELECT number, 1000 - number FROM numbers(64);

SELECT _part_offset, _part_granule_offset FROM t_proj_offset WHERE key = 3 SETTINGS prefer_optimize_projection = 1;
SELECT sum(key) FROM t_proj_offset WHERE _part_offset = 3 SETTINGS prefer_optimize_projection = 1;
SELECT _part_offset FROM t_proj_offset WHERE key = 3 SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT _part_granule_offset FROM t_proj_offset WHERE key = 3 SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
-- the projection's part filtering must not prune by its own offsets either (a key set, so the exclusion search is used)
SELECT key FROM t_proj_offset WHERE val IN (997, 950) AND _part_offset = 3 SETTINGS optimize_use_projection_filtering = 1;
-- the same for an offset in `indexHint`, which the query does not read: in a normal projection, an aggregate projection and the part filtering
SELECT key FROM t_proj_offset WHERE val = 997 AND indexHint(_part_offset < 50) SETTINGS prefer_optimize_projection = 1;
SELECT val, sum(key) FROM t_proj_offset WHERE val = 997 AND indexHint(_part_offset < 50) GROUP BY val SETTINGS prefer_optimize_projection = 1;
DROP TABLE IF EXISTS t_proj_filter;
CREATE TABLE t_proj_filter (key UInt64, val UInt64, PROJECTION p_val (SELECT val ORDER BY val) WITH SETTINGS (index_granularity = 1))
ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, auto_statistics_types = '';
INSERT INTO t_proj_filter SELECT number, 1000 - number FROM numbers(64);
SELECT arraySort(groupArray(key)) FROM t_proj_filter WHERE val IN (997, 950) AND indexHint(_part_offset < 10) SETTINGS optimize_use_projection_filtering = 1;
-- the projection does filter the part of this table when no row matches
SELECT count() FROM (EXPLAIN projections = 1 SELECT key FROM t_proj_filter WHERE val = 5
    SETTINGS optimize_use_projection_filtering = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%used for part-level filtering%';

-- after a merge the projection wins on marks without any setting
DROP TABLE IF EXISTS t_proj_offset_merged;
CREATE TABLE t_proj_offset_merged
(
    x UInt64,
    payload UInt64,
    PROJECTION by_payload (SELECT x, payload ORDER BY payload)
)
ENGINE = MergeTree ORDER BY x
SETTINGS index_granularity = 1, merge_selector_algorithm = 'Manual';
INSERT INTO t_proj_offset_merged SELECT 2 * number, number FROM numbers(8);
INSERT INTO t_proj_offset_merged SELECT 2 * number + 1, number + 8 FROM numbers(8);
OPTIMIZE TABLE t_proj_offset_merged FINAL;
SELECT x, payload, _part_offset FROM t_proj_offset_merged WHERE _part_offset = 1 ORDER BY payload;

-- a projection that stores the parent offset still serves it
DROP TABLE IF EXISTS t_proj_offset_stored;
CREATE TABLE t_proj_offset_stored
(
    key UInt64,
    val UInt64,
    PROJECTION p_val (SELECT key, val, _part_offset ORDER BY val) WITH SETTINGS (index_granularity = 1)
)
ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO t_proj_offset_stored SELECT number, 1000 - number FROM numbers(64);
SELECT _part_offset FROM t_proj_offset_stored WHERE val = 997 SETTINGS force_optimize_projection = 1;
SELECT key FROM t_proj_offset_stored WHERE val = 997 AND indexHint(_part_offset < 50) SETTINGS prefer_optimize_projection = 1;

-- a table column hides the virtual column of the same name, also in a projection that does not store it
SET allow_reserved_column_names = 1;
DROP TABLE IF EXISTS t_proj_reserved;
CREATE TABLE t_proj_reserved
(
    key UInt64,
    val UInt64,
    _part_offset UInt64,
    _distance Float32,
    _part LowCardinality(String),
    PROJECTION p_val (SELECT key, val ORDER BY val)
)
ENGINE = MergeTree ORDER BY key SETTINGS index_granularity = 1;
INSERT INTO t_proj_reserved VALUES (1, 20, 100, 0.5, 'x'), (2, 10, 200, 1.5, 'y');
SELECT _part_offset FROM t_proj_reserved WHERE val = 20 SETTINGS prefer_optimize_projection = 1;
SELECT _distance FROM t_proj_reserved WHERE val = 20 SETTINGS prefer_optimize_projection = 1;
SELECT key FROM t_proj_reserved WHERE val = 20 AND _part = 'x' SETTINGS optimize_use_projection_filtering = 1;
SELECT key FROM t_proj_reserved WHERE val = 20 AND indexHint(_part = 'x') SETTINGS prefer_optimize_projection = 1;

-- the row selection of a lightweight update reads `_block_number`, `_block_offset` (and `_part_offset` for v1 patches)
DROP TABLE IF EXISTS t_proj_lwu_v1;
DROP TABLE IF EXISTS t_proj_lwu_v2;
DROP TABLE IF EXISTS t_proj_lwu_rmt;
CREATE TABLE t_proj_lwu_v1 (k UInt64, v Int64, s String, PROJECTION p (SELECT * ORDER BY v))
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, index_granularity = 3,
         patch_parts_version = 'v1', lightweight_mutation_projection_mode = 'rebuild';
CREATE TABLE t_proj_lwu_v2 (k UInt64, v Int64, s String, PROJECTION p (SELECT * ORDER BY v))
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, index_granularity = 3,
         patch_parts_version = 'v2', lightweight_mutation_projection_mode = 'rebuild';
CREATE TABLE t_proj_lwu_rmt (k UInt64, v Int64, s String, PROJECTION p (SELECT * ORDER BY v))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_proj_lwu_rmt', '1') ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, index_granularity = 3,
         patch_parts_version = 'v2', lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_proj_lwu_v1 SELECT number, if(number % 2, 1, -1), 'old' FROM numbers(10);
INSERT INTO t_proj_lwu_v2 SELECT number, if(number % 2, 1, -1), 'old' FROM numbers(10);
INSERT INTO t_proj_lwu_rmt SELECT number, if(number % 2, 1, -1), 'old' FROM numbers(10);

-- each of these reads only one virtual the projection does not store
SELECT _block_number FROM t_proj_lwu_v2 WHERE v > 0 SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT _block_offset FROM t_proj_lwu_v2 WHERE v > 0 SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

UPDATE t_proj_lwu_v1 SET s = 'new' WHERE v > 0;
UPDATE t_proj_lwu_v2 SET s = 'new' WHERE v > 0;
UPDATE t_proj_lwu_rmt SET s = 'new' WHERE v > 0;
SELECT arraySort(groupArray(k)) FROM t_proj_lwu_v1 WHERE s = 'new';
SELECT arraySort(groupArray(k)) FROM t_proj_lwu_v2 WHERE s = 'new';
SELECT arraySort(groupArray(k)) FROM t_proj_lwu_rmt WHERE s = 'new';

DROP TABLE IF EXISTS t_proj_lwu_alter;
DROP TABLE IF EXISTS t_proj_lwu_delete;
CREATE TABLE t_proj_lwu_alter (k UInt64, v Int64, s String, PROJECTION p (SELECT * ORDER BY v))
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, index_granularity = 3,
         patch_parts_version = 'v2', lightweight_mutation_projection_mode = 'rebuild';
CREATE TABLE t_proj_lwu_delete (k UInt64, v Int64, s String, PROJECTION p (SELECT * ORDER BY v))
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, index_granularity = 3,
         patch_parts_version = 'v2', lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_proj_lwu_alter SELECT number, if(number % 2, 1, -1), 'old' FROM numbers(10);
ALTER TABLE t_proj_lwu_alter UPDATE s = 'new' WHERE v > 0 SETTINGS alter_update_mode = 'lightweight_force';
SELECT arraySort(groupArray(k)) FROM t_proj_lwu_alter WHERE s = 'new';

INSERT INTO t_proj_lwu_delete SELECT number, if(number % 2, 1, -1), 'old' FROM numbers(10);
DELETE FROM t_proj_lwu_delete WHERE v > 0 SETTINGS lightweight_delete_mode = 'lightweight_update_force';
SELECT arraySort(groupArray(k)) FROM t_proj_lwu_delete;

-- a lazy read over a join can read the projection parts by their own offsets, but the query must get the parent's
SET query_plan_optimize_lazy_materialization = 1, query_plan_lazy_materialization_for_join = 1,
    query_plan_max_limit_for_lazy_materialization = 1000, optimize_move_to_prewhere = 0, optimize_read_in_order = 0,
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_join_runtime_filters = 0,
    enable_parallel_replicas = 0;
DROP TABLE IF EXISTS t_proj_lazy;
DROP TABLE IF EXISTS t_proj_lazy_right;
CREATE TABLE t_proj_lazy (k UInt64, id String, payload String, PROJECTION p (SELECT * ORDER BY id))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_proj_lazy_right (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_proj_lazy SELECT number, concat('id', toString(number % 1000)), concat('payload', toString(number)) FROM numbers(10000);
OPTIMIZE TABLE t_proj_lazy FINAL;
INSERT INTO t_proj_lazy_right SELECT number FROM numbers(10000);
SELECT t.k, t.payload, t._part_offset FROM t_proj_lazy AS t JOIN t_proj_lazy_right AS r ON t.k = r.k
WHERE t.id IN ('id5', 'id7') ORDER BY t.k DESC LIMIT 2;
SELECT t.k, t.payload FROM t_proj_lazy AS t JOIN t_proj_lazy_right AS r ON t.k = r.k
WHERE t.id IN ('id5', 'id7') ORDER BY t.k DESC LIMIT 2 SETTINGS force_optimize_projection = 1;
SELECT countIf(explain ILIKE '%ReadFromMergeTree (p)%'), countIf(explain ILIKE '%LazilyReadFromMergeTree%')
FROM (EXPLAIN SELECT t.k, t.payload FROM t_proj_lazy AS t JOIN t_proj_lazy_right AS r ON t.k = r.k
      WHERE t.id IN ('id5', 'id7') ORDER BY t.k DESC LIMIT 2 SETTINGS force_optimize_projection = 1);

-- the same for EXPLAIN WHATIF
DROP TABLE IF EXISTS t_proj_whatif;
CREATE TABLE t_proj_whatif (k UInt64, id UInt64, payload String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_proj_whatif SELECT number, 10000 - number, concat('payload', toString(number)) FROM numbers(10000);
SELECT countIf(explain ILIKE '%LazilyReadFromMergeTree%')
FROM (EXPLAIN SELECT k, payload FROM t_proj_whatif WHERE id IN (5, 7) ORDER BY k LIMIT 2);
CREATE HYPOTHETICAL PROJECTION p_id ON t_proj_whatif (SELECT k, id, payload ORDER BY id);
SELECT extract(explain, 'status:\\s*(\\w+)')
FROM (EXPLAIN WHATIF SELECT k, payload FROM t_proj_whatif WHERE id IN (5, 7) ORDER BY k LIMIT 2)
WHERE match(explain, '^\\s*status:');
SELECT extract(explain, 'status:\\s*(\\w+)')
FROM (EXPLAIN WHATIF SELECT k, payload, _part_offset FROM t_proj_whatif WHERE id IN (5, 7) ORDER BY k LIMIT 2)
WHERE match(explain, '^\\s*status:');

DROP TABLE t_proj_offset;
DROP TABLE t_proj_filter;
DROP TABLE t_proj_offset_merged;
DROP TABLE t_proj_offset_stored;
DROP TABLE t_proj_reserved;
DROP TABLE t_proj_lazy;
DROP TABLE t_proj_lazy_right;
DROP TABLE t_proj_whatif;
DROP TABLE t_proj_lwu_v1;
DROP TABLE t_proj_lwu_v2;
DROP TABLE t_proj_lwu_rmt;
DROP TABLE t_proj_lwu_alter;
DROP TABLE t_proj_lwu_delete;
