-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- `-x` maps the minimum of a signed integer type to itself. Read in order and aggregation in order use `-x` of the first
-- ascending sorting key column as a reversed key only when the primary index shows that no part holds the minimum.

DROP TABLE IF EXISTS t_negate_i64;
DROP TABLE IF EXISTS t_negate_i32;
DROP TABLE IF EXISTS t_negate_d64;
DROP TABLE IF EXISTS t_negate_i8;
DROP TABLE IF EXISTS t_negate_i128;
DROP TABLE IF EXISTS t_negate_desc;
DROP TABLE IF EXISTS t_negate_ab;
DROP TABLE IF EXISTS t_negate_proj;
DROP TABLE IF EXISTS t_negate_part;
DROP TABLE IF EXISTS t_negate_rows;
DROP TABLE IF EXISTS t_negate_vrow;
DROP TABLE IF EXISTS t_negate_hint;

CREATE TABLE t_negate_i64 (x Int64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_i64 VALUES (1), (2), (3), (9223372036854775807);

SELECT 'no minimum';
SELECT x FROM t_negate_i64 ORDER BY -x LIMIT 2 SETTINGS optimize_read_in_order = 1;
SELECT -x AS k, count() FROM t_negate_i64 GROUP BY k ORDER BY k SETTINGS optimize_aggregation_in_order = 1;
SELECT intDiv(-x, 3) AS k, count() FROM t_negate_i64 GROUP BY k ORDER BY k SETTINGS optimize_aggregation_in_order = 1;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_i64 ORDER BY -x LIMIT 2 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT -x AS k, count() FROM t_negate_i64 GROUP BY k SETTINGS optimize_aggregation_in_order = 1, enable_parallel_replicas = 0, optimize_injective_functions_in_group_by = 0) WHERE explain LIKE '%AggregatingInOrderTransform%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT intDiv(-x, 3) AS k, count() FROM t_negate_i64 GROUP BY k SETTINGS optimize_aggregation_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%AggregatingInOrderTransform%';

SELECT 'a part with the minimum';
INSERT INTO t_negate_i64 VALUES (-9223372036854775808);
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_i64 ORDER BY -x LIMIT 2 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
SELECT count() FROM (EXPLAIN PIPELINE SELECT -x AS k, count() FROM t_negate_i64 GROUP BY k SETTINGS optimize_aggregation_in_order = 1, enable_parallel_replicas = 0, optimize_injective_functions_in_group_by = 0) WHERE explain LIKE '%AggregatingInOrderTransform%';
SELECT count() FROM (EXPLAIN PIPELINE SELECT intDiv(-x, 3) AS k, count() FROM t_negate_i64 GROUP BY k SETTINGS optimize_aggregation_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%AggregatingInOrderTransform%';
OPTIMIZE TABLE t_negate_i64 FINAL;
SELECT x FROM t_negate_i64 ORDER BY -x SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_i64 ORDER BY -x DESC SETTINGS optimize_read_in_order = 1;
SELECT intDiv(-x, 2) AS k, count() FROM t_negate_i64 GROUP BY k ORDER BY k DESC LIMIT 1 SETTINGS optimize_aggregation_in_order = 1;
-- `intDiv` by a constant cannot wrap at the minimum (`intDiv(MIN, -1)` throws), so it is still read in order.
SELECT x FROM t_negate_i64 ORDER BY intDiv(x, -2) DESC LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_i64 ORDER BY intDiv(x, -2) SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';

SELECT 'other types';
CREATE TABLE t_negate_i32 (k Int32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_negate_i32 SELECT number FROM numbers(10);
CREATE TABLE t_negate_d64 (k Decimal64(0)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_negate_d64 SELECT number FROM numbers(10);
CREATE TABLE t_negate_i8 (x Int8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_i8 VALUES (-128), (1), (2);
CREATE TABLE t_negate_i128 (x Int128) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_i128 VALUES (-170141183460469231731687303715884105728), (1), (2);
SELECT k FROM t_negate_i32 ORDER BY -k LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT k FROM t_negate_d64 ORDER BY -k LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k FROM t_negate_i32 ORDER BY -k LIMIT 10 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k FROM t_negate_d64 ORDER BY -k LIMIT 10 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
SELECT x FROM t_negate_i8 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_i128 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;

SELECT 'descending key';
CREATE TABLE t_negate_desc (x Int64) ENGINE = MergeTree ORDER BY x DESC SETTINGS allow_experimental_reverse_key = 1;
INSERT INTO t_negate_desc VALUES (1), (2), (3);
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_desc ORDER BY -x LIMIT 2 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
INSERT INTO t_negate_desc VALUES (-9223372036854775808);
OPTIMIZE TABLE t_negate_desc FINAL;
SELECT x FROM t_negate_desc ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;

SELECT 'second key column';
CREATE TABLE t_negate_ab (a Int64, b Int64) ENGINE = MergeTree ORDER BY (a, b);
INSERT INTO t_negate_ab SELECT number % 3, number FROM numbers(10);
SELECT count() FROM (EXPLAIN actions = 1 SELECT a, b FROM t_negate_ab ORDER BY a DESC, -b LIMIT 3 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE trimRight(explain) ILIKE '%Prefix sort description: %a DESC';
SELECT a, b FROM t_negate_ab ORDER BY a DESC, -b LIMIT 3 SETTINGS optimize_read_in_order = 1;

SELECT 'projection';
CREATE TABLE t_negate_proj (x Int64, y Int64, PROJECTION p (SELECT * ORDER BY x)) ENGINE = MergeTree ORDER BY y;
INSERT INTO t_negate_proj SELECT number + 1, -number FROM numbers(100000);
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_proj WHERE x < 100 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_projection_filtering = 1) WHERE explain ILIKE '%ReadFromMergeTree (p)%' OR explain ILIKE '%Read type: In%Order%';
INSERT INTO t_negate_proj VALUES (-9223372036854775808, 1);
OPTIMIZE TABLE t_negate_proj FINAL;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_proj WHERE x < 100 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_projection_filtering = 1) WHERE explain ILIKE '%ReadFromMergeTree (p)%' OR explain ILIKE '%Read type: In%Order%';
SELECT x FROM t_negate_proj WHERE x < 100 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;

SELECT 'equal keys at both ends';
-- `intDiv(-x, 3)` maps the minimum and the maximum to the same key, at the two ends of the sorting key.
SELECT intDiv(-x, 3) AS k, count() FROM t_negate_i64 GROUP BY k ORDER BY k SETTINGS optimize_aggregation_in_order = 1;

SELECT 'minimum in an excluded partition';
CREATE TABLE t_negate_part (k UInt8, x Int64) ENGINE = MergeTree PARTITION BY k ORDER BY x;
INSERT INTO t_negate_part VALUES (1, 5), (1, 6), (2, -9223372036854775808), (2, 7);
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_part WHERE k = 1 ORDER BY -x SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: InReverseOrder%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_part WHERE k = 2 ORDER BY -x SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
SELECT x FROM t_negate_part WHERE k = 1 ORDER BY -x SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_part WHERE k = 2 ORDER BY -x SETTINGS optimize_read_in_order = 1;

SELECT 'row limit';
-- The check runs before the read order is known, so it must not apply `max_rows_to_read`, and it runs no index analysis of its own.
CREATE TABLE t_negate_rows (x Int64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192;
INSERT INTO t_negate_rows SELECT number FROM numbers(1000000);
OPTIMIZE TABLE t_negate_rows FINAL;
SELECT x FROM t_negate_rows ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, max_rows_to_read = 100000, max_threads = 1, enable_parallel_replicas = 0;
SELECT x FROM t_negate_rows WHERE x >= 0 ORDER BY -x LIMIT 1 FORMAT Null SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, log_comment = '06192_index_analysis_rounds';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['IndexAnalysisRounds'] FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '06192_index_analysis_rounds' AND type = 'QueryFinish';
-- The primary key condition excludes the minimum, so the read with it stays in reverse order (without the statistics, which
-- prune that part too). The other one is not read in order.
INSERT INTO t_negate_rows VALUES (-9223372036854775808);
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_rows WHERE x >= 0 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, use_statistics_for_part_pruning = 0) WHERE explain ILIKE '%Read type: InReverseOrder%';
SELECT x FROM t_negate_rows WHERE x >= 0 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_rows ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, max_rows_to_read = 100000, max_threads = 1, enable_parallel_replicas = 0; -- { serverError TOO_MANY_ROWS }
SELECT x FROM t_negate_rows ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;

SELECT 'minimum excluded by the filter';
-- The filter excludes the minimum, but the first granule of its part still starts at it. The read stays in order without
-- virtual rows, which are taken from the index.
CREATE TABLE t_negate_vrow (x Int64) ENGINE = MergeTree ORDER BY x;
SYSTEM STOP MERGES t_negate_vrow;
INSERT INTO t_negate_vrow VALUES (2), (3);
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT x FROM t_negate_vrow WHERE x >= 0 ORDER BY -x DESC LIMIT 1 SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%VirtualRowTransform%';
INSERT INTO t_negate_vrow VALUES (-9223372036854775808), (1), (100);
SELECT count() FROM (EXPLAIN PIPELINE SELECT x FROM t_negate_vrow WHERE x >= 0 ORDER BY -x DESC LIMIT 1 SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, enable_parallel_replicas = 0, use_statistics_for_part_pruning = 0) WHERE explain LIKE '%VirtualRowTransform%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_vrow WHERE x >= 0 ORDER BY -x DESC LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, use_statistics_for_part_pruning = 0) WHERE explain ILIKE '%Read type: InOrder%';
SELECT x FROM t_negate_vrow WHERE x >= 0 ORDER BY -x DESC LIMIT 1 SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, use_statistics_for_part_pruning = 0;
SELECT groupArray(x) FROM (SELECT x FROM t_negate_vrow WHERE x >= 0 ORDER BY -x DESC SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, use_statistics_for_part_pruning = 0);

SELECT 'minimum kept by indexHint';
-- `indexHint` selects whole granules and filters no rows, so it does not prove that the minimum is excluded. An implied hint
-- (`x > 0`, derived from `x > y AND y >= 0`) follows from conditions applied to the rows.
CREATE TABLE t_negate_hint (x Int64, y Int64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_hint VALUES (-9223372036854775808, 0), (1, 0), (2, 1), (3, 1), (9223372036854775807, 5);
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_hint WHERE indexHint(x >= 0) ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read type: In%Order%';
SELECT x FROM t_negate_hint WHERE indexHint(x >= 0) ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT count() FROM (EXPLAIN PIPELINE SELECT intDiv(-x, 3) AS k, count() FROM t_negate_hint WHERE indexHint(x >= 0) GROUP BY k SETTINGS optimize_aggregation_in_order = 1, enable_parallel_replicas = 0) WHERE explain LIKE '%AggregatingInOrderTransform%';
SELECT intDiv(-x, 3) AS k, count() FROM t_negate_hint WHERE indexHint(x >= 0) GROUP BY k ORDER BY k SETTINGS optimize_aggregation_in_order = 1;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_hint WHERE x >= 0 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, use_statistics_for_part_pruning = 0) WHERE explain ILIKE '%Read type: InReverseOrder%';
SELECT x FROM t_negate_hint WHERE x >= 0 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_hint WHERE x > y AND y >= 0 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0, use_statistics_for_part_pruning = 0, optimize_and_compare_chain = 1) WHERE explain ILIKE '%Read type: InReverseOrder%';
SELECT x FROM t_negate_hint WHERE x > y AND y >= 0 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;

DROP TABLE t_negate_i64;
DROP TABLE t_negate_i32;
DROP TABLE t_negate_d64;
DROP TABLE t_negate_i8;
DROP TABLE t_negate_i128;
DROP TABLE t_negate_desc;
DROP TABLE t_negate_ab;
DROP TABLE t_negate_proj;
DROP TABLE t_negate_part;
DROP TABLE t_negate_rows;
DROP TABLE t_negate_vrow;
DROP TABLE t_negate_hint;
