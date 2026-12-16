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
-- The check analyzes the parts before the read order is known, so it must not apply `max_rows_to_read`.
CREATE TABLE t_negate_rows (x Int64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192;
INSERT INTO t_negate_rows SELECT number FROM numbers(1000000);
OPTIMIZE TABLE t_negate_rows FINAL;
SELECT x FROM t_negate_rows ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1, max_rows_to_read = 100000, max_threads = 1, enable_parallel_replicas = 0;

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
