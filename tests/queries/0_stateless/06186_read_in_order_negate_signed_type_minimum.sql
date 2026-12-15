-- `-x` maps the minimum of a signed integer type to itself, so it does not reverse the order of a sorting key that
-- holds the minimum. Read in order and aggregation in order must not use `-x` of such a key as a reversed key.

DROP TABLE IF EXISTS t_negate_min_i64;
DROP TABLE IF EXISTS t_negate_min_max_i64;
DROP TABLE IF EXISTS t_negate_min_i8;
DROP TABLE IF EXISTS t_negate_min_memory;

CREATE TABLE t_negate_min_i64 (x Int64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_min_i64 VALUES (-9223372036854775808), (1), (2);

CREATE TABLE t_negate_min_max_i64 (x Int64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_min_max_i64 VALUES (-9223372036854775808), (1), (2), (9223372036854775807);

CREATE TABLE t_negate_min_i8 (x Int8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_negate_min_i8 VALUES (-128), (1), (2);

CREATE TABLE t_negate_min_memory (x Int64) ENGINE = Memory;
INSERT INTO t_negate_min_memory VALUES (-9223372036854775808), (1), (2);

SELECT 'order by';
SELECT x FROM t_negate_min_i64 ORDER BY -x SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_min_i64 ORDER BY -x DESC SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_min_i64 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;
SELECT x FROM t_negate_min_i8 ORDER BY -x LIMIT 1 SETTINGS optimize_read_in_order = 1;
-- `intDiv` by a constant cannot wrap at the minimum (`intDiv(MIN, -1)` throws), so it is still read in order.
SELECT x FROM t_negate_min_i64 ORDER BY intDiv(x, -2) DESC LIMIT 1 SETTINGS optimize_read_in_order = 1;

SELECT 'group by';
SELECT intDiv(-x, 2) AS k, count() FROM t_negate_min_i64 GROUP BY k ORDER BY k DESC LIMIT 1 SETTINGS optimize_aggregation_in_order = 1;

SELECT 'plan';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_min_i64 ORDER BY -x SETTINGS optimize_read_in_order = 1) WHERE explain ILIKE '%Read%Type: In%Order%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_min_i64 ORDER BY x DESC SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read%Type: In%Order%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_min_i64 ORDER BY intDiv(x, -2) SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read%Type: In%Order%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT x FROM t_negate_min_i64 ORDER BY x / -2 SETTINGS optimize_read_in_order = 1, enable_parallel_replicas = 0) WHERE explain ILIKE '%Read%Type: In%Order%';

SELECT 'equal keys at both ends';
-- `intDiv(-x, 3)` maps the minimum and the maximum to the same key, at the two ends of the sorting key.
SELECT intDiv(-x, 3) AS k, count() FROM t_negate_min_max_i64 GROUP BY k ORDER BY k SETTINGS optimize_aggregation_in_order = 1;

SELECT 'sort properties';
-- A sorted stream seen through `intDiv` by a negative constant is sorted in the opposite direction, also with the minimum.
SELECT intDiv(x, -2) AS n FROM (SELECT x FROM t_negate_min_memory ORDER BY x LIMIT 10) ORDER BY n DESC SETTINGS optimize_sorting_by_input_stream_properties = 1;
SELECT count() FROM (EXPLAIN sorting = 1 SELECT intDiv(x, -2) AS n FROM (SELECT x FROM t_negate_min_memory ORDER BY x LIMIT 10) ORDER BY n DESC SETTINGS optimize_sorting_by_input_stream_properties = 1) WHERE explain ILIKE '%Prefix sort description%';

DROP TABLE t_negate_min_i64;
DROP TABLE t_negate_min_max_i64;
DROP TABLE t_negate_min_i8;
DROP TABLE t_negate_min_memory;
