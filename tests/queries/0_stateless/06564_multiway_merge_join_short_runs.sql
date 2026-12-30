-- The N-way merge join takes runs of matching unique keys at once. It searches a run in windows: 64 rows, then 128, 256, ...
-- The runs here end inside, at the end and right after the end of a window, in every way a run can end.

SET join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0, query_plan_join_shard_by_pk_ranges = 0,
    query_plan_optimize_join_order_limit = 0, max_threads = 1, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS src, t1, t2, t3, t4, p1, p2, p3, p4;

-- A group of `len` consecutive keys for every length and ending, `is_end` marks the row after them. That row is
-- ending 0: a new key which t3 does not have,
-- ending 1: the last key again, in t3 only,
-- ending 2: the last key again, in all tables.
CREATE TABLE src (k UInt64, v UInt64, ending UInt8, is_end UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO src
SELECT g * 1000 + if(ending = 0, i, least(i, len - 1)), i, ending, i = len
FROM (SELECT number AS g, [1, 2, 64, 65, 66, 192, 193, 194, 449][intDiv(g, 3) + 1] AS len, g % 3 AS ending FROM numbers(27))
ARRAY JOIN range(toUInt64(len + 1)) AS i;

CREATE TABLE t1 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t2 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t3 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t4 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t1 SELECT k, v FROM src WHERE NOT is_end OR ending != 1;
INSERT INTO t2 SELECT k, v FROM src WHERE NOT is_end OR ending != 1;
INSERT INTO t3 SELECT k, v FROM src WHERE NOT is_end OR ending != 0;
INSERT INTO t4 SELECT k, v FROM src WHERE NOT is_end OR ending != 1;

SELECT 'one key column';
SELECT count(), sum(cityHash64(k, t1.v, t2.v, t3.v, t4.v)) FROM t1 JOIN t2 USING (k) JOIN t3 USING (k) JOIN t4 USING (k)
SETTINGS query_plan_join_multiway_merge = 0;
SELECT count(), sum(cityHash64(k, t1.v, t2.v, t3.v, t4.v)) FROM t1 JOIN t2 USING (k) JOIN t3 USING (k) JOIN t4 USING (k)
SETTINGS query_plan_join_multiway_merge = 1, max_block_size = 65409;
SELECT count(), sum(cityHash64(k, t1.v, t2.v, t3.v, t4.v)) FROM t1 JOIN t2 USING (k) JOIN t3 USING (k) JOIN t4 USING (k)
SETTINGS query_plan_join_multiway_merge = 1, max_block_size = 100;
SELECT countIf(explain ILIKE '%MultiwayMergeJoin%'), countIf(explain ILIKE '%Inputs: 4%')
FROM (EXPLAIN SELECT count(), sum(cityHash64(k, t1.v, t2.v, t3.v, t4.v)) FROM t1 JOIN t2 USING (k) JOIN t3 USING (k) JOIN t4 USING (k)
    SETTINGS query_plan_join_multiway_merge = 1);

CREATE TABLE p1 (a UInt64, b UInt8, v UInt64) ENGINE = MergeTree ORDER BY (a, b);
CREATE TABLE p2 (a UInt64, b UInt8, v UInt64) ENGINE = MergeTree ORDER BY (a, b);
CREATE TABLE p3 (a UInt64, b UInt8, v UInt64) ENGINE = MergeTree ORDER BY (a, b);
CREATE TABLE p4 (a UInt64, b UInt8, v UInt64) ENGINE = MergeTree ORDER BY (a, b);
INSERT INTO p1 SELECT intDiv(k, 8), k % 8, v FROM t1;
INSERT INTO p2 SELECT intDiv(k, 8), k % 8, v FROM t2;
INSERT INTO p3 SELECT intDiv(k, 8), k % 8, v FROM t3;
INSERT INTO p4 SELECT intDiv(k, 8), k % 8, v FROM t4;

SELECT 'two key columns';
SELECT count(), sum(cityHash64(a, b, p1.v, p2.v, p3.v, p4.v)) FROM p1 JOIN p2 USING (a, b) JOIN p3 USING (a, b) JOIN p4 USING (a, b)
SETTINGS query_plan_join_multiway_merge = 0;
SELECT count(), sum(cityHash64(a, b, p1.v, p2.v, p3.v, p4.v)) FROM p1 JOIN p2 USING (a, b) JOIN p3 USING (a, b) JOIN p4 USING (a, b)
SETTINGS query_plan_join_multiway_merge = 1, max_block_size = 65409;
SELECT count(), sum(cityHash64(a, b, p1.v, p2.v, p3.v, p4.v)) FROM p1 JOIN p2 USING (a, b) JOIN p3 USING (a, b) JOIN p4 USING (a, b)
SETTINGS query_plan_join_multiway_merge = 1, max_block_size = 100;
SELECT countIf(explain ILIKE '%MultiwayMergeJoin%'), countIf(explain ILIKE '%Inputs: 4%')
FROM (EXPLAIN SELECT count(), sum(cityHash64(a, b, p1.v, p2.v, p3.v, p4.v)) FROM p1 JOIN p2 USING (a, b) JOIN p3 USING (a, b) JOIN p4 USING (a, b)
    SETTINGS query_plan_join_multiway_merge = 1);

DROP TABLE src, t1, t2, t3, t4, p1, p2, p3, p4;
