-- Tags: no-fasttest
-- Reason: COLLATE requires ICU, which is disabled in the Fast Test build.

-- `JOIN ... USING (k)` outputs `k` cast to the supertype of both sides, so `ORDER BY k LIMIT n`
-- must not be pushed onto the preserved input, which sorts differently (`Enum8` by value code).
-- https://github.com/ClickHouse/ClickHouse/issues/138805

SET query_plan_top_k_through_join = 1;

DROP TABLE IF EXISTS t_enum;
DROP TABLE IF EXISTS t_enum_sorted;
DROP TABLE IF EXISTS t_str;
DROP TABLE IF EXISTS t_str2;

CREATE TABLE t_enum (k Enum8('b' = 1, 'a' = 2), x UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_str (k String, y UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_str2 (k String, z UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_enum_sorted (k Enum8('b' = 1, 'a' = 2), x UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_enum VALUES ('b', 1), ('a', 2);
INSERT INTO t_str VALUES ('a', 10), ('b', 20);
INSERT INTO t_str2 VALUES ('a', 100), ('b', 200);
INSERT INTO t_enum_sorted VALUES ('b', 1), ('a', 2);

SELECT 'left', k, x, y FROM t_enum LEFT JOIN t_str USING (k) ORDER BY k LIMIT 1;
SELECT 'left_desc', k, x, y FROM t_enum LEFT JOIN t_str USING (k) ORDER BY k DESC LIMIT 1;
SELECT 'right', k, x, y FROM t_str RIGHT JOIN t_enum USING (k) ORDER BY k LIMIT 1;
SELECT 'collate', k, x, y FROM t_enum LEFT JOIN t_str USING (k) ORDER BY k COLLATE 'en' LIMIT 1;

-- Same-type `USING` keeps the optimization: the outer sort plus the pushed one.
SELECT 'same_type_plan', countIf(explain LIKE '%Sorting%') FROM (
    EXPLAIN actions = 0 SELECT k, y, z FROM t_str LEFT JOIN t_str2 USING (k) ORDER BY k LIMIT 1
    SETTINGS enable_parallel_replicas = 0
);
SELECT 'same_type', k, y, z FROM t_str LEFT JOIN t_str2 USING (k) ORDER BY k LIMIT 1;

-- A widened key is not pushed down, a preserved-side column the join passes through still is.
SELECT 'widened_key_plan', countIf(explain LIKE '%Sorting%') FROM (
    EXPLAIN actions = 0 SELECT k, x, y FROM t_enum LEFT JOIN t_str USING (k) ORDER BY k LIMIT 1
    SETTINGS enable_parallel_replicas = 0
);
SELECT 'other_column_plan', countIf(explain LIKE '%Sorting%') FROM (
    EXPLAIN actions = 0 SELECT k, x, y FROM t_enum LEFT JOIN t_str USING (k) ORDER BY x LIMIT 1
    SETTINGS enable_parallel_replicas = 0
);

SELECT 'read_in_order', k, x, y FROM t_enum_sorted LEFT JOIN t_str USING (k) ORDER BY k LIMIT 1
SETTINGS optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1;
SELECT 'read_in_order_no_top_k', k, x, y FROM t_enum_sorted LEFT JOIN t_str USING (k) ORDER BY k LIMIT 1
SETTINGS optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1, query_plan_top_k_through_join = 0;
SELECT 'read_in_order_default', k, x, y FROM t_enum_sorted LEFT JOIN t_str USING (k) ORDER BY k LIMIT 1;

SELECT 'chain', k, x, y FROM t_enum LEFT JOIN t_str USING (k) LEFT JOIN t_str2 USING (k) ORDER BY k LIMIT 1;

DROP TABLE t_enum;
DROP TABLE t_enum_sorted;
DROP TABLE t_str;
DROP TABLE t_str2;
