-- `FINAL` compares the sort keys of the rows by their values (`Nullable`, `LowCardinality`, `Float64` with NaN) and
-- inserts the selected rows in batches. The result must be the same as the one of the aggregation by the key.
SET max_threads = 1, read_in_order_use_virtual_row = 0, allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_replacing_final_deferred_rows;
DROP TABLE IF EXISTS t_replacing_final_deferred_rows_version;
DROP TABLE IF EXISTS t_collapsing_final_deferred_rows;
DROP TABLE IF EXISTS t_replacing_final_deferred_rows_u64;

CREATE TABLE t_replacing_final_deferred_rows
(
    k1 Nullable(UInt32),
    k2 LowCardinality(String),
    k3 Float64,
    p UInt8,
    s String,
    n Nullable(Int64),
    a Array(UInt8)
)
ENGINE = ReplacingMergeTree ORDER BY (k1, k2, k3) SETTINGS allow_nullable_key = 1, index_granularity = 64;

SYSTEM STOP MERGES t_replacing_final_deferred_rows;

INSERT INTO t_replacing_final_deferred_rows SELECT
    if(number % 10 = 0, NULL, intDiv(number, 10)),
    toString(intDiv(number, 10) % 7),
    if(number % 10 = 5, nan, if(number % 10 = 0, intDiv(number, 10), number % 10)),
    1, concat(toString(number), '-1'), if(number % 4 = 0, NULL, number), range(number % 4)
FROM numbers(3000);

INSERT INTO t_replacing_final_deferred_rows SELECT
    if(number % 10 = 0, NULL, intDiv(number, 10)),
    toString(intDiv(number, 10) % 7),
    if(number % 10 = 5, nan, if(number % 10 = 0, intDiv(number, 10), number % 10)),
    2, concat(toString(number), '-2'), if(number % 5 = 0, NULL, -number), range(number % 3)
FROM numbers(500, 2000) WHERE number % 3 != 0;

INSERT INTO t_replacing_final_deferred_rows SELECT
    if(number % 10 = 0, NULL, intDiv(number, 10)),
    toString(intDiv(number, 10) % 7),
    if(number % 10 = 5, nan, if(number % 10 = 0, intDiv(number, 10), number % 10)),
    3, concat(toString(number), '-3'), NULL, [3]
FROM numbers(1000, 3000) WHERE number % 2 = 0;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_replacing_final_deferred_rows' AND active;

SELECT count(), sum(cityHash64(tuple(k1, k2, k3, p, s, n, a))) FROM t_replacing_final_deferred_rows FINAL;
SELECT count(), sum(cityHash64(tuple(k1, k2, k3, p, s, n, a))) FROM t_replacing_final_deferred_rows FINAL SETTINGS max_block_size = 100;
SELECT count(), sum(cityHash64(tuple(k1, k2, k3, p, s, n, a))) FROM t_replacing_final_deferred_rows FINAL SETTINGS enable_vertical_final = 0, max_block_size = 100;
SELECT count(), sum(cityHash64(tuple(k1, k2, k3, r.1, r.2, r.3, r.4)))
FROM (SELECT k1, k2, k3, argMax((p, s, n, a), p) AS r FROM t_replacing_final_deferred_rows GROUP BY k1, k2, k3);
SELECT k1, k2, k3, p, s, n, a FROM t_replacing_final_deferred_rows FINAL ORDER BY k1, k2, k3 LIMIT 5 SETTINGS max_block_size = 100;
SELECT k1, k2, k3, p, s, n, a FROM t_replacing_final_deferred_rows FINAL ORDER BY k1 DESC, k2 DESC, k3 DESC LIMIT 5 SETTINGS max_block_size = 100;

-- With a version and the deleted rows.
CREATE TABLE t_replacing_final_deferred_rows_version (k Nullable(UInt32), ver UInt32, is_deleted UInt8, s String)
ENGINE = ReplacingMergeTree(ver, is_deleted) ORDER BY k SETTINGS allow_nullable_key = 1, index_granularity = 64;

SYSTEM STOP MERGES t_replacing_final_deferred_rows_version;

INSERT INTO t_replacing_final_deferred_rows_version SELECT if(number = 7, NULL, number), (1 * 7 + number) % 5 * 10 + 1, (number + 1) % 4 = 0, concat(toString(number), '-1') FROM numbers(3000);
INSERT INTO t_replacing_final_deferred_rows_version SELECT if(number = 7, NULL, number), (2 * 7 + number) % 5 * 10 + 2, (number + 2) % 4 = 0, concat(toString(number), '-2') FROM numbers(0, 3000) WHERE number % 3 != 1;
INSERT INTO t_replacing_final_deferred_rows_version SELECT if(number = 7, NULL, number), (3 * 7 + number) % 5 * 10 + 3, (number + 3) % 4 = 0, concat(toString(number), '-3') FROM numbers(1000, 3000);

SELECT count(), sum(cityHash64(tuple(k, ver, s))) FROM t_replacing_final_deferred_rows_version FINAL;
SELECT count(), sum(cityHash64(tuple(k, ver, s))) FROM t_replacing_final_deferred_rows_version FINAL SETTINGS enable_vertical_final = 0, max_block_size = 100;
SELECT count(), sum(cityHash64(tuple(k, r.1, r.3)))
FROM (SELECT k, argMax((ver, is_deleted, s), ver) AS r FROM t_replacing_final_deferred_rows_version GROUP BY k) WHERE r.2 = 0;

-- `UInt64` keys.
CREATE TABLE t_replacing_final_deferred_rows_u64 (k UInt64, k2 UInt64, ver UInt8, s String)
ENGINE = ReplacingMergeTree(ver) ORDER BY (k, k2) SETTINGS index_granularity = 64;

SYSTEM STOP MERGES t_replacing_final_deferred_rows_u64;

INSERT INTO t_replacing_final_deferred_rows_u64 SELECT intDiv(number, 3), number % 3, 1, concat(toString(number), '-1') FROM numbers(3000);
INSERT INTO t_replacing_final_deferred_rows_u64 SELECT intDiv(number, 3), number % 3, 2, concat(toString(number), '-2') FROM numbers(1000, 3000) WHERE number % 5 != 0;
INSERT INTO t_replacing_final_deferred_rows_u64 SELECT intDiv(number, 3), number % 3, 3, concat(toString(number), '-3') FROM numbers(2000, 500) WHERE number % 7 = 0;

SELECT count(), sum(cityHash64(tuple(k, k2, ver, s))) FROM t_replacing_final_deferred_rows_u64 FINAL;
SELECT count(), sum(cityHash64(tuple(k, k2, ver, s))) FROM t_replacing_final_deferred_rows_u64 FINAL SETTINGS enable_vertical_final = 0, max_block_size = 100;
SELECT count(), sum(cityHash64(tuple(k, k2, r.1, r.2)))
FROM (SELECT k, k2, argMax((ver, s), ver) AS r FROM t_replacing_final_deferred_rows_u64 GROUP BY k, k2);

-- `CollapsingMergeTree` compares the keys in the same way.
CREATE TABLE t_collapsing_final_deferred_rows (k Nullable(UInt32), s LowCardinality(String), sign Int8)
ENGINE = CollapsingMergeTree(sign) ORDER BY (k, s) SETTINGS allow_nullable_key = 1, index_granularity = 64;

SYSTEM STOP MERGES t_collapsing_final_deferred_rows;

INSERT INTO t_collapsing_final_deferred_rows SELECT if(number % 100 = 0, NULL, number), if(number % 100 = 0, toString(number), toString(number % 3)), 1 FROM numbers(3000);
INSERT INTO t_collapsing_final_deferred_rows SELECT if(number % 100 = 0, NULL, number), if(number % 100 = 0, toString(number), toString(number % 3)), -1 FROM numbers(3000) WHERE number % 4 = 1 OR number % 200 = 0;

SELECT count(), sum(cityHash64(tuple(k, s))) FROM t_collapsing_final_deferred_rows FINAL;
SELECT count(), sum(cityHash64(tuple(k, s))) FROM (SELECT k, s FROM t_collapsing_final_deferred_rows GROUP BY k, s HAVING sum(sign) > 0);

DROP TABLE t_replacing_final_deferred_rows;
DROP TABLE t_replacing_final_deferred_rows_version;
DROP TABLE t_collapsing_final_deferred_rows;
DROP TABLE t_replacing_final_deferred_rows_u64;
