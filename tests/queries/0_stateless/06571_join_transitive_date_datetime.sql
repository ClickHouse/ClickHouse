-- https://github.com/ClickHouse/ClickHouse/issues/132521
SET enable_analyzer = 1, enable_join_transitive_predicates = 1, query_plan_optimize_join_order_limit = 10,
    query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0, enable_parallel_replicas = 0;

CREATE TABLE d (x Date, x32 Nullable(Date32), dt DateTime('Asia/Tokyo'), dt9 DateTime64(9, 'UTC'), i32 Int32, d32 Decimal32(2)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE u (y DateTime('UTC'), y0 DateTime64(0, 'UTC'), y64 DateTime64(3, 'UTC'), i64 Int64, f64 Float64, d64_0 Decimal64(0), d64_2 Decimal64(2)) ENGINE = MergeTree ORDER BY y;
CREATE TABLE t (z DateTime('Asia/Tokyo'), z0 DateTime64(0, 'UTC'), z64 DateTime64(3, 'Asia/Tokyo'), u64 UInt64, f64 Float64, d64_5 Decimal64(5), d64_2 Decimal64(2)) ENGINE = MergeTree ORDER BY z;
INSERT INTO d VALUES ('2020-01-01', '2020-01-01', toDateTime('2020-01-01 00:00:00', 'UTC'), toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC'), 1, 1.00);
INSERT INTO u SELECT '2020-01-01 00:00:00', '2020-01-01 00:00:00', '2020-01-01 00:00:00.000', 1, 1.0, 1, 1.00 FROM numbers(10);
INSERT INTO t SELECT '2020-01-01 00:00:00', '2020-01-01 00:00:00', '2020-01-01 00:00:00.000', 1, 1.0, 1, 1.00 FROM numbers(10);
SELECT 'explicit y = z kept', count() FROM d JOIN u ON x = y JOIN t ON x = z AND y = z;

TRUNCATE TABLE d; TRUNCATE TABLE u; TRUNCATE TABLE t;
INSERT INTO d SELECT '2020-01-01', '2020-01-01', toDateTime('2020-01-01 00:00:00', 'UTC'), toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC'), 1, 1.00 FROM numbers(100);
INSERT INTO u VALUES ('2020-01-01 00:00:00', toDateTime64('2290-01-01 00:00:00', 0, 'UTC'), '2020-01-01 00:00:00.000', 1, 1.0, 1, 1.00), ('2021-01-01 00:00:00', '2020-01-01 00:00:00', '2021-01-01 00:00:00.000', 2, 2.0, 1000000000000000, 2.00);
INSERT INTO t VALUES ('2020-01-01 00:00:00', toDateTime64('2291-01-01 00:00:00', 0, 'UTC'), '2020-01-01 00:00:00.000', 1, 1.0, 1, 1.00);
SELECT 'Date vs DateTime', count() FROM d JOIN u ON x = y JOIN t ON x = z;
SELECT 'Date32 vs DateTime64', count() FROM d JOIN u ON x32 = y64 JOIN t ON x32 = z64;
SELECT 'cross-scale DateTime64', count() FROM d JOIN u ON dt9 = y0 JOIN t ON dt9 = z0;
SELECT 'Int32/Int64/Float64', count() FROM d JOIN u ON i32 = i64 JOIN t ON i32 = t.f64;
SELECT 'Int32/Float64/Decimal64', count() FROM d JOIN u ON i32 = u.f64 JOIN t ON i32 = t.d64_2;
SELECT 'Decimal cross-scale', count() FROM d JOIN u ON d32 = d64_0 JOIN t ON d32 = d64_5;
SELECT 'same-scale DateTime', count() FROM u JOIN d ON y = dt JOIN u AS u2 ON dt = u2.y0;
SELECT 'same-scale DateTime small first', position(arrayStringConcat(groupArray(explain), '\n'), '.d)') < position(arrayStringConcat(groupArray(explain), '\n'), '.u)') FROM (EXPLAIN PLAN indexes = 0 SELECT count() FROM u JOIN d ON y = dt JOIN u AS u2 ON dt = u2.y0);
SELECT 'Integer', count() FROM d JOIN u ON i32 = i64 JOIN t ON i32 = u64;
SELECT 'Integer small first', position(arrayStringConcat(groupArray(explain), '\n'), '.d)') < position(arrayStringConcat(groupArray(explain), '\n'), '.u)') FROM (EXPLAIN PLAN indexes = 0 SELECT count() FROM d JOIN u ON i32 = i64 JOIN t ON i32 = u64);
SELECT 'same-scale Decimal', count() FROM d JOIN u ON d32 = u.d64_2 JOIN t ON d32 = t.d64_2;
