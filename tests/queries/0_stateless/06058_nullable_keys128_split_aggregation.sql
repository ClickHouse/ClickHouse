-- `GROUP BY` over fixed-width keys, some of them `Nullable`, with 15 or 16 bytes of values, which take the method
-- `nullable_keys128_split`, must give the results of `nullable_keys256` on every path of the aggregation. Each query
-- prints the number of groups and a checksum of them. The second key takes values with high bits set and negative
-- values, and a key with a NULL shares the bytes of another key without one.

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_top_k;
DROP TABLE IF EXISTS t_ordered;

CREATE TABLE t (a Nullable(Int64), b Int64, c Nullable(Int64), e Int32, f Int16, g UInt8, h Nullable(Int128),
    id Nullable(UUID), fs Nullable(FixedString(7)), w UInt8)
    ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t (a, b, c, e, f, g, h, id, fs) SELECT
    if(number % 5 = 0, NULL, toInt64(number % 300) - 150),
    multiIf(number % 11 = 0, -1, number % 13 = 0, -9223372036854775808, number % 17 = 0, 9223372036854775807,
        number % 19 = 0, 4294967301, number % 23 = 0, -1099511627776, toInt64(intHash64(number % 2000))),
    if(number % 3 = 0, NULL, toInt64(intHash64(number % 50))),
    toInt32(number % 7) - 3, toInt16(number % 5), toUInt8(number % 3),
    multiIf(number % 4 = 0, NULL, number % 7 = 0, bitShiftLeft(toInt128(1), 120), bitShiftLeft(toInt128(number % 9), 64) - number % 5),
    if(number % 6 = 0, NULL, reinterpretAsUUID(reverse(reinterpretAsFixedString(toUInt128(number % 40))))),
    if(number % 8 = 0, NULL, toFixedString(leftPad(toString(number % 60), 7, 'x'), 7))
FROM numbers(20000);

-- Keys whose bytes are zero but for the null bitmap.
INSERT INTO t (a, b, c, e, f, g, h, id, fs) VALUES
    (0, 0, 0, 0, 0, 0, 0, '00000000-0000-0000-0000-000000000000', '\0\0\0\0\0\0\0'),
    (NULL, 0, NULL, 0, 0, 0, NULL, NULL, NULL),
    (0, 42, NULL, 0, 0, 0, 0, NULL, '\0\0\0\0\0\0\0'),
    (NULL, 42, 0, 0, 0, 0, NULL, '00000000-0000-0000-0000-000000000000', NULL);

-- Groups with unique counts and weights above the others for the queries ordered by an aggregate, with high bits set
-- in `b`.
INSERT INTO t SELECT
    if(k % 3 = 2, NULL, toInt64(k) - 5), toInt64(k + 1) * 1099511627776 + k - 3, NULL, 0, 0, 0, NULL, NULL, NULL, k + 1
FROM (SELECT number AS k FROM numbers(10)) ARRAY JOIN range(400 + 10 * k) AS r;

SELECT 'nullable Int64, Int64';
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b);
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b) SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b) SETTINGS max_threads = 1;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(e) AS s FROM t GROUP BY a, b) SETTINGS adaptive_aggregator_freeze_threshold = 8, max_block_size = 1024;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt, s)) FROM (SELECT a, b, count() AS cnt, sum(b) AS s FROM t GROUP BY a, b) SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

SELECT 'without aggregate functions';
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t GROUP BY a, b);
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t GROUP BY a, b) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t GROUP BY a, b) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t GROUP BY a, b) SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t GROUP BY a, b) SETTINGS max_threads = 1;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t GROUP BY a, b) SETTINGS adaptive_aggregator_freeze_threshold = 8, max_block_size = 1024;

SELECT 'two nullable Int64';
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), isNull(c), ifNull(c, 0), cnt)) FROM (SELECT a, c, count() AS cnt FROM t GROUP BY a, c);
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), isNull(c), ifNull(c, 0), cnt)) FROM (SELECT a, c, count() AS cnt FROM t GROUP BY a, c) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), isNull(c), ifNull(c, 0), cnt)) FROM (SELECT a, c, count() AS cnt FROM t GROUP BY a, c) SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), isNull(c), ifNull(c, 0))) FROM (SELECT a, c FROM t GROUP BY a, c);
SELECT a, c, count() FROM t WHERE a IS NULL AND c IS NULL GROUP BY a, c;

SELECT '15 bytes';
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), e, f, g, cnt)) FROM (SELECT a, e, f, g, count() AS cnt FROM t GROUP BY a, e, f, g);
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), e, f, g, cnt)) FROM (SELECT a, e, f, g, count() AS cnt FROM t GROUP BY a, e, f, g) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), e, f, g)) FROM (SELECT a, e, f, g FROM t GROUP BY a, e, f, g);

SELECT 'nullable Int128';
SELECT count(), sum(cityHash64(isNull(h), ifNull(h, 0), cnt)) FROM (SELECT h, count() AS cnt FROM t GROUP BY h);
SELECT count(), sum(cityHash64(isNull(h), ifNull(h, 0), cnt)) FROM (SELECT h, count() AS cnt FROM t GROUP BY h) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(h), ifNull(h, 0), cnt)) FROM (SELECT h, count() AS cnt FROM t GROUP BY h) SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
-- 2^120 and NULL have the same 16 bytes but for the class of the key.
SELECT h, count() FROM t WHERE ifNull(h, 0) IN (0, bitShiftLeft(toInt128(1), 120)) GROUP BY h ORDER BY h;

SELECT 'nullable UUID';
SELECT count(), sum(cityHash64(isNull(id), ifNull(id, toUUID('00000000-0000-0000-0000-000000000000')), cnt)) FROM (SELECT id, count() AS cnt FROM t GROUP BY id);
SELECT count(), sum(cityHash64(isNull(id), ifNull(id, toUUID('00000000-0000-0000-0000-000000000000')), cnt)) FROM (SELECT id, count() AS cnt FROM t GROUP BY id) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT id, count() FROM t WHERE ifNull(id, toUUID('00000000-0000-0000-0000-000000000000')) = toUUID('00000000-0000-0000-0000-000000000000') GROUP BY id ORDER BY id;

SELECT 'nullable FixedString(7), Int64, UInt8';
SELECT count(), sum(cityHash64(isNull(fs), ifNull(fs, ''), b, g, cnt)) FROM (SELECT fs, b, g, count() AS cnt FROM t GROUP BY fs, b, g);
SELECT count(), sum(cityHash64(isNull(fs), ifNull(fs, ''), b, g, cnt)) FROM (SELECT fs, b, g, count() AS cnt FROM t GROUP BY fs, b, g) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(isNull(fs), ifNull(fs, ''), b, g)) FROM (SELECT fs, b, g FROM t GROUP BY fs, b, g) SETTINGS adaptive_aggregator_freeze_threshold = 8, max_block_size = 1024;

SELECT 'ordered by count()';
SELECT a, b, count() AS cnt FROM t GROUP BY a, b ORDER BY cnt DESC LIMIT 5;
SELECT a, b, count() AS cnt FROM t GROUP BY a, b ORDER BY cnt DESC, a, b LIMIT 5 SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0, query_plan_aggregation_bucket_top_k = 1;
SELECT a, b, count() AS cnt, max(e) FROM t GROUP BY a, b ORDER BY cnt DESC LIMIT 5 SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0, max_threads = 4, max_block_size = 4096, query_plan_aggregation_bucket_top_k = 1;
SELECT a, b, max(w) AS m FROM t GROUP BY a, b ORDER BY m DESC LIMIT 5 SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0, query_plan_aggregation_bucket_top_k = 1;
SELECT a, b, count() AS cnt FROM t GROUP BY a, b ORDER BY cnt DESC LIMIT 5 SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 4, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;

SELECT 'LIMIT BY';
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t LIMIT 1 BY a, b);
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM t LIMIT 2 BY a, b) SETTINGS max_bytes_before_external_limit_by = 1, max_bytes_ratio_before_external_limit_by = 0, max_block_size = 1000;

SELECT 'WITH TOTALS, ROLLUP, GROUPING SETS, -State';
SELECT a, b, count() AS cnt FROM t GROUP BY a, b WITH TOTALS ORDER BY cnt DESC, a, b LIMIT 3;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), isNull(b), ifNull(b, 0), cnt)) FROM (SELECT a, b, count() AS cnt FROM t GROUP BY ROLLUP(a, b)) SETTINGS group_by_use_nulls = 1;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, ifNull(c, 0), cnt)) FROM (SELECT a, b, c, count() AS cnt FROM t GROUP BY GROUPING SETS ((a, b), (a, c)));
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt)) FROM (SELECT a, b, countMerge(st) AS cnt FROM (SELECT a, b, countState() AS st FROM t GROUP BY a, b) GROUP BY a, b);

SELECT 'remote';
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt)) FROM (SELECT a, b, count() AS cnt FROM remote('127.0.0.{1,2}', currentDatabase(), t) GROUP BY a, b) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0, distributed_aggregation_memory_efficient = 0;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b, cnt)) FROM (SELECT a, b, count() AS cnt FROM remote('127.0.0.{1,2}', currentDatabase(), t) GROUP BY a, b) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0, distributed_aggregation_memory_efficient = 1;
SELECT count(), sum(cityHash64(isNull(a), ifNull(a, 0), b)) FROM (SELECT a, b FROM remote('127.0.0.{1,2}', currentDatabase(), t) GROUP BY a, b) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_adaptive_aggregator = 0, distributed_aggregation_memory_efficient = 1;

-- Runs of 1 to 3 rows of the sorting key: one key state per run.
SELECT 'aggregation in order';
CREATE TABLE t_ordered (a Nullable(Int64), b Int64) ENGINE = MergeTree ORDER BY b;
INSERT INTO t_ordered SELECT if(number % 4 = 0, NULL, toInt64(number % 3)), toInt64(intHash64(number) % 7000) * 4294967296 + 1 FROM numbers(20000);
SELECT count(), sum(cityHash64(b, isNull(a), ifNull(a, 0), cnt)) FROM (SELECT b, a, count() AS cnt FROM t_ordered GROUP BY b, a) SETTINGS optimize_aggregation_in_order = 1;
SELECT count(), sum(cityHash64(b, isNull(a), ifNull(a, 0), cnt)) FROM (SELECT b, a, count() AS cnt FROM t_ordered GROUP BY b, a) SETTINGS optimize_aggregation_in_order = 0;

-- The `GROUP BY ... ORDER BY <keys> LIMIT` top-K heap erases the groups it evicts by their keys. The rows come in an
-- order where an evicted key with high bits set in `b` is followed by smaller ones, and the groups it would be mistaken
-- for if the high bits were lost are among the result.
SELECT 'ordered by the keys';
CREATE TABLE t_top_k (a Nullable(Int64), b Int64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_top_k VALUES
    (-7, 5), (-7, 4294967301), (-7, 4294967302), (-7, 4294967303), (-7, 4294967304), (-7, 1), (-7, 2), (-7, 3), (-7, 4),
    (-7, 5), (-7, 3), (NULL, 8), (7, 5), (7, -4294967291), (7, -4294967292), (7, -4294967293), (7, -4294967294), (7, 4),
    (7, 3), (7, 2), (7, 1), (7, 5), (7, 3), (NULL, 9);
SELECT a, b, count() FROM t_top_k GROUP BY a, b ORDER BY a, b LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 1;
SELECT a, b, count() FROM t_top_k GROUP BY a, b ORDER BY a DESC, b DESC LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 1;
SELECT a, b FROM t_top_k GROUP BY a, b ORDER BY a, b LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 1;
SELECT a, b FROM t_top_k GROUP BY a, b ORDER BY a DESC, b DESC LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 1;
SELECT a, b, count() FROM t_top_k GROUP BY a, b ORDER BY a, b LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 4;
SELECT a, b, count() FROM t GROUP BY a, b ORDER BY a, b LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 4;
SELECT a, b FROM t GROUP BY a, b ORDER BY a DESC, b DESC LIMIT 5 SETTINGS enable_group_by_top_k_optimization = 1, max_threads = 4;

-- Almost every key occurs once, so the merge counts the groups in a compact table that points at the keys. The keys `k`
-- and `k + 1` have the same `b`, and only one of them has a NULL. Keys 0 and 1 are in the frozen table and in staged
-- rows; a wrong comparison of the two counts more than `max_rows_to_group_by` groups.
SELECT 'most frequent of many unique keys';
SELECT * FROM
(
    SELECT if(k % 2 = 0, NULL, intDiv(k, 2)) AS a, intDiv(k, 2) AS b, count() AS cnt, sum(number) AS s
    FROM
    (
        SELECT number, if(number < 5000000, number, (number % 2) + if(number < 5000004, 0, 4999998)) AS k
        FROM numbers(5000010)
    )
    GROUP BY a, b ORDER BY cnt DESC LIMIT 10
    SETTINGS max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 8192,
        adaptive_aggregator_freeze_threshold_bytes = 0, max_bytes_before_external_group_by = 0,
        max_bytes_ratio_before_external_group_by = 0, collect_hash_table_stats_during_aggregation = 0,
        query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1,
        exact_rows_before_limit = 0, max_rows_to_group_by = 5000000, group_by_overflow_mode = 'throw'
)
WHERE cnt > 1 ORDER BY b, a;

DROP TABLE t;
DROP TABLE t_top_k;
DROP TABLE t_ordered;
