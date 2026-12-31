-- `uniqExact` with one fixed-size `GROUP BY` key by the radix partitioning of the pairs of the key and the argument. Every query
-- with a comparison returns 1 if the result is the same as that of the ordinary aggregation.

SET optimize_uniq_exact_radix_partitioning_with_keys = 1, max_threads = 4, max_block_size = 65409;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- The test configuration limits it, and then the ordinary aggregation is used.
SET max_rows_to_group_by = 0;

SELECT 'used for fixed-size types only, except floating-point keys';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT number % 3 AS k, uniqExact(number) FROM numbers_mt(1000) GROUP BY k) WHERE explain LIKE '%RadixUniqExactGroupRoute%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT toFloat64(number % 3) AS k, uniqExact(number) FROM numbers_mt(1000) GROUP BY k) WHERE explain LIKE '%RadixUniqExactGroupRoute%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT number % 3 AS k, uniqExact(nullIf(number, 5)) FROM numbers_mt(1000) GROUP BY k) WHERE explain LIKE '%RadixUniqExactGroupRoute%';
-- With `ORDER BY` the key and `LIMIT`, the ordinary aggregation keeps only the groups of the result.
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT number % 1000 AS k, uniqExact(number) FROM numbers_mt(100000) GROUP BY k ORDER BY k LIMIT 10 SETTINGS enable_group_by_top_k_optimization = 1, query_plan_max_limit_for_top_k_optimization = 1000) WHERE explain LIKE '%RadixUniqExactGroupRoute%';

SELECT 'types and special cases';
SELECT toInt8(number % 3) - 1 AS k, uniqExact(toUInt32(number % 10)) FROM numbers_mt(1000) GROUP BY k ORDER BY k;
SELECT toDate('2020-01-01') + number % 2 AS k, uniqExact(toFloat32(number % 7)) FROM numbers_mt(1000) GROUP BY k ORDER BY k;
SELECT if(number % 2, 0., -0.) AS k, uniqExact(number % 5) FROM numbers_mt(1000) GROUP BY k;
SELECT number % 3 AS k, uniqExact(if(k = 1, NULL, number)) FROM numbers_mt(1000) GROUP BY k ORDER BY k;
SELECT number % 3 AS k, uniqExact(number) FROM numbers_mt(1000) WHERE number > 5000 GROUP BY k;
SELECT number % 3 AS k, uniqExact(number) FROM numbers_mt(1000) GROUP BY k WITH TOTALS ORDER BY k;

SELECT 'few groups with many values';
SELECT (SELECT (count(), sum(u), sum(cityHash64(k, u))) FROM (SELECT number % 100 AS k, uniqExact(intHash64(number) % 500000) AS u FROM numbers_mt(1000000) GROUP BY k))
     = (SELECT (count(), sum(u), sum(cityHash64(k, u))) FROM (SELECT number % 100 AS k, uniqExact(intHash64(number) % 500000) AS u FROM numbers_mt(1000000) GROUP BY k SETTINGS optimize_uniq_exact_radix_partitioning_with_keys = 0));

SELECT 'many groups from the start, the ordinary aggregation takes over';
SELECT count(), sum(u), max(u) FROM (SELECT intDiv(number, 2) AS k, uniqExact(number) AS u FROM numbers_mt(1000000) GROUP BY k);

SELECT 'many groups after buffering pairs, in memory and on disk';
SELECT count(), sum(u), max(u) FROM (SELECT if(number < 1000000, number % 10, number) AS k, uniqExact(number) AS u FROM numbers_mt(1500000) GROUP BY k);
SELECT count(), sum(u), max(u) FROM (SELECT if(number < 1000000, number % 10, number) AS k, uniqExact(number) AS u FROM numbers_mt(1500000) GROUP BY k SETTINGS max_bytes_before_external_group_by = 3000000);

SELECT 'a stream finishes before another one sees many groups';
SELECT count(), sum(u), max(u) FROM (SELECT k, uniqExact(v) AS u FROM (SELECT number % 5 AS k, number AS v FROM numbers(1000) UNION ALL SELECT number AS k, number AS v FROM numbers(1000000)) GROUP BY k);

SELECT 'every stream sees few groups, but there are many groups together';
SELECT count(), sum(u), max(u) FROM (SELECT k, uniqExact(v) AS u FROM (
    SELECT number % 30000 AS k, number AS v FROM numbers(600000)
    UNION ALL SELECT 30000 + number % 30000 AS k, number AS v FROM numbers(600000)
    UNION ALL SELECT 60000 + number % 30000 AS k, number AS v FROM numbers(600000)
    UNION ALL SELECT 90000 + number % 30000 AS k, number AS v FROM numbers(600000)) GROUP BY k);

SELECT 'a little more than 65536 groups after many rows, the pairs stay in the buckets';
SELECT count(), sum(u), max(u) FROM (SELECT if(number < 9900000, number % 10, number) AS k, uniqExact(number % 1000) AS u FROM numbers_mt(10000000) GROUP BY k);
