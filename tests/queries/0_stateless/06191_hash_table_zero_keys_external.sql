-- External aggregation spills the hash tables of `GROUP BY`, which keep the zero key in their buffer like any other
-- key (a zero mapped value marks their empty cells), and merges the spilled blocks. Every key below includes 0 (or '').

SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 4, max_block_size = 100000,
    max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, enable_adaptive_aggregator = 0;

SELECT '-- GROUP BY, external';
SELECT 'UInt64', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'keys128', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0), sumIf(s, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'String', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'two Strings', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0'), sumIf(s, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'Nullable', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
