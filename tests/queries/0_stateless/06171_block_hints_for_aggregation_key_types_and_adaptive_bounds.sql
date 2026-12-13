-- The aggregation in a lookup table of packed keys (see `use_block_hints_for_aggregation_key_ranges`) must not change
-- the results, and it must leave the keys and the tables that it cannot serve to the method chosen by the types of the keys.
-- Every query prints one line: the number of groups and the sums over the groups.

SET max_block_size = 8192;
SET max_threads = 2;

-- The keys that are not numbers do not have their values as one array, so there is nothing to pack.
-- Without the methods for the strings next to the numbers, such keys are aggregated in the serialized form.
-- The strings are not made by `toString`, which the query would replace with its argument in the keys.
SET enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 1, count(), sum(c), sum(length(k)) FROM (SELECT [number % 7] AS k, count() AS c FROM numbers_mt(100000) GROUP BY k);
SELECT 2, count(), sum(c), sum(length(a)), sum(length(b)) FROM (SELECT repeat('x', number % 7) AS a, repeat('y', number % 5) AS b, count() AS c FROM numbers_mt(100000) GROUP BY a, b);
SELECT 3, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 10) AS k, repeat('x', number % 3) AS t, count() AS c, sum(number) AS s FROM numbers_mt(100000) GROUP BY k, t);
SELECT 4, count(), sum(c) FROM (SELECT count() AS c FROM format(Values, 'x Nothing', concat(repeat('(DEFAULT), ', 999), '(DEFAULT)')) GROUP BY x);
SELECT 5, count(), sum(k), sum(c) FROM (SELECT CAST(number % 7, 'Dynamic') AS d, toInt64(number % 3) AS k, count() AS c FROM numbers_mt(100000) GROUP BY d, k SETTINGS allow_suspicious_types_in_group_by = 1);
SELECT 6, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 10) AS k, toLowCardinality(toString(number % 3)) AS t, count() AS c FROM numbers_mt(100000) GROUP BY k, t);
SELECT 7, count(), sum(k), sum(n), sum(c) FROM (SELECT toInt64(number % 10) AS k, if(number % 3 = 0, NULL, toInt64(number % 4)) AS n, count() AS c FROM numbers_mt(100000) GROUP BY k, n);
SELECT 8, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 10) AS k, toFixedString(toString(number % 7), 1) AS f, count() AS c FROM numbers_mt(100000) GROUP BY k, f);
SELECT 9, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 10) AS k, (toInt64(number % 3), repeat('x', number % 2)) AS t, count() AS c FROM numbers_mt(100000) GROUP BY k, t);
SET enable_fixed_and_packed_string_keys_in_aggregation = 1;
SELECT 10, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 10) AS k, repeat('x', number % 3) AS t, count() AS c, sum(number) AS s FROM numbers_mt(100000) GROUP BY k, t);

-- A table of the adaptive aggregation freezes at its bounds: it keeps about `adaptive_aggregator_freeze_threshold` keys,
-- and its cells take less than `adaptive_aggregator_freeze_threshold_bytes`. A lookup table does not freeze, so it only
-- stands for a table that is below these bounds: at the bounds, the hash table takes its place and freezes.
SELECT 11, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 3000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 1000);
SELECT 12, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 200) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 1000);
SELECT 13, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 3000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 0);
SELECT 14, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 200) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 1);
SELECT 15, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 150000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 1);
SELECT 16, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 3000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold_bytes = 100000);
SELECT 17, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 200) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold_bytes = 100000);
SELECT 18, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 200) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold_bytes = 1024);

-- The range of the keys grows from block to block up to the bound and over it.
SELECT 19, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 100)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 1000);
SELECT 20, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 10)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k);

-- Two keys with few combinations: the lookup table could hold as many keys as the bound, or twice as many.
SELECT 21, count(), sum(a), sum(b), sum(c) FROM (SELECT toInt64(number % 100) AS a, toInt64(number % 70) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b);
SELECT 22, count(), sum(a), sum(b), sum(c) FROM (SELECT toInt64(number % 100) AS a, toInt64(number % 70) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS adaptive_aggregator_freeze_threshold = 8192);

-- Without the adaptive aggregation, the lookup table is as large as the packed keys can be.
SELECT 23, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 40000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0);
SELECT 24, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 40000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k);

-- A lone aggregate function over the keys that fit in 8 bits: the lookup table of 256 cells, with fewer or more keys
-- than the bound.
SELECT 25, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 200) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 100);
SELECT 26, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 200) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS adaptive_aggregator_freeze_threshold = 250);

-- Three keys with few combinations in a packed key of 16 bits, with fewer or more keys than the bound.
SELECT 27, count(), sum(a), sum(b), sum(d), sum(c) FROM (SELECT toInt64(number % 30) AS a, toInt64(number % 20) AS b, toInt64(number % 50) AS d, count() AS c FROM numbers_mt(300000) GROUP BY a, b, d);
SELECT 28, count(), sum(a), sum(b), sum(d), sum(c) FROM (SELECT toInt64(number % 30) AS a, toInt64(number % 20) AS b, toInt64(number % 50) AS d, count() AS c FROM numbers_mt(300000) GROUP BY a, b, d SETTINGS adaptive_aggregator_freeze_threshold = 200);
