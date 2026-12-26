-- The choices that the aggregation makes by the properties of the blocks (narrow ranges of the keys, runs of equal keys),
-- found in the blocks themselves, must not change the results.
-- Every query prints one line: the number of groups and the sums over the groups.

-- Several blocks in several threads: the choice is made by the first block and is revised by the next ones,
-- and the states of the threads are merged.
SET max_block_size = 8192;
SET max_threads = 2;

-- One key with a narrow range in a wide type; at the bounds of the types; negative.
SELECT 1, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(2000 + number % 27) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 2, count(), sum(c), sum(s), min(k), max(k) FROM (SELECT toUInt64(18446744073709551000 + number % 600) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 3, count(), sum(c), sum(s), min(k), max(k) FROM (SELECT toInt64(-9223372036854775808 + number % 300) AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);
SELECT 4, count(), sum(k), sum(c), sum(s), sum(m) FROM (SELECT toInt32(number % 200 - 100) AS k, count() AS c, sum(number) AS s, max(number) AS m FROM numbers(100000) GROUP BY k);
SELECT 5, count(), sum(toUInt32(k)), sum(c), sum(s) FROM (SELECT toDate('2020-01-01') + number % 400 AS k, count() AS c, sum(number) AS s FROM numbers(100000) GROUP BY k);

-- Several keys.
SELECT 6, count(), sum(a), sum(b), sum(c), sum(n), sum(s) FROM (SELECT toInt64(number % 10) AS a, toInt64(100 + number % 20) AS b, toInt64(-5 + number % 10) AS c, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b, c);
SELECT 7, count(), sum(a), sum(toUInt32(d)), sum(n), sum(u) FROM (SELECT toUInt16(number % 300) AS a, toDate('2020-01-01') + number % 7 AS d, count() AS n, uniqExact(number % 1000) AS u FROM numbers(100000) GROUP BY a, d);
SELECT 8, count(), sum(n), sum(s) FROM (SELECT toInt64(-9223372036854775808 + number % 3) AS a, toUInt64(18446744073709551615 - number % 4) AS b, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b);
SELECT 9, count(), sum(a), sum(n) FROM (SELECT toInt64(number % 5) AS a, toInt64(7) AS b, count() AS n FROM numbers(100000) GROUP BY a, b);

-- The range grows from block to block: the packed keys get more bits, and then do not fit.
SELECT 10, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 100)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 11, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(intDiv(number, 3)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 12, count(), sum(k), sum(m), sum(s) FROM (SELECT toInt64(if(number < 250000, number % 100, number)) AS k, toInt64(number % 3) AS m, sum(number) AS s FROM numbers(300000) GROUP BY k, m);

-- Runs of equal keys: numbers, strings, several keys, a lone count, short runs, runs only in a part of the data.
SELECT 13, count(), sum(k), sum(s), sum(m) FROM (SELECT intDiv(number, 1000) AS k, sum(number) AS s, max(number) AS m FROM numbers(300000) GROUP BY k);
SELECT 14, count(), sum(c), sum(s) FROM (SELECT toString(intDiv(number, 500)) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 15, count(), sum(c), sum(s), sum(u) FROM (SELECT toString(intDiv(number, 500)) AS k, toInt64(intDiv(number, 1000)) AS m, count() AS c, sum(number) AS s, uniqExact(number % 100) AS u FROM numbers(300000) GROUP BY k, m);
SELECT 16, count(), sum(k), sum(c) FROM (SELECT intDiv(number, 1000) AS k, count() AS c FROM numbers(300000) GROUP BY k);
SELECT 17, count(), sum(k), sum(s) FROM (SELECT intDiv(number, 3) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 18, count(), sum(k), sum(s) FROM (SELECT if(number % 20000 < 10000, intDiv(number, 1000), number) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k);
SELECT 19, count(), sum(c), sum(length(a)) FROM (SELECT toInt64(intDiv(number, 1000) % 50) AS k, count() AS c, arraySort(groupArray(number % 3)) AS a FROM numbers(300000) GROUP BY k);

-- The table of the packed keys gives way when the aggregation writes to disk or converts to the two-level tables.
SELECT 20, count(), sum(k), sum(m), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, toInt64(intDiv(number, 2000)) AS m, count() AS c, sum(number) AS s FROM numbers(16000) GROUP BY k, m SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_threads = 1);
SELECT 21, count(), sum(k), sum(m), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, toInt64(intDiv(number, 30000)) AS m, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k, m SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1);
SELECT 22, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 50) AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k WITH TOTALS);
SELECT 23, count(), sum(k), sum(c) FROM (SELECT toInt64(number % 50) AS k, count() AS c FROM numbers(0) GROUP BY k);

-- Only one kind of the choices.
SET use_block_hints_for_aggregation_key_runs = 0;
SELECT 24, count(), sum(a), sum(b), sum(c), sum(n), sum(s) FROM (SELECT toInt64(number % 10) AS a, toInt64(100 + number % 20) AS b, toInt64(-5 + number % 10) AS c, count() AS n, sum(number) AS s FROM numbers(100000) GROUP BY a, b, c);
SET use_block_hints_for_aggregation_key_runs = 1;
SET use_block_hints_for_aggregation_key_ranges = 0;
SELECT 25, count(), sum(k), sum(s), sum(m) FROM (SELECT intDiv(number, 1000) AS k, sum(number) AS s, max(number) AS m FROM numbers(300000) GROUP BY k);
