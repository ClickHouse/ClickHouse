-- A limit of the number of keys that throws (`max_rows_to_group_by` with `group_by_overflow_mode = 'throw'`) does not
-- turn off the aggregation in a lookup table of packed keys and by runs of equal keys (see
-- `use_block_hints_for_aggregation_key_ranges` and `use_block_hints_for_aggregation_key_runs`): it only reads the number
-- of the keys, so it applies as before. The other modes of the limit drop keys, and the aggregation is as without the hints.
-- Every query prints one line or throws.

SET max_block_size = 8192;
SET max_threads = 2;
SET group_by_overflow_mode = 'throw';

-- Keys in a narrow range, at the limit and over it, with and without the adaptive aggregation.
SELECT 1, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 1000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS max_rows_to_group_by = 1000);
SELECT 2, count(), sum(k), sum(c), sum(s) FROM (SELECT toInt64(number % 1000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS max_rows_to_group_by = 1000, enable_adaptive_aggregator = 0);
SELECT 3, count() FROM (SELECT toInt64(number % 1000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS max_rows_to_group_by = 999); -- { serverError TOO_MANY_ROWS }
SELECT 4, count() FROM (SELECT toInt64(number % 1000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS max_rows_to_group_by = 999, enable_adaptive_aggregator = 0); -- { serverError TOO_MANY_ROWS }
SELECT 5, count() FROM (SELECT toInt64(number % 1000) AS k, sum(number) AS s FROM numbers_mt(300000) GROUP BY k SETTINGS max_rows_to_group_by = 10); -- { serverError TOO_MANY_ROWS }

-- Several keys in one packed key.
SELECT 6, count(), sum(a), sum(b), sum(c) FROM (SELECT toInt64(number % 30) AS a, toInt64(number % 20) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS max_rows_to_group_by = 60);
SELECT 7, count() FROM (SELECT toInt64(number % 30) AS a, toInt64(number % 20) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS max_rows_to_group_by = 59); -- { serverError TOO_MANY_ROWS }

-- A thread of the adaptive aggregation counts its keys approximately: the keys of its tables and the keys that it leaves
-- to the merge. The keys of a lookup table are counted once, when the table of the chosen method takes its place:
-- the limit is above the number of the keys by less than a second count of them would exceed it.
SET max_threads = 1;
SELECT 8, count(), sum(k), sum(s) FROM (SELECT toInt64(number % 20000) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 21000);
SELECT 9, count(), sum(k), sum(s) FROM (SELECT toInt64(number % 20000) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 21000, adaptive_aggregator_freeze_threshold = 1000);
SELECT 10, count(), sum(k), sum(s) FROM (SELECT toInt64(number % 20000) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 21000, adaptive_aggregator_freeze_threshold = 1000, adaptive_aggregator_disable_thaw = 1);
SELECT 11, count() FROM (SELECT toInt64(number % 20000) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 15000); -- { serverError TOO_MANY_ROWS }
SELECT 12, count() FROM (SELECT toInt64(number % 20000) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 15000, adaptive_aggregator_freeze_threshold = 1000, adaptive_aggregator_disable_thaw = 1); -- { serverError TOO_MANY_ROWS }

-- The keys of the tables that were written to disk are counted as well.
SELECT 13, count(), sum(k), sum(length(a)) FROM (SELECT toInt64(number % 500) AS k, groupArray(number) AS a FROM numbers(30000) GROUP BY k SETTINGS max_rows_to_group_by = 520, max_bytes_before_external_group_by = 300000, max_bytes_ratio_before_external_group_by = 0);
SELECT 14, count() FROM (SELECT toInt64(number % 500) AS k, groupArray(number) AS a FROM numbers(30000) GROUP BY k SETTINGS max_rows_to_group_by = 400, max_bytes_before_external_group_by = 300000, max_bytes_ratio_before_external_group_by = 0); -- { serverError TOO_MANY_ROWS }

-- Runs of equal keys: in a narrow range (the runs of the packed keys) and in a wide one (the runs of the keys themselves).
SET max_threads = 2;
SELECT 15, count(), sum(k), sum(s) FROM (SELECT intDiv(number, 100) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 3000);
SELECT 16, count() FROM (SELECT intDiv(number, 100) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 2999); -- { serverError TOO_MANY_ROWS }
SELECT 17, count(), sum(k), sum(s) FROM (SELECT intDiv(number, 100) * 1000003 AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 3000);
SELECT 18, count(), sum(k), sum(s) FROM (SELECT intDiv(number, 100) * 1000003 AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 3100, adaptive_aggregator_freeze_threshold = 500, adaptive_aggregator_disable_thaw = 1);
SELECT 19, count() FROM (SELECT intDiv(number, 100) * 1000003 AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 2999); -- { serverError TOO_MANY_ROWS }
SELECT 20, count() FROM (SELECT intDiv(number, 100) * 1000003 AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 2000, adaptive_aggregator_freeze_threshold = 500, adaptive_aggregator_disable_thaw = 1); -- { serverError TOO_MANY_ROWS }
SELECT 21, count(), sum(length(k)), sum(s) FROM (SELECT repeat(toString(intDiv(number, 100)), 2) AS k, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 3000);

-- The modes of the limit that drop keys.
SELECT 22, count() BETWEEN 100 AND 8192, sum(c) BETWEEN 100 AND 300000 FROM (SELECT toInt64(number % 1000) AS k, count() AS c FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 100, group_by_overflow_mode = 'any', max_threads = 1);
SELECT 23, count() BETWEEN 100 AND 8192, sum(c) BETWEEN 100 AND 300000 FROM (SELECT toInt64(number % 1000) AS k, count() AS c FROM numbers(300000) GROUP BY k SETTINGS max_rows_to_group_by = 100, group_by_overflow_mode = 'break', max_threads = 1);
