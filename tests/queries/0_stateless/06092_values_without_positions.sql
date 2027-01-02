-- The values of a key column without their rows (`IColumn::getValuesWithoutPositions`): a constant key of the
-- subquery of an adaptive set, and the replicated column of an `ARRAY JOIN` under the radix partitioning of
-- `uniqExact`, with and without rows of the nested column that no index references.

SELECT 'constant key', count() FROM numbers(10) WHERE number IN (SELECT toUInt64(5) FROM numbers_mt(100000))
SETTINGS enable_adaptive_set = 1, max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

SELECT 'replicated', uniqExact(toString(number * 2)) FROM numbers_mt(100000) ARRAY JOIN range(10) AS a
SETTINGS enable_lazy_columns_replication = 1, optimize_uniq_exact_radix_partitioning = 1, max_threads = 4;
SELECT 'replicated, rows left out', uniqExact(toString(number)) FROM numbers_mt(100000) ARRAY JOIN range(number % 3) AS a
SETTINGS enable_lazy_columns_replication = 1, optimize_uniq_exact_radix_partitioning = 1, max_threads = 4;
