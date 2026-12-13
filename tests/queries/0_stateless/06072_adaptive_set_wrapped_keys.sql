-- The build of a set takes only the values that the rows of a single key column hold: the non-default values of a
-- sparse column, with the default value when a row holds it, and the referenced rows of a replicated column. Each
-- query takes one path; every count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS sparse_keys;
CREATE TABLE sparse_keys (k UInt64, s String, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, index_granularity = 8192;
INSERT INTO sparse_keys SELECT if(number % 16 = 0, number, 0), if(number % 16 = 0, toString(number), ''), if(number % 32 = 0, number, NULL)
FROM numbers(1000000);

-- Sparse columns with default rows, without them, of strings, of `Nullable` values, and of keys of 1 byte.
SELECT 'sparse', count() FROM numbers(1000000) WHERE number IN (SELECT k FROM sparse_keys);
SELECT 'sparse without defaults', count() FROM numbers(1000000) WHERE number IN (SELECT k FROM sparse_keys WHERE k != 0);
SELECT 'sparse strings', count() FROM numbers(1000000) WHERE toString(number) IN (SELECT s FROM sparse_keys);
SELECT 'sparse nullable', count() FROM numbers(1000000) WHERE number IN (SELECT n FROM sparse_keys);
SELECT 'sparse keys of 1 byte', count() FROM numbers(1000) WHERE toUInt8(number) IN (SELECT toUInt8(k) FROM sparse_keys);

DROP TABLE sparse_keys;

-- `ARRAY JOIN` repeats the values of a function of the joined rows in a replicated column. An empty array leaves its
-- row out, so the nested column holds values that no row of the set has.
SELECT 'replicated', count() FROM numbers(200000) WHERE toString(number) IN (SELECT toString(number * 2) FROM numbers(100000) ARRAY JOIN range(10) AS a)
SETTINGS enable_lazy_columns_replication = 1;
SELECT 'replicated, rows left out', count() FROM numbers(200000) WHERE toString(number) IN (SELECT toString(number * 2) FROM numbers(100000) ARRAY JOIN range(number % 3) AS a)
SETTINGS enable_lazy_columns_replication = 1;
