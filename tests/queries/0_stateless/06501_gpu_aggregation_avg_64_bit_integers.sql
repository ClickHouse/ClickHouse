-- `avg` of `Int64` and `UInt64` of the GPU aggregation, which sums them in 64 bits as the CPU does, with the same wrapped
-- sums in any order: of the hash table of cuco and of cuDF, by `gpu_aggregation_hash_table`, and over several batches of one
-- reader, whose partial results are merged. Every query runs on the GPU and then on the CPU, with the same results in the
-- reference. A build without GPU support runs both on the CPU, so the last query checks the GPU only where there is one.

SET max_bytes_ratio_before_external_group_by = 0;
SET gpu_aggregation_readers = 1;
SET log_queries = 1;
-- The GPU does not take a read distributed across replicas.
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS gpu_avg_64_bounds;
CREATE TABLE gpu_avg_64_bounds
(
    id UInt64,
    g UInt8,
    i Int64,
    u UInt64
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- Of the group 0, both sums wrap around: to -2^63 and to 0. Of the group 1, the sum of `u` has its bit 63 set, and that of
-- `i` is 0. Of the group 2, a sum of `Int64` wraps around below its minimum.
INSERT INTO gpu_avg_64_bounds VALUES
    (0, 0, 4611686018427387904, 9223372036854775808),
    (1, 0, 4611686018427387904, 9223372036854775808),
    (2, 1, 1, 4611686018427387904),
    (3, 1, -1, 4611686018427387904),
    (4, 2, -9223372036854775808, 18446744073709551615),
    (5, 2, -1, 1);

SELECT 'bounds, hash table';
SELECT g, avg(i), avg(u) FROM gpu_avg_64_bounds GROUP BY g ORDER BY g
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_hash_table = 1, log_comment = '06501_gpu_avg_bounds_hash_table';

SELECT 'bounds, cuDF';
SELECT g, avg(i), avg(u) FROM gpu_avg_64_bounds GROUP BY g ORDER BY g
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_hash_table = 0, log_comment = '06501_gpu_avg_bounds_cudf';

SELECT 'bounds, CPU';
SELECT g, avg(i), avg(u) FROM gpu_avg_64_bounds GROUP BY g ORDER BY g
SETTINGS allow_experimental_gpu_aggregation = 0;

DROP TABLE gpu_avg_64_bounds;

DROP TABLE IF EXISTS gpu_avg_64_batches;
CREATE TABLE gpu_avg_64_batches
(
    id UInt64,
    few UInt8,
    many UInt32,
    i Int64,
    u UInt64
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, index_granularity = 8192;

-- Values near the ends of the ranges, whose sums wrap around many times, and which grow with `number`, so that a batch
-- left out or aggregated twice changes the results.
INSERT INTO gpu_avg_64_batches SELECT
    number,
    number % 3,
    number % 150000,
    if(number % 2 = 0, toInt64(9223372036854775807 - number), toInt64(-9223372036854775807 + number * 3)),
    toUInt64(18446744073709551615 - number * 7)
FROM numbers(400000);
OPTIMIZE TABLE gpu_avg_64_batches FINAL;

-- Batches of at most 200000 bytes, that is of a few granules.
SELECT 'few groups, hash table';
SELECT few, avg(i), avg(u) FROM gpu_avg_64_batches GROUP BY few ORDER BY few
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_hash_table = 1, gpu_aggregation_batch_bytes = 200000,
    log_comment = '06501_gpu_avg_few_hash_table';

SELECT 'few groups, cuDF';
SELECT few, avg(i), avg(u) FROM gpu_avg_64_batches GROUP BY few ORDER BY few
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_hash_table = 0, gpu_aggregation_batch_bytes = 200000,
    log_comment = '06501_gpu_avg_few_cudf';

SELECT 'few groups, CPU';
SELECT few, avg(i), avg(u) FROM gpu_avg_64_batches GROUP BY few ORDER BY few
SETTINGS allow_experimental_gpu_aggregation = 0;

-- Batches of about 100000 rows, each of a key of its own. The averages are summed as integers, in any order the same.
SELECT 'many groups, hash table';
SELECT count(), sum(toInt128(ai)), sum(toInt128(au)) FROM (SELECT many, avg(i) AS ai, avg(u) AS au FROM gpu_avg_64_batches GROUP BY many)
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_hash_table = 1, gpu_aggregation_batch_bytes = 2400000,
    log_comment = '06501_gpu_avg_many_hash_table';

SELECT 'many groups, cuDF';
SELECT count(), sum(toInt128(ai)), sum(toInt128(au)) FROM (SELECT many, avg(i) AS ai, avg(u) AS au FROM gpu_avg_64_batches GROUP BY many)
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_hash_table = 0, gpu_aggregation_batch_bytes = 2400000,
    log_comment = '06501_gpu_avg_many_cudf';

SELECT 'many groups, CPU';
SELECT count(), sum(toInt128(ai)), sum(toInt128(au)) FROM (SELECT many, avg(i) AS ai, avg(u) AS au FROM gpu_avg_64_batches GROUP BY many)
SETTINGS allow_experimental_gpu_aggregation = 0;

SYSTEM FLUSH LOGS query_log;

SELECT 'on the GPU, and of several batches, if there is one';
SELECT
    log_comment,
    (ProfileEvents['GPUAggregationRows'] > 0 AND (log_comment LIKE '%bounds%' OR ProfileEvents['GPUAggregationBatches'] >= 2))
        OR (SELECT value != '1' FROM system.build_options WHERE name = 'USE_GPU')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06501\_gpu\_avg\_%'
    AND event_date >= yesterday()
ORDER BY log_comment, event_time_microseconds DESC
LIMIT 1 BY log_comment;

DROP TABLE gpu_avg_64_batches;
