-- `varPop`, `varSamp`, `stddevPop` and `stddevSamp` of the GPU aggregation over several batches of one reader. The first batch
-- is aggregated as sorted runs, and only the next ones by the sum of squares of cuDF: into a `streaming_groupby` of few groups,
-- by a hash groupby of many. Every query runs on the GPU and then on the CPU, with the same results in the reference.
-- A build without GPU support runs both on the CPU, so the last query checks the number of batches only where there is a GPU.

SET max_bytes_ratio_before_external_group_by = 0;
SET gpu_aggregation_readers = 1;
SET log_queries = 1;
-- The GPU does not take a read distributed across replicas.
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS gpu_variance_batches;
CREATE TABLE gpu_variance_batches
(
    id UInt64,
    few UInt8,
    many UInt32,
    i32 Int32,
    f32 Float32,
    f64 Float64
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, index_granularity = 8192;

-- The values grow with `number`, so that a batch left out or aggregated twice changes the results.
-- The CPU sums a `Float32` in `Float32`, so `f32` has values whose sums are exact there in any order.
INSERT INTO gpu_variance_batches SELECT
    number,
    number % 3,
    number % 150000,
    toInt32(intDiv(number, 100)) - 1000,
    toFloat32(intDiv(number, 100000)),
    intDiv(number, 1000) / 8
FROM numbers(400000);
OPTIMIZE TABLE gpu_variance_batches FINAL;

-- Batches of at most 200000 bytes, that is of one granule.
SELECT 'few groups, GPU';
SELECT few, round(varPop(f64), 4), round(varSamp(i32), 4), round(stddevPop(i32), 4), round(stddevSamp(f64), 4), round(varPop(f32), 4)
FROM gpu_variance_batches GROUP BY few ORDER BY few
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_batch_bytes = 200000, log_comment = '06443_gpu_variance_few';

SELECT 'few groups, CPU';
SELECT few, round(varPop(f64), 4), round(varSamp(i32), 4), round(stddevPop(i32), 4), round(stddevSamp(f64), 4), round(varPop(f32), 4)
FROM gpu_variance_batches GROUP BY few ORDER BY few
SETTINGS allow_experimental_gpu_aggregation = 0;

-- Batches of about 100000 rows, each of a key of its own: more groups than a `streaming_groupby` is made for.
SELECT 'many groups, GPU';
SELECT count(), round(sum(vp), 2), round(sumIf(vs, isFinite(vs)), 2), round(sum(sp), 2), round(sumIf(ss, isFinite(ss)), 2)
FROM (SELECT many, varPop(f64) AS vp, varSamp(f64) AS vs, stddevPop(f64) AS sp, stddevSamp(f64) AS ss FROM gpu_variance_batches GROUP BY many)
SETTINGS allow_experimental_gpu_aggregation = 1, gpu_aggregation_batch_bytes = 1200000, log_comment = '06443_gpu_variance_many';

SELECT 'many groups, CPU';
SELECT count(), round(sum(vp), 2), round(sumIf(vs, isFinite(vs)), 2), round(sum(sp), 2), round(sumIf(ss, isFinite(ss)), 2)
FROM (SELECT many, varPop(f64) AS vp, varSamp(f64) AS vs, stddevPop(f64) AS sp, stddevSamp(f64) AS ss FROM gpu_variance_batches GROUP BY many)
SETTINGS allow_experimental_gpu_aggregation = 0;

SYSTEM FLUSH LOGS query_log;

SELECT 'several batches on the GPU, if there is one';
SELECT
    log_comment,
    ProfileEvents['GPUAggregationBatches'] >= 2 OR (SELECT value != '1' FROM system.build_options WHERE name = 'USE_GPU')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06443\_gpu\_variance\_%'
    AND event_date >= yesterday()
ORDER BY log_comment, event_time_microseconds DESC
LIMIT 1 BY log_comment;

DROP TABLE gpu_variance_batches;
