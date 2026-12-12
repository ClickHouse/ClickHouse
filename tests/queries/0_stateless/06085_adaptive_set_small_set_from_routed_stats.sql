-- Few distinct keys repeated over more input than a small set holds fill a small set once the streams drop the
-- repeats. The streams tracked the bounds of the keys and an estimate of the distinct ones, so the build knows before
-- its fill whether the keys are dense, at least one key in 64 values:
-- - Dense keys set their bits in a bitmap, without a table.
-- - When the bitmap counts fewer keys than the estimate and they are not dense after all, it gives its keys to a
--   table. Here 4,400 keys lie 64.1 values apart, and the estimate of the 4 streams is 4,608.
-- - Keys that the estimate already calls sparse fill a table.
-- Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 65536;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT 'dense', count() FROM numbers(1000000) WHERE number IN (SELECT number % 5000 * 3 FROM numbers_mt(2000000));
SELECT 'not dense after all', count() FROM numbers(1000000) WHERE number IN (SELECT intDiv(number % 4400 * 641, 10) FROM numbers_mt(2000000));
SELECT 'sparse', count() FROM numbers(1000000) WHERE number IN (SELECT number % 5000 * 1000 FROM numbers_mt(2000000));
