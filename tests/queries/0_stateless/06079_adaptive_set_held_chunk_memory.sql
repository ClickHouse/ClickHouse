-- Chunks of one constant key take more memory than the bytes of their columns. A held chunk counts its objects too,
-- so the build stops holding chunks long before they exceed a small memory limit.

SET enable_adaptive_set = 1, max_threads = 1, max_block_size = 1;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

SELECT count() FROM numbers(1) WHERE number IN (SELECT toUInt64(0) FROM numbers(300000))
SETTINGS max_memory_usage = 16000000, max_untracked_memory = 0;
