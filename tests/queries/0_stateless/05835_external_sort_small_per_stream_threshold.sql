-- External ORDER BY with a `max_bytes_before_external_sort` that is small for the number of sorting streams.

SET max_threads = 4;
SET max_threads_min_free_memory_per_thread = 0;
SET max_block_size = 8192;
SET max_bytes_ratio_before_external_sort = 0;
SET prefer_external_sort_block_bytes = DEFAULT;
SET temporary_files_buffer_size = 1048576;
-- Otherwise the payload is computed after the sort, and only the key is sorted.
SET query_plan_execute_functions_after_sorting = 0;

-- A threshold below the number of streams still spills.
SELECT number FROM numbers_mt(100000) ORDER BY number DESC FORMAT Null
SETTINGS max_bytes_before_external_sort = 1, log_comment = '05835_tiny';

-- Each stream spills runs of the whole threshold, not of a quarter of it.
SELECT cityHash64(number) AS k, randomPrintableASCII(24) AS s FROM numbers_mt(2000000) ORDER BY k FORMAT Null
SETTINGS max_bytes_before_external_sort = 8388608, log_comment = '05835_narrow';

-- About 40 MB in blocks of about 2 MB; the threshold of 4 MiB is 1 MiB per stream before the change,
-- so every block would be spilled as a separate one-block file (about 20 files).
SELECT cityHash64(number) AS k, randomPrintableASCII(1000) AS s FROM numbers_mt(40000) ORDER BY k FORMAT Null
SETTINGS max_block_size = 2048, max_bytes_before_external_sort = 4194304, log_comment = '05835_wide_spilled';

-- The merge of the temporary files sizes its blocks by the sort key as sorted, not as replicated by ARRAY JOIN.
CREATE TABLE replicated_block_sizes (bs UInt64) ENGINE = Memory;
INSERT INTO replicated_block_sizes SELECT blockSize() FROM (
    SELECT s, a FROM (SELECT concat(repeat('x', 1000), toString(number % 10)) AS s, arrayMap(x -> x * 100 + number, range(200)) AS arr FROM numbers(100))
    ARRAY JOIN arr AS a ORDER BY s, a)
SETTINGS max_threads = 1, enable_lazy_columns_replication = 1, query_plan_remove_redundant_sorting = 0,
    prefer_external_sort_block_bytes = 1048576, max_bytes_before_external_sort = 50000, log_comment = '05835_replicated';

-- One sorted run of 8 MB spilled into one file. With a large block byte target, the file is still written in
-- at least 8 blocks, so the final merge holds an eighth of the run per file; each block adds a `Native` header.
SELECT number FROM numbers(1000000) ORDER BY number DESC FORMAT Null
SETTINGS max_threads = 1, max_block_size = 1000000, max_bytes_before_external_sort = 1000000,
    prefer_external_sort_block_bytes = 104857600, log_comment = '05835_run_capped';
SELECT number FROM numbers(1000000) ORDER BY number DESC FORMAT Null
SETTINGS max_threads = 1, max_block_size = 1000000, max_bytes_before_external_sort = 1000000,
    prefer_external_sort_block_bytes = 0, log_comment = '05835_run_single_block';

SYSTEM FLUSH LOGS query_log;

SELECT 'tiny threshold spills', min(ProfileEvents['ExternalSortWritePart']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05835_tiny';

SELECT 'narrow file count', min(ProfileEvents['ExternalSortWritePart']) >= 1 AND max(ProfileEvents['ExternalSortWritePart']) <= 16
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05835_narrow';

SELECT 'wide file count', min(ProfileEvents['ExternalSortWritePart']) >= 1 AND max(ProfileEvents['ExternalSortWritePart']) <= 12
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05835_wide_spilled';

SELECT 'replicated sort key merge block size',
    min(ProfileEvents['ExternalSortWritePart']) > 0 AND (SELECT max(bs) FROM replicated_block_sizes) <= 2048
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05835_replicated';

-- The overhead beyond the 8000000 bytes of data is one block header per block.
SELECT 'spilled run split into blocks',
    (SELECT min(ProfileEvents['ExternalSortWritePart']) = 1 AND max(ProfileEvents['ExternalSortWritePart']) = 1
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05835_run_capped', '05835_run_single_block'))
    AND (SELECT any(ProfileEvents['ExternalSortUncompressedBytes']) - 8000000
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05835_run_capped')
    >= 4 * (SELECT any(ProfileEvents['ExternalSortUncompressedBytes']) - 8000000
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05835_run_single_block');

DROP TABLE replicated_block_sizes;
