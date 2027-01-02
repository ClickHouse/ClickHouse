-- A source that reads each file with its own single-threaded executor does not take CPU slots for these executors:
-- they run on the threads of the query, which already have slots. Otherwise every open file is one more allocation
-- of the concurrency control, and a query that starts during a read of many files is planned with a single thread.

SET enable_parallel_replicas = 0;

INSERT INTO FUNCTION file(currentDatabase() || '/06192_{_partition_id}.tsv', 'TSV', 'x UInt64')
PARTITION BY x % 20
SELECT number AS x FROM numbers(2000)
SETTINGS engine_file_truncate_on_insert = 1;

SELECT count(), sum(x) FROM file(currentDatabase() || '/06192_*.tsv', 'TSV', 'x UInt64')
SETTINGS max_threads = 4, use_concurrency_control = 1, log_comment = '06192 with concurrency control';

SELECT count(), sum(x) FROM file(currentDatabase() || '/06192_*.tsv', 'TSV', 'x UInt64')
SETTINGS max_threads = 4, use_concurrency_control = 0, log_comment = '06192 without concurrency control';

SYSTEM FLUSH LOGS query_log;

-- The query takes slots only for its own threads, not one more slot for every file. With the concurrency control,
-- one slot of every allocation does not compete for the limit; with the workload scheduler, all slots do.
-- A thread that waits too long for the scheduler gives its slot back and can take a new one, so 4 is not the exact limit.
WITH
    ProfileEvents['ConcurrencyControlSlotsAcquiredNonCompeting'] AS noncompeting_slots,
    ProfileEvents['ConcurrencyControlSlotsAcquired'] + noncompeting_slots AS slots
SELECT
    log_comment,
    ProfileEvents['EngineFileLikeReadFiles'] AS files,
    slots > 0,
    slots <= 8,
    noncompeting_slots <= 1
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Select' AND log_comment LIKE '06192 %'
ORDER BY log_comment;
