SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET apply_mutations_on_fly = 0;
SET insert_keeper_fault_injection_probability = 0.0;

DROP TABLE IF EXISTS t_lwu_v1_join_profile_events SYNC;

CREATE TABLE t_lwu_v1_join_profile_events
(
    id UInt64,
    v UInt64
)
ENGINE = MergeTree
ORDER BY cityHash64(id)
SETTINGS
    index_granularity = 256,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    patch_parts_version = 'v1',
    apply_patches_on_merge = 0;

-- Insert two parts and merge so _block_number values interleave inside one data part.
SYSTEM STOP MERGES t_lwu_v1_join_profile_events;
INSERT INTO t_lwu_v1_join_profile_events SELECT number, number FROM numbers(10000);
INSERT INTO t_lwu_v1_join_profile_events SELECT number + 10000, number + 10000 FROM numbers(10000);
SYSTEM START MERGES t_lwu_v1_join_profile_events;
OPTIMIZE TABLE t_lwu_v1_join_profile_events FINAL;

-- Create a V1 patch part touching 10,000 rows so hash-table build and probe both take measurable time.
UPDATE t_lwu_v1_join_profile_events SET v = v + 10 WHERE id % 2 = 0 SETTINGS mutations_sync = 2;

-- Merge the base data part with a new part so the V1 patch switches to Join mode.
INSERT INTO t_lwu_v1_join_profile_events VALUES (20000, 20000);
OPTIMIZE TABLE t_lwu_v1_join_profile_events FINAL;

SELECT count(), sum(v)
FROM t_lwu_v1_join_profile_events
SETTINGS
    log_comment = 'lwu_v1_join_profile_events_select',
    use_query_cache = 0,
    use_query_condition_cache = 0,
    enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['PatchesJoinAppliedInAllReadTasks'] > 0,
    ProfileEvents['PatchesJoinRowsAddedToHashTable'] > 0,
    ProfileEvents['BuildPatchesJoinMicroseconds'] > 0,
    ProfileEvents['ProbePatchesJoinMicroseconds'] > 0
FROM system.query_log
WHERE event_date >= yesterday()
    AND event_time >= now() - 600
    AND type = 'QueryFinish'
    AND is_initial_query
    AND current_database = currentDatabase()
    AND log_comment = 'lwu_v1_join_profile_events_select'
ORDER BY event_time_microseconds DESC
LIMIT 1;

SET system_events_show_zero_values = true;
SELECT event, length(description) >= 10
FROM system.events
WHERE event IN ('BuildPatchesJoinMicroseconds', 'ProbePatchesJoinMicroseconds')
ORDER BY event;

DROP TABLE t_lwu_v1_join_profile_events SYNC;
