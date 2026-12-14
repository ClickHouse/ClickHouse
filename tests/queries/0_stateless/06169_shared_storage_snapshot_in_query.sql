-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: the replicas read the table with their own snapshots.

-- With `enable_shared_storage_snapshot_in_query`, the two reads of `events` in one query use the same snapshot.

DROP TABLE IF EXISTS events;
CREATE TABLE events (user_id UInt32, value UInt32) ENGINE = MergeTree ORDER BY user_id;
INSERT INTO events VALUES (1, 100);
INSERT INTO events VALUES (2, 200);

SELECT count() FROM events WHERE user_id = 2
SETTINGS enable_shared_storage_snapshot_in_query = 1, log_comment = 'single_read';

SELECT count() FROM events WHERE (_part, _part_offset) IN (SELECT _part, _part_offset FROM events WHERE user_id = 2)
SETTINGS enable_shared_storage_snapshot_in_query = 1, log_comment = 'two_reads_shared';

SELECT count() FROM events WHERE (_part, _part_offset) IN (SELECT _part, _part_offset FROM events WHERE user_id = 2)
SETTINGS enable_shared_storage_snapshot_in_query = 0, log_comment = 'two_reads_not_shared';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['SharedStorageSnapshotReused']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('single_read', 'two_reads_shared', 'two_reads_not_shared')
ORDER BY log_comment;

DROP TABLE events;
