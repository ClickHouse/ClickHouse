-- Tags: no-fasttest, no-distributed-cache, no-shared-merge-tree, zookeeper
-- no-fasttest: requires the S3 disk (MinIO)
-- no-distributed-cache: reads served by the distributed cache are not throttled by `max_remote_read_network_bandwidth`
-- no-shared-merge-tree: SharedMergeTree does not load its parts this way

-- An ATTACH of a MergeTree table fails when the query is cancelled (here by `max_execution_time`) while the parts are loaded,
-- and the table can be attached again with all its parts.
-- Loading a part takes at least 9 requests, and each of them counts as 32 KiB against the bandwidth limit,
-- so the throttled load of 5 parts takes at least about 4 seconds.

DROP TABLE IF EXISTS t_attach SYNC;
CREATE TABLE t_attach (p UInt32) ENGINE = MergeTree ORDER BY p PARTITION BY p SETTINGS disk = 's3_disk';
INSERT INTO t_attach SELECT number FROM numbers(5);
DETACH TABLE t_attach;

SET max_remote_read_network_bandwidth = 300000, use_page_cache_for_disks_without_file_cache = 0;
SET max_execution_time = 1, timeout_overflow_mode = 'throw';
ATTACH TABLE t_attach; -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0, max_remote_read_network_bandwidth = 0;

EXISTS TABLE t_attach;
ATTACH TABLE t_attach;
SELECT count() FROM t_attach;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_attach';
DROP TABLE t_attach SYNC;

DROP TABLE IF EXISTS t_attach_replicated SYNC;
CREATE TABLE t_attach_replicated (p UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_attach_replicated', 'r1')
ORDER BY p PARTITION BY p SETTINGS disk = 's3_disk';
INSERT INTO t_attach_replicated SELECT number FROM numbers(5);
DETACH TABLE t_attach_replicated;

SET max_remote_read_network_bandwidth = 300000;
SET max_execution_time = 1;
ATTACH TABLE t_attach_replicated; -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0, max_remote_read_network_bandwidth = 0;

EXISTS TABLE t_attach_replicated;
ATTACH TABLE t_attach_replicated;
SELECT count() FROM t_attach_replicated;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_attach_replicated';
DROP TABLE t_attach_replicated SYNC;
