-- Tags: no-fasttest, no-distributed-cache, no-shared-merge-tree, zookeeper
-- no-fasttest: requires the S3 disk (MinIO)
-- no-distributed-cache: reads served by the distributed cache are not throttled by `max_remote_read_network_bandwidth`
-- no-shared-merge-tree: SharedMergeTree does not load its parts this way

-- Loading the parts of a MergeTree table at ATTACH stops when the query is cancelled
-- (here by `max_execution_time`), and the table can be attached again with all its parts.
-- Loading a part takes at least 10 requests, and each of them counts as 32 KiB against the bandwidth limit,
-- so the throttled load would take about 8 seconds if nothing stopped it.

DROP TABLE IF EXISTS t_attach SYNC;
CREATE TABLE t_attach (p UInt32) ENGINE = MergeTree ORDER BY p PARTITION BY p SETTINGS disk = 's3_disk';
INSERT INTO t_attach SELECT number FROM numbers(200) SETTINGS max_partitions_per_insert_block = 0;
DETACH TABLE t_attach;

SET max_remote_read_network_bandwidth = 8000000, use_page_cache_for_disks_without_file_cache = 0;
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
INSERT INTO t_attach_replicated SELECT number FROM numbers(200) SETTINGS max_partitions_per_insert_block = 0;
DETACH TABLE t_attach_replicated;

SET max_remote_read_network_bandwidth = 8000000;
SET max_execution_time = 1;
ATTACH TABLE t_attach_replicated; -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0, max_remote_read_network_bandwidth = 0;

EXISTS TABLE t_attach_replicated;
ATTACH TABLE t_attach_replicated;
SELECT count() FROM t_attach_replicated;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_attach_replicated';
DROP TABLE t_attach_replicated SYNC;
