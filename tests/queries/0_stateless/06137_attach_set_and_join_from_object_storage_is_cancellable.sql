-- Tags: no-fasttest, no-distributed-cache
-- no-fasttest: requires the S3 disk (MinIO)
-- no-distributed-cache: reads served by the distributed cache are not throttled by `max_remote_read_network_bandwidth`

-- Loading a Set or Join table from object storage at ATTACH stops when the query is cancelled
-- (here by `max_execution_time`), and the table can be attached again with all its rows.
-- The throttled read would take about 16 seconds if nothing stopped it.

DROP TABLE IF EXISTS t_set;
CREATE TABLE t_set (k UInt64) ENGINE = Set SETTINGS disk = 's3_disk';
INSERT INTO t_set SELECT sipHash64(number) FROM numbers(200000);
DETACH TABLE t_set;

SET max_remote_read_network_bandwidth = 100000, max_read_buffer_size_remote_fs = 65536, use_page_cache_for_disks_without_file_cache = 0;
SET max_execution_time = 1, timeout_overflow_mode = 'throw';
ATTACH TABLE t_set; -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0, max_remote_read_network_bandwidth = 0;

EXISTS TABLE t_set;
ATTACH TABLE t_set;
SELECT count() FROM numbers(200000) WHERE sipHash64(number) IN t_set;
DROP TABLE t_set SYNC;

DROP TABLE IF EXISTS t_join;
CREATE TABLE t_join (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k) SETTINGS disk = 's3_disk';
INSERT INTO t_join SELECT sipHash64(number), number FROM numbers(200000);
DETACH TABLE t_join;

SET max_remote_read_network_bandwidth = 100000;
SET max_execution_time = 1;
ATTACH TABLE t_join; -- { serverError TIMEOUT_EXCEEDED }
SET max_execution_time = 0, max_remote_read_network_bandwidth = 0;

EXISTS TABLE t_join;
ATTACH TABLE t_join;
SELECT count(), sum(v) FROM t_join;
DROP TABLE t_join SYNC;
