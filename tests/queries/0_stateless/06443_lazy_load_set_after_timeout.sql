-- Tags: no-fasttest, no-distributed-cache, no-replicated-database
-- Requires a throttled S3 read without the distributed cache and reattaches an Atomic database.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_set (k UInt64) ENGINE = Set SETTINGS disk = 's3_disk';
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t_set SELECT sipHash64(number) FROM numbers(100000);
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- The first reader times out, but the shared load must finish so the next reader can use the set.
SET max_remote_read_network_bandwidth = 100000, max_read_buffer_size_remote_fs = 65536, use_page_cache_for_disks_without_file_cache = 0;
SET max_execution_time = 2, timeout_overflow_mode = 'throw';
SELECT count() FROM numbers(100000) WHERE sipHash64(number) IN {CLICKHOUSE_DATABASE_1:Identifier}.t_set; -- { serverError TIMEOUT_EXCEEDED }
SELECT count() FROM numbers(100000) WHERE sipHash64(number) IN {CLICKHOUSE_DATABASE_1:Identifier}.t_set;
SET max_execution_time = 0, max_remote_read_network_bandwidth = 0;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
