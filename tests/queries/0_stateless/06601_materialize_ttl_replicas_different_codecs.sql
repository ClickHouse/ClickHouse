-- Tags: zookeeper

-- `ttl.txt` is compared byte for byte between replicas, so the checksum of the data files stored there with
-- the rows-TTL fingerprint must not depend on the compression codec: replicas that compress the same data
-- differently must commit their own merge instead of discarding it and fetching the part.

DROP TABLE IF EXISTS t_ttl_codec_r1 SYNC;
DROP TABLE IF EXISTS t_ttl_codec_r2 SYNC;

CREATE TABLE t_ttl_codec_r1 (id UInt64, d DateTime('UTC'))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_codec', 'r1') ORDER BY id
TTL d + INTERVAL 300 DAY
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '',
         default_compression_codec = 'LZ4', always_fetch_merged_part = 0;
CREATE TABLE t_ttl_codec_r2 (id UInt64, d DateTime('UTC'))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_ttl_codec', 'r2') ORDER BY id
TTL d + INTERVAL 300 DAY
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '',
         default_compression_codec = 'ZSTD(1)', always_fetch_merged_part = 0;

SYSTEM STOP MERGES t_ttl_codec_r1;
SYSTEM STOP MERGES t_ttl_codec_r2;
INSERT INTO t_ttl_codec_r1 SELECT number, toDateTime('2100-01-01', 'UTC') FROM numbers(1000);
INSERT INTO t_ttl_codec_r1 SELECT number + 1000, toDateTime('2100-01-01', 'UTC') FROM numbers(1000);
SYSTEM SYNC REPLICA t_ttl_codec_r2;

SYSTEM START MERGES t_ttl_codec_r1;
OPTIMIZE TABLE t_ttl_codec_r1 FINAL;
SYSTEM START MERGES t_ttl_codec_r2;
SYSTEM SYNC REPLICA t_ttl_codec_r2;

SELECT table, count(), sum(rows) FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_ttl_codec_r%' AND active
GROUP BY table ORDER BY table;

-- The second replica merged the part itself.
SYSTEM FLUSH LOGS part_log;
SELECT event_type, error FROM system.part_log
WHERE database = currentDatabase() AND table = 't_ttl_codec_r2' AND event_type IN ('MergeParts', 'DownloadPart')
    AND part_name = (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_codec_r2' AND active)
ORDER BY event_time_microseconds;

DROP TABLE t_ttl_codec_r1 SYNC;
DROP TABLE t_ttl_codec_r2 SYNC;
