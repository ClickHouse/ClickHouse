-- Tags: no-fasttest
-- Tag no-fasttest: Depends on AWS

-- The fixture was written by ClickHouse 26.8 with PARTITION BY (icebergTruncate(10, i32), icebergTruncate(100, i64)).
-- Before 26.9 a negative source value got a partition value that is not a multiple of the width
-- (-1 -> -6 instead of -10), so the table cannot be produced by a current server.

DROP TABLE IF EXISTS t_legacy;
CREATE TABLE t_legacy ENGINE = IcebergS3(s3_conn, filename = 'iceberg_truncate_negative_legacy');

SELECT partition FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_legacy' ORDER BY partition;

-- Each row: both pruning layers on, only per-file partition pruning, no partition pruning.
SELECT 'i32 = -1',
    (SELECT count() FROM t_legacy WHERE i32 = -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i32 = -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i32 = -1 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i32 = -3',
    (SELECT count() FROM t_legacy WHERE i32 = -3 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i32 = -3 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i32 = -3 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i32 = -12',
    (SELECT count() FROM t_legacy WHERE i32 = -12 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i32 = -12 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i32 = -12 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i32 BETWEEN -5 AND -1',
    (SELECT count() FROM t_legacy WHERE i32 BETWEEN -5 AND -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i32 BETWEEN -5 AND -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i32 BETWEEN -5 AND -1 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i32 IN (-1, -12)',
    (SELECT count() FROM t_legacy WHERE i32 IN (-1, -12) SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i32 IN (-1, -12) SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i32 IN (-1, -12) SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i64 = -1',
    (SELECT count() FROM t_legacy WHERE i64 = -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i64 = -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i64 = -1 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i64 = -150',
    (SELECT count() FROM t_legacy WHERE i64 = -150 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i64 = -150 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i64 = -150 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'i32 = 23',
    (SELECT count() FROM t_legacy WHERE i32 = 23 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE i32 = 23 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE i32 = 23 SETTINGS use_iceberg_partition_pruning = 0);
-- A decreasing function of the key reverses the range that a legacy value is checked as.
SELECT '-icebergTruncate(10, i32) > 5',
    (SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) > 5 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) > 5 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) > 5 SETTINGS use_iceberg_partition_pruning = 0);
SELECT '-icebergTruncate(10, i32) IN (10, 20)',
    (SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) IN (10, 20) SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) IN (10, 20) SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) IN (10, 20) SETTINGS use_iceberg_partition_pruning = 0);

-- A spec-valid key still skips every other manifest.
SELECT count() FROM t_legacy WHERE i32 = 23
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1, log_comment = '05366_spec_value_probe';

-- Per-file partition pruning checks a legacy value as both multiples around it and still uses the other fields
-- of its entry: i32 = -1 skips {0, -16} and {20, 200}, i32 = 23 every entry but {20, 200}.
-- A summary is not widened past a spec value.
SELECT count() FROM t_legacy WHERE i32 = -1
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0, log_comment = '05366_file_probe';
SELECT count() FROM t_legacy WHERE i32 = 23
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0, log_comment = '05366_file_candidates_probe';
SELECT count() FROM t_legacy WHERE i32 = 33
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1, log_comment = '05366_list_probe';
-- A decreasing function of the key skips {20, 200} and {0, -16}, whose i64 value is a legacy one.
SELECT count() FROM t_legacy WHERE -icebergTruncate(10, i32) > 5
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0, log_comment = '05366_decreasing_probe';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['IcebergPartitionPrunedManifestFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_spec_value_probe';
SELECT ProfileEvents['IcebergPartitionPrunedFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_file_probe';
SELECT ProfileEvents['IcebergPartitionPrunedFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_file_candidates_probe';
SELECT ProfileEvents['IcebergPartitionPrunedManifestFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_list_probe';
SELECT ProfileEvents['IcebergPartitionPrunedFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_decreasing_probe';

DROP TABLE t_legacy;

SET allow_insert_into_iceberg = 1;

-- The same writer with iceberg_format_version = 3, rows -1 and -2, both in partition {-6}. Mutations of a
-- format-version 3 table write deletion vectors, which keep the stored partition value of their data file, so
-- they are allowed. They run on a copy of the fixture.
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_v3/' || currentDatabase() || '/data/data-48d36111-df0e-4314-a3ea-65e76470bdf8.parquet', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_v3/data/data-48d36111-df0e-4314-a3ea-65e76470bdf8.parquet', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_v3/' || currentDatabase() || '/metadata/333b23fc-9805-4e24-891d-afdfd1e6dae8.avro', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_v3/metadata/333b23fc-9805-4e24-891d-afdfd1e6dae8.avro', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_v3/' || currentDatabase() || '/metadata/snap-878245368363776918-3-7fddebb2-0846-4231-aa33-ae08d0604cd1.avro', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_v3/metadata/snap-878245368363776918-3-7fddebb2-0846-4231-aa33-ae08d0604cd1.avro', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_v3/' || currentDatabase() || '/metadata/v1.metadata.json', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_v3/metadata/v1.metadata.json', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_v3/' || currentDatabase() || '/metadata/v2.metadata.json', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_v3/metadata/v2.metadata.json', format = 'RawBLOB');

DROP TABLE IF EXISTS t_v3;
CREATE TABLE t_v3 ENGINE = IcebergS3(s3_conn, filename = '05366_v3/' || currentDatabase());
ALTER TABLE t_v3 DELETE WHERE k = -1;
-- A Replicated database runs the ALTER once per shard on the same files, so a second run must match no rows.
ALTER TABLE t_v3 UPDATE v = 'x' WHERE k = -2 AND v != 'x';
SELECT k, v FROM t_v3 ORDER BY k SETTINGS use_iceberg_partition_pruning = 0;
SELECT 'v3 k = -2',
    (SELECT count() FROM t_v3 WHERE k = -2 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_v3 WHERE k = -2 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_v3 WHERE k = -2 SETTINGS use_iceberg_partition_pruning = 0);
SELECT content, partition FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_v3' ORDER BY content, partition;
DROP TABLE t_v3;

-- The same writer, then the two manifests were merged into one by OPTIMIZE TABLE ... MANIFEST with
-- iceberg_insert_single_manifest_for_all_partitions = 1: partitions {-9223372036854775806} (i64 = -9223372036854775806)
-- and {0} (i64 = 5). The spec value of the first row wraps to 9223372036854775806.
DROP TABLE IF EXISTS t_compacted;
CREATE TABLE t_compacted ENGINE = IcebergS3(s3_conn, filename = 'iceberg_truncate_negative_legacy_compacted');
SELECT 'compacted i64 = -9223372036854775806',
    (SELECT count() FROM t_compacted WHERE i64 = -9223372036854775806 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_compacted WHERE i64 = -9223372036854775806 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_compacted WHERE i64 = -9223372036854775806 SETTINGS use_iceberg_partition_pruning = 0);
SELECT 'compacted icebergTruncate(10, i64) = 9223372036854775806',
    (SELECT count() FROM t_compacted WHERE icebergTruncate(10, i64) = 9223372036854775806 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_compacted WHERE icebergTruncate(10, i64) = 9223372036854775806 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_compacted WHERE icebergTruncate(10, i64) = 9223372036854775806 SETTINGS use_iceberg_partition_pruning = 0);
DROP TABLE t_compacted;

-- The same writer with PARTITION BY (icebergTruncate(10, a), ..., icebergTruncate(10, e), icebergBucket(2, k)),
-- rows a = b = c = d = e = -1 and k = 0 / 3: partitions {-6, -6, -6, -6, -6, 0} and {-6, -6, -6, -6, -6, 1}.
-- However many legacy fields an entry has, its bucket field still skips it, also through a function without
-- monotonicity information.
DROP TABLE IF EXISTS t_many;
CREATE TABLE t_many ENGINE = IcebergS3(s3_conn, filename = 'iceberg_truncate_negative_legacy_many');
SELECT 'many a = -1',
    (SELECT count() FROM t_many WHERE a = -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_many WHERE a = -1 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_many WHERE a = -1 SETTINGS use_iceberg_partition_pruning = 0);
SELECT count() FROM t_many WHERE icebergBucket(2, k) = 1
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0, log_comment = '05366_many_fields_probe';
SELECT count() FROM t_many WHERE cityHash64(icebergBucket(2, k)) = cityHash64(toInt32(1))
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0, log_comment = '05366_many_hash_probe';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['IcebergPartitionPrunedFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_many_fields_probe';
SELECT ProfileEvents['IcebergPartitionPrunedFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_many_hash_probe';
DROP TABLE t_many;

-- The same writer with PARTITION BY (icebergTruncate(10, a), icebergTruncate(10, n)), row a = -1, n = NULL:
-- partition {-6, NULL}, which is checked by the key over Nullable inputs.
DROP TABLE IF EXISTS t_null;
CREATE TABLE t_null ENGINE = IcebergS3(s3_conn, filename = 'iceberg_truncate_negative_legacy_null');
SELECT 'null -icebergTruncate(10, a) > 5',
    (SELECT count() FROM t_null WHERE -icebergTruncate(10, a) > 5 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_null WHERE -icebergTruncate(10, a) > 5 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_null WHERE -icebergTruncate(10, a) > 5 SETTINGS use_iceberg_partition_pruning = 0);
SELECT count() FROM t_null WHERE -icebergTruncate(10, a) > 15
SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0, log_comment = '05366_null_probe';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['IcebergPartitionPrunedFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_null_probe';
DROP TABLE t_null;

-- A format-version 2 position delete takes the partition value that its data file records, so it pairs with {-6, NULL}.
-- It runs on a copy of the fixture.
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_null/' || currentDatabase() || '/data/data-1004fe78-e38e-423d-b17c-adc49328e3ff.parquet', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_null/data/data-1004fe78-e38e-423d-b17c-adc49328e3ff.parquet', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_null/' || currentDatabase() || '/metadata/abc6002b-9324-4789-b3a8-7b46c21c644f.avro', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_null/metadata/abc6002b-9324-4789-b3a8-7b46c21c644f.avro', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_null/' || currentDatabase() || '/metadata/snap-764581036351526607-2-3595f5e4-f451-4abd-a191-b797dd34b28f.avro', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_null/metadata/snap-764581036351526607-2-3595f5e4-f451-4abd-a191-b797dd34b28f.avro', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_null/' || currentDatabase() || '/metadata/v1.metadata.json', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_null/metadata/v1.metadata.json', format = 'RawBLOB');
INSERT INTO FUNCTION s3(s3_conn, filename = '05366_null/' || currentDatabase() || '/metadata/v2.metadata.json', format = 'RawBLOB')
SELECT * FROM s3(s3_conn, filename = 'iceberg_truncate_negative_legacy_null/metadata/v2.metadata.json', format = 'RawBLOB');

DROP TABLE IF EXISTS t_null_copy;
CREATE TABLE t_null_copy ENGINE = IcebergS3(s3_conn, filename = '05366_null/' || currentDatabase());
ALTER TABLE t_null_copy DELETE WHERE a = -1;
SELECT count() FROM t_null_copy SETTINGS use_iceberg_partition_pruning = 0;
SELECT content, partition FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_null_copy' ORDER BY content, partition;
DROP TABLE t_null_copy;

-- A current server stores truncate(10, INT64_MIN) as a positive value that is not a multiple of 10
-- (the subtraction wraps). That is a spec value, so it must not be taken for a legacy one.
DROP TABLE IF EXISTS t_wrap;
CREATE TABLE t_wrap (i64 Int64)
ENGINE = IcebergS3(s3_conn, filename = '05366_wrap/' || currentDatabase())
PARTITION BY icebergTruncate(10, i64);
INSERT INTO t_wrap VALUES (-9223372036854775808), (-1), (5);

SELECT partition FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_wrap' ORDER BY partition;
SELECT 'i64 = INT64_MIN',
    (SELECT count() FROM t_wrap WHERE i64 = -9223372036854775808 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 1),
    (SELECT count() FROM t_wrap WHERE i64 = -9223372036854775808 SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_manifest_list_partition_pruning = 0),
    (SELECT count() FROM t_wrap WHERE i64 = -9223372036854775808 SETTINGS use_iceberg_partition_pruning = 0);

DROP TABLE t_wrap;
