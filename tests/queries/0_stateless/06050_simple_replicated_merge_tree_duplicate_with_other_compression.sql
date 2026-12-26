-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The settings of a table are not replicated, so the replicas can compress the data differently.
-- A duplicate of a part that another replica has inserted is stored as that part
-- also if only the compressed data of the parts is different.
--
-- The replicas compress the columns, the marks and the primary key with different codecs.
-- The part is wide and it has no statistics, because otherwise another `default_compression_codec` changes the uncompressed data as well:
-- the marks of a compact part have the offsets of the columns in the compressed file,
-- and the file of statistics is compressed with the codec of the table.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
SETTINGS default_compression_codec = 'LZ4', marks_compression_codec = 'LZ4', primary_key_compression_codec = 'LZ4',
    compress_marks = 1, compress_primary_key = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '';
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key
SETTINGS default_compression_codec = 'ZSTD(3)', marks_compression_codec = 'ZSTD(3)', primary_key_compression_codec = 'ZSTD(3)',
    compress_marks = 1, compress_primary_key = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '';

SELECT 'The data is inserted into one replica, another replica does not fetch it';
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (1, 'a'), (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'The same data is inserted into the replica that does not have it: it is stored as the same part';
INSERT INTO r2 VALUES (1, 'a'), (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;
SELECT table, name, rows FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name;

SELECT 'The files of the part are different on the replicas, and the uncompressed data is the same';
SELECT uniqExact(hash_of_all_files), uniqExact(hash_of_uncompressed_files), uniqExact(uncompressed_hash_of_compressed_files)
FROM system.parts WHERE database = currentDatabase() AND table IN ('r1', 'r2') AND active AND name = 'all_0_0_0';

SELECT 'The same data is inserted into the replicas that have it: it is skipped';
INSERT INTO r1 VALUES (1, 'a'), (2, 'b');
INSERT INTO r2 VALUES (1, 'a'), (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'A new replica fetches the part from any of them';
SYSTEM START FETCHES r2;
CREATE TABLE r3 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY key;
SYSTEM SYNC REPLICA r3;
SELECT 'r3', count(), sum(key) FROM r3;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
