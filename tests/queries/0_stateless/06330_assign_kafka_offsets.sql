-- Tags: zookeeper, no-shared-merge-tree

SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_kafka_offsets SYNC;

CREATE TABLE t_kafka_offsets
(
    topic String,
    partition_id Int32,
    batch_id UUID,
    ordinal UInt32,
    timestamp_ms Int64,
    inserted_at DateTime64(3, 'UTC'),
    key Nullable(String),
    value Nullable(String),
    headers Array(Tuple(String, Nullable(String)))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kafka_offsets', 'a')
PARTITION BY toDate(inserted_at)
ORDER BY (topic, partition_id, inserted_at, batch_id, ordinal)
SETTINGS assign_kafka_offsets = 1, enable_block_number_column = 1, enable_block_offset_column = 1;

SELECT 'every partition counts from 0, values of the client are replaced';
INSERT INTO t_kafka_offsets (topic, partition_id, ordinal, inserted_at, value) SETTINGS async_insert = 0
    VALUES ('a', 0, 7, '2020-01-01', 'x'), ('b', 0, 7, '2020-01-01', 'y'), ('a', 0, 7, '2020-01-01', 'z'), ('a', 1, 7, '2020-01-01', 'v');
SELECT topic, partition_id, ordinal, value, inserted_at > now() - INTERVAL 1 HOUR FROM t_kafka_offsets ORDER BY ALL;
SELECT uniqExact(batch_id), uniqExact(inserted_at), abs(dateDiff('second', UUIDv7ToDateTime(any(batch_id)), any(inserted_at))) <= 1 FROM t_kafka_offsets;
TRUNCATE TABLE t_kafka_offsets;

SELECT 'only a token makes duplicates';
INSERT INTO t_kafka_offsets (topic, value) SETTINGS async_insert = 0 VALUES ('a', 'same');
INSERT INTO t_kafka_offsets (topic, value) SETTINGS async_insert = 0 VALUES ('a', 'same');
INSERT INTO t_kafka_offsets (topic, value) SETTINGS async_insert = 0, insert_deduplication_token = 't' VALUES ('a', 'token');
INSERT INTO t_kafka_offsets (topic, value) SETTINGS async_insert = 0, insert_deduplication_token = 't' VALUES ('a', 'token');
SELECT value, count(), uniqExact(_block_number) FROM t_kafka_offsets GROUP BY value ORDER BY value;

ALTER TABLE t_kafka_offsets MODIFY SETTING assign_kafka_offsets = 0; -- { serverError READONLY_SETTING }
DROP TABLE t_kafka_offsets SYNC;

SELECT 'the columns are checked';
CREATE TABLE t_kafka_offsets (topic String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kafka_offsets_2', 'a') ORDER BY topic SETTINGS assign_kafka_offsets = 1;
INSERT INTO t_kafka_offsets SETTINGS async_insert = 0 VALUES ('a'); -- { serverError INCORRECT_DATA }
DROP TABLE t_kafka_offsets SYNC;
