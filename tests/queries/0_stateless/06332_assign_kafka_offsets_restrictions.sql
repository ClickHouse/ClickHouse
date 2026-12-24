-- Tags: zookeeper, no-shared-merge-tree

SET insert_keeper_fault_injection_probability = 0;

CREATE TABLE plain (topic String) ENGINE = MergeTree ORDER BY topic SETTINGS assign_kafka_offsets = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE log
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
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/log', 'a')
PARTITION BY partition_id
ORDER BY (topic, partition_id, inserted_at, batch_id, ordinal)
SETTINGS assign_kafka_offsets = 1, enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE other AS log
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/other', 'a')
PARTITION BY partition_id
ORDER BY (topic, partition_id, inserted_at, batch_id, ordinal)
SETTINGS assign_kafka_offsets = 0, enable_block_number_column = 1, enable_block_offset_column = 1;

-- All replicas must have the setting.
CREATE TABLE log_b AS log
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/log', 'b')
PARTITION BY partition_id
ORDER BY (topic, partition_id, inserted_at, batch_id, ordinal)
SETTINGS assign_kafka_offsets = 0, enable_block_number_column = 1, enable_block_offset_column = 1; -- { serverError METADATA_MISMATCH }

INSERT INTO log (topic, value) SETTINGS async_insert = 0 VALUES ('a', 'x');
INSERT INTO other (topic, value) SETTINGS async_insert = 0 VALUES ('a', 'y');

SELECT 'parts cannot be added';
ALTER TABLE log ATTACH PARTITION 0 FROM other; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE log REPLACE PARTITION 0 FROM other; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE other MOVE PARTITION 0 TO TABLE log; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE log DETACH PARTITION 0;
ALTER TABLE log ATTACH PARTITION 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM log;
SELECT value FROM other;

SELECT 'rows cannot be changed in place';
INSERT INTO log (topic, value) SETTINGS async_insert = 0 VALUES ('a', 'x');
BACKUP TABLE other TO Memory('other') FORMAT Null;
RESTORE TABLE other AS log FROM Memory('other') SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1; -- { serverError CANNOT_RESTORE_TABLE }
UPDATE log SET value = 'z' WHERE 1; -- { serverError SUPPORT_IS_DISABLED, NOT_IMPLEMENTED, BAD_ARGUMENTS }

SELECT 'they can be copied from the table';
ALTER TABLE other ATTACH PARTITION 0 FROM log;
SELECT value FROM other ORDER BY value;
INSERT INTO log SELECT * FROM other;
SELECT count(), uniqExact(batch_id) FROM log;

DROP TABLE log SYNC;
DROP TABLE other SYNC;
