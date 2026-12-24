-- The table of the Kafka protocol endpoint, see `config.d/kafka_protocol.xml`. It serves all tests, so nobody drops it. Every test has its own topic.
CREATE DATABASE IF NOT EXISTS kafka_protocol;
CREATE TABLE IF NOT EXISTS kafka_protocol.log
(
    topic String,
    partition_id Int32,
    batch_id UUID,
    ordinal UInt32,
    timestamp_ms Int64 DEFAULT toUnixTimestamp64Milli(now64(3)),
    inserted_at DateTime64(3, 'UTC'),
    key Nullable(String),
    value Nullable(String),
    headers Array(Tuple(String, Nullable(String)))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/kafka_protocol/log', 'a')
PARTITION BY toDate(inserted_at)
ORDER BY (topic, partition_id, inserted_at, batch_id, ordinal)
SETTINGS assign_kafka_offsets = 1, enable_block_number_column = 1, enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1, part_minmax_index_columns = 'with_block_number_offset';
