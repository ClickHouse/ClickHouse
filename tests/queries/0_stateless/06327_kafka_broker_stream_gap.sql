-- Tags: zookeeper, no-shared-merge-tree

SET enable_streaming_queries = 1;
SET use_skip_indexes_on_data_read = 0;
SET force_primary_key_reverse_order = 0;
SET async_insert = 0;
SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_kafka_broker_stream_gap_a SYNC;
DROP TABLE IF EXISTS t_kafka_broker_stream_gap_b SYNC;

CREATE TABLE t_kafka_broker_stream_gap_a (id UInt64, v String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/kafka_broker_stream_gap', 'a')
ORDER BY id
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

CREATE TABLE t_kafka_broker_stream_gap_b (id UInt64, v String)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/kafka_broker_stream_gap', 'b')
ORDER BY id
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

INSERT INTO t_kafka_broker_stream_gap_a VALUES (10, 'a0'), (11, 'a0b');
SYSTEM SYNC REPLICA t_kafka_broker_stream_gap_b;

SYSTEM STOP FETCHES t_kafka_broker_stream_gap_b;

INSERT INTO t_kafka_broker_stream_gap_a VALUES (20, 'a1'), (21, 'a1b');
INSERT INTO t_kafka_broker_stream_gap_b VALUES (30, 'b2'), (31, 'b2b');

-- Regular SQL on B sees block 0 and local block 2 across the unfetched gap at block 1.
SELECT 'sql_with_gap';
SELECT _block_number, _block_offset, id, v FROM t_kafka_broker_stream_gap_b ORDER BY id;

-- Bounded streaming on B holds at block 0 and must not skip past the missing block 1.
SELECT 'stream_with_gap';
SELECT _block_number, _block_offset, id, v FROM t_kafka_broker_stream_gap_b STREAM BOUNDED;

SYSTEM START FETCHES t_kafka_broker_stream_gap_b;
SYSTEM SYNC REPLICA t_kafka_broker_stream_gap_b;

-- Once block 1 is fetched and synced, bounded streaming replays all blocks in commit order.
SELECT 'stream_after_sync';
SELECT _block_number, _block_offset, id, v FROM t_kafka_broker_stream_gap_b STREAM BOUNDED;

DROP TABLE t_kafka_broker_stream_gap_a SYNC;
DROP TABLE t_kafka_broker_stream_gap_b SYNC;
