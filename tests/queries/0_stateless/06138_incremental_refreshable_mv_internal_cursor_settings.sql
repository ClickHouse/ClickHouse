-- Tags: shard
-- The initiator of an incremental refresh from a `Distributed` table sets the internal settings of the read of each
-- shard, e.g. that the cursor of a shard with several replicas must not depend on the replica. The `SETTINGS` clause
-- of the query is sent to the shards with the query text, so it must not change them.

CREATE TABLE src (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE d (a UInt64) ENGINE = Distributed(test_cluster_one_shard_two_replicas, currentDatabase(), src);
CREATE TABLE tgt (a UInt64) ENGINE = MergeTree ORDER BY a;

CREATE MATERIALIZED VIEW mv1 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT a FROM d SETTINGS prefer_localhost_replica = 0, streaming_cursor_requires_replica_independent_table = 0; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv2 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT a FROM d SETTINGS report_streaming_cursor = 0; -- { serverError BAD_ARGUMENTS }

-- Setting them to the values that the initiator sets anyway changes nothing.
CREATE MATERIALIZED VIEW mv3 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT a FROM d SETTINGS streaming_cursor_requires_replica_independent_table = 1;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'mv%' ORDER BY name;

DROP TABLE mv3;
DROP TABLE tgt;
DROP TABLE d;
DROP TABLE src;
