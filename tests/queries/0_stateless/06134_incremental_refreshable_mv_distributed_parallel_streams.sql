-- Tags: zookeeper, atomic-database, shard

-- An incremental refresh from a `Distributed` table with several replicas of a shard, where the shard is read with
-- several parallel streams. Each stream reads its own share of the partitions and must report only the positions in
-- them: a stale position in a partition of another stream would roll the merged cursor back, and the next refresh
-- would append the same rows again.

CREATE TABLE src (p UInt64, a UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/' || currentDatabase() || '/06134_parallel_streams/src', 'r')
    PARTITION BY p ORDER BY a
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE d (p UInt64, a UInt64) ENGINE = Distributed(test_cluster_one_shard_two_replicas, currentDatabase(), src);
CREATE TABLE tgt (p UInt64, a UInt64) ENGINE = MergeTree ORDER BY a;

INSERT INTO src SELECT number, number FROM numbers(16);

CREATE MATERIALIZED VIEW mv
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT p, a FROM d
    SETTINGS prefer_localhost_replica = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0;

SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), uniqExact(a) FROM tgt;

INSERT INTO src SELECT number, number + 100 FROM numbers(16);
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), uniqExact(a) FROM tgt;

-- Nothing new: the refreshes append nothing.
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), uniqExact(a) FROM tgt;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), uniqExact(a) FROM tgt;

DROP TABLE mv;
DROP TABLE tgt;
DROP TABLE d;
DROP TABLE src;
