-- Tests for enable_join_runtime_filters_index_analysis with filter
-- propogation across multiple tables in the join

-- Pin (randomized in CI): seal-gated reading skips the read-time index analysis by the runtime
-- filter that this test checks.
SET enable_join_seal_gated_reading = 0;

DROP TABLE IF EXISTS mh_fact;
DROP TABLE IF EXISTS mh_d1;
DROP TABLE IF EXISTS mh_d2;
DROP TABLE IF EXISTS mh_d3;

CREATE TABLE mh_fact (dk UInt64, v UInt64) ENGINE = MergeTree ORDER BY dk SETTINGS index_granularity = 16;
CREATE TABLE mh_d1 (dk UInt64, k1 UInt64) ENGINE = MergeTree ORDER BY dk;
CREATE TABLE mh_d2 (k1 UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY k1;
CREATE TABLE mh_d3 (k2 UInt64, tag String) ENGINE = MergeTree ORDER BY k2;

INSERT INTO mh_fact SELECT number, number FROM numbers(2000);
INSERT INTO mh_d1 SELECT number, number FROM numbers(2000);
INSERT INTO mh_d2 SELECT number, number FROM numbers(2000);
INSERT INTO mh_d3 SELECT number, if(number < 64, 'hot', 'cold') FROM numbers(2000);

SET enable_join_runtime_filters = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
-- Under parallel replicas the pruning is split among the replicas, so the per-query counters this
-- test asserts would depend on the coordinator's assignment; pin PR off so the multi-hop pruning
-- assertions are exercised (the ParallelReplicas CI job otherwise forces it on).
SET enable_parallel_replicas = 0;

-- Pin the join order so the chained runtime filters reliably reach mh_fact (otherwise the
-- optimizer may build the fact side and the transferred filter never lands on its primary key).
SET query_plan_join_swap_table = true;
SET allow_statistics_optimize = 0;
-- Runtime filters are only built for hash-family joins; pin the algorithm so a randomized
-- partial_merge/full_sorting_merge (which build no runtime filter) does not disable pruning.
SET join_algorithm = 'hash';
-- Disable cost-based join reordering so the syntactic chain order is preserved; otherwise the
-- reorderer can rearrange the tables and the transferred filter never reaches mh_fact.
SET query_plan_optimize_join_order_limit = 0;
-- mh_d2 and mh_d1 feed the build side of the next join, so a filter on them that disables itself for a
-- while (pass-ratio heuristic) lets unmatched keys into the next filter and mh_fact may lose its pruning.
SET join_runtime_filter_blocks_to_skip_before_reenabling = 0;
-- Pin (randomized in CI): without an exact set the join may take over the Bloom filter, and the dropped stream filter
-- counts its blocks in `RuntimeFilterBlocksSkipped`, which this test expects to stay 0.
SET join_runtime_filter_exact_values_limit = 10000;
-- Pin (randomized in CI): a 1 KiB Bloom filter saturates, and the stream filter that disables itself counts its blocks in
-- `RuntimeFilterBlocksSkipped`.
SET join_runtime_bloom_filter_bytes = 524288;

-- 2-hop: the predicate on mh_d2 is transferred mh_d2 -> mh_d1 -> mh_fact and prunes mh_fact by its primary key.
SELECT count(), sum(f.v)
FROM mh_fact AS f
INNER JOIN mh_d1 ON f.dk = mh_d1.dk
INNER JOIN mh_d2 ON mh_d1.k1 = mh_d2.k1
WHERE mh_d2.k2 < 64
FORMAT Null
SETTINGS log_comment = '04498_mh_2hop';

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['RuntimeFilterGranulesConsidered'] > 0,
    ProfileEvents['RuntimeFilterGranulesDropped'] > 0,
    ProfileEvents['RuntimeFilterBlocksSkipped'] = 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04498_mh_2hop' AND type = 'QueryFinish'
ORDER BY event_time DESC
LIMIT 1;

-- 3-hop: the predicate on mh_d3 is transferred mh_d3 -> mh_d2 -> mh_d1 -> mh_fact.
SELECT count(), sum(f.v)
FROM mh_fact AS f
INNER JOIN mh_d1 ON f.dk = mh_d1.dk
INNER JOIN mh_d2 ON mh_d1.k1 = mh_d2.k1
INNER JOIN mh_d3 ON mh_d2.k2 = mh_d3.k2
WHERE mh_d3.tag = 'hot'
FORMAT Null
SETTINGS log_comment = '04498_mh_3hop';

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['RuntimeFilterGranulesConsidered'] > 0,
    ProfileEvents['RuntimeFilterGranulesDropped'] > 0,
    ProfileEvents['RuntimeFilterBlocksSkipped'] = 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04498_mh_3hop' AND type = 'QueryFinish'
ORDER BY event_time DESC
LIMIT 1;

-- Correctness: the transferred filter must never change results. Verify feature off == on.
SELECT
    (SELECT sum(f.v) FROM mh_fact AS f INNER JOIN mh_d1 ON f.dk = mh_d1.dk INNER JOIN mh_d2 ON mh_d1.k1 = mh_d2.k1 WHERE mh_d2.k2 < 64 SETTINGS enable_join_runtime_filters_index_analysis = 0) =
    (SELECT sum(f.v) FROM mh_fact AS f INNER JOIN mh_d1 ON f.dk = mh_d1.dk INNER JOIN mh_d2 ON mh_d1.k1 = mh_d2.k1 WHERE mh_d2.k2 < 64 SETTINGS enable_join_runtime_filters_index_analysis = 1);
SELECT
    (SELECT sum(f.v) FROM mh_fact AS f INNER JOIN mh_d1 ON f.dk = mh_d1.dk INNER JOIN mh_d2 ON mh_d1.k1 = mh_d2.k1 INNER JOIN mh_d3 ON mh_d2.k2 = mh_d3.k2 WHERE mh_d3.tag = 'hot' SETTINGS enable_join_runtime_filters_index_analysis = 0) =
    (SELECT sum(f.v) FROM mh_fact AS f INNER JOIN mh_d1 ON f.dk = mh_d1.dk INNER JOIN mh_d2 ON mh_d1.k1 = mh_d2.k1 INNER JOIN mh_d3 ON mh_d2.k2 = mh_d3.k2 WHERE mh_d3.tag = 'hot' SETTINGS enable_join_runtime_filters_index_analysis = 1);

DROP TABLE mh_fact;
DROP TABLE mh_d1;
DROP TABLE mh_d2;
DROP TABLE mh_d3;
