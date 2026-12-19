-- A JOIN executed partition by partition (`query_plan_join_shard_by_partitions`) has one runtime filter for
-- all the groups of partitions, which is complete when the right side of every group is built. The left
-- side of a group must not be read before that: its rows would pass the filter unfiltered, and the ranges
-- of the primary key which the filter excludes would be read.

SET enable_analyzer = 1;
SET max_threads = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_join_shard_by_pk_ranges = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET join_algorithm = 'hash';
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET query_plan_join_shard_by_partitions = 1;

DROP TABLE IF EXISTS jbp_l;
DROP TABLE IF EXISTS jbp_r;

CREATE TABLE jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY (k, v);
CREATE TABLE jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY w;

-- Four months in both tables. The right table is small, and it has 30 rows of January.
INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 120, number % 1000, number FROM numbers(200000);
INSERT INTO jbp_r SELECT toDate('2026-01-01') + number % 120, number % 10, number FROM numbers(120);

-- The right side of January is built slowly, a third of a second, and the right sides of the other months
-- at once. Without the wait the other groups read their left sides while the filter is not complete.
SELECT count() FROM jbp_l AS l INNER JOIN (SELECT d, k FROM jbp_r WHERE if(toYYYYMM(d) = 202601, sleepEachRow(0.01), 0) = 0) AS r ON l.d = r.d AND l.k = r.k
SETTINGS log_comment = '06000_join_by_partitions_runtime_filter';

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['RuntimeFiltersCreated'] > 0 AS has_runtime_filters,
    ProfileEvents['RuntimeFilterLookupsBeforeBuildFinished'] AS lookups_before_the_filter_is_complete
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06000_join_by_partitions_runtime_filter';

-- The join is sharded: otherwise there is nothing to wait for.
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM jbp_l AS l INNER JOIN (SELECT d, k FROM jbp_r WHERE if(toYYYYMM(d) = 202601, sleepEachRow(0.01), 0) = 0) AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Sharding%';

DROP TABLE jbp_l;
DROP TABLE jbp_r;
