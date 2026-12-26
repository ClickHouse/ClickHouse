-- A JOIN executed partition by partition (`query_plan_join_shard_by_partitions`) can spill to disk: every
-- group of partitions has its own join with its share of the threshold, and switches to the external join
-- on its own.

SET enable_analyzer = 1;
SET max_threads = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The other sharding pass takes the joins it can shard first.
SET query_plan_join_shard_by_pk_ranges = 0;
SET join_algorithm = 'hash';
SET max_bytes_ratio_before_external_join = 0;

DROP TABLE IF EXISTS jbp_l;
DROP TABLE IF EXISTS jbp_r;

CREATE TABLE jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY v;
CREATE TABLE jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY w;

-- The left table has months 1..6, the right one 3..8.
INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 181, number % 7, number FROM numbers(40000);
INSERT INTO jbp_r SELECT toDate('2026-03-01') + number % 184, number % 5, number FROM numbers(40000);

SELECT 'a join which may spill is executed by partitions';
-- The order of the sides of a join depends on randomized settings, so the keys of `Sharding` are printed sorted.
SELECT if(explain LIKE '%Algorithm%', extract(explain, 'Algorithm: \\S+'), 'Sharding: ' || arrayStringConcat(arraySort(extractAll(explain, '__table\\d+\\.\\w+')), ', '))
FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Algorithm%' OR explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1, max_bytes_before_external_join = '1G';

SELECT 'results when the groups spill';
-- A threshold as small as this one is not divided between the groups, and the right side of every group is
-- larger: the groups spill.
-- Every query runs with the optimization off and on, the two rows must be equal.
SET max_bytes_before_external_join = 100000;

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1;

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l LEFT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1;

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l RIGHT JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1;

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1;

SELECT count(), sum(cityHash64(l.d, v)) FROM jbp_l AS l LEFT ANTI JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, v)) FROM jbp_l AS l LEFT ANTI JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1;

-- In the order of the left table: a join which keeps this order spills to another external join.
SELECT v, w FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k ORDER BY v, w LIMIT 5
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT v, w FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k ORDER BY v, w LIMIT 5
SETTINGS query_plan_join_shard_by_partitions = 1;

SELECT 'the groups spill on their own';
-- Several joins switch to the external join, one per group, instead of one join for the whole right side.
SELECT count() FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, log_comment = '05999_join_by_partitions_spilling_off' FORMAT Null;
SELECT count() FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, log_comment = '05999_join_by_partitions_spilling_on' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] = 1, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 1
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('05999_join_by_partitions_spilling_off', '05999_join_by_partitions_spilling_on')
ORDER BY log_comment;

SELECT 'the analysis of a join executed by partitions';
-- The report of the join is made of the reports of the joins of the groups: of the groups which spilled,
-- which report what they spilled, and of the groups which did not. The rows of the two sides are of the
-- four months which both tables have. The sides are printed sorted, as their order depends on randomized settings.
-- A runtime filter would take an unknown part of the rows of the left side away before the join.
SELECT arraySort(groupArrayIf(extract(explain, '(?:Left|Right): (?:rows estimated [^·]+ · )?rows ([^·]+) ·'), explain NOT LIKE '%Spill: %')), countIf(explain LIKE '%Spill: %')
FROM (EXPLAIN ANALYZE SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k SETTINGS query_plan_join_shard_by_partitions = 1, enable_join_runtime_filters = 0, max_bytes_before_external_join = '1G')
WHERE explain LIKE '%Left: %' OR explain LIKE '%Right: %' OR explain LIKE '%Spill: %';

SELECT arraySort(groupArrayIf(extract(explain, '(?:Left|Right): (?:rows estimated [^·]+ · )?rows ([^·]+) ·'), explain NOT LIKE '%Spill: %')), countIf(explain LIKE '%Spill: %')
FROM (EXPLAIN ANALYZE SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k SETTINGS query_plan_join_shard_by_partitions = 1, enable_join_runtime_filters = 0)
WHERE explain LIKE '%Left: %' OR explain LIKE '%Right: %' OR explain LIKE '%Spill: %';

DROP TABLE jbp_l;
DROP TABLE jbp_r;

SELECT 'the threshold is divided between the groups';
-- Four months in both tables, a group for a month, and the keys are unique. A side of a group takes about
-- 4.5 MB in memory, a quarter of the threshold. A join spills at a half of its threshold: the group does
-- with its share, which is a quarter of the threshold, and it would not with the whole threshold.
CREATE TABLE jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY v;
CREATE TABLE jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY w;

INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 120, number, number FROM numbers(200000);
INSERT INTO jbp_r SELECT toDate('2026-01-01') + number % 120, number, number FROM numbers(200000);

SET max_bytes_before_external_join = '17Mi';

SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, log_comment = '05999_join_by_partitions_spilling_divided';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 1
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '05999_join_by_partitions_spilling_divided';

DROP TABLE jbp_l;
DROP TABLE jbp_r;
