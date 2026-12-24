-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- `query_plan_join_shard_by_partitions` reads the tables partition by partition. The groups of partitions do not depend
-- on the sorting key, so the data parts written with a previous sorting key are read in them as the other parts are.

SET allow_experimental_modify_sorting_key = 1;
SET enable_analyzer = 1;
SET max_threads = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_join_shard_by_pk_ranges = 0;

DROP TABLE IF EXISTS t_modify_key_jbp_l;
DROP TABLE IF EXISTS t_modify_key_jbp_r;

CREATE TABLE t_modify_key_jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY v
SETTINGS merge_parts_with_previous_sorting_key = 0;
CREATE TABLE t_modify_key_jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY w
SETTINGS merge_parts_with_previous_sorting_key = 0;
SYSTEM STOP MERGES t_modify_key_jbp_l;
SYSTEM STOP MERGES t_modify_key_jbp_r;

INSERT INTO t_modify_key_jbp_l SELECT toDate('2026-01-01') + number % 181, number % 7, number FROM numbers(1000);
INSERT INTO t_modify_key_jbp_r SELECT toDate('2026-03-01') + number % 184, number % 5, number FROM numbers(1000);
ALTER TABLE t_modify_key_jbp_l MODIFY ORDER BY (k, v);
INSERT INTO t_modify_key_jbp_l SELECT toDate('2026-01-01') + number % 181, number % 7, number + 1000 FROM numbers(1000);
INSERT INTO t_modify_key_jbp_r SELECT toDate('2026-03-01') + number % 184, number % 5, number + 1000 FROM numbers(1000);

SELECT table, sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_jbp\\_%' AND active GROUP BY ALL ORDER BY ALL;

SELECT 'plan';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_modify_key_jbp_l AS l INNER JOIN t_modify_key_jbp_r AS r ON l.d = r.d)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';

SELECT 'results';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM t_modify_key_jbp_l AS l INNER JOIN t_modify_key_jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM t_modify_key_jbp_l AS l INNER JOIN t_modify_key_jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM t_modify_key_jbp_l AS l FULL JOIN t_modify_key_jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 0, join_algorithm = 'parallel_hash';
SELECT count(), sum(cityHash64(l.d, l.k, v, r.d, r.k, w)) FROM t_modify_key_jbp_l AS l FULL JOIN t_modify_key_jbp_r AS r ON l.d = r.d AND l.k = r.k
SETTINGS query_plan_join_shard_by_partitions = 1, join_algorithm = 'parallel_hash';

DROP TABLE t_modify_key_jbp_l;
DROP TABLE t_modify_key_jbp_r;
