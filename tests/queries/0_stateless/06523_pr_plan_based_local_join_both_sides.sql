-- When plan-based parallel replicas do not ship a join, it runs on the initiator, so both of its sides can be distributed,
-- each as its own plan fragment. Previously only one side was, and the initiator read and aggregated the other one alone.
-- https://github.com/ClickHouse/ClickHouse/issues/144509

DROP TABLE IF EXISTS t_ev;
DROP TABLE IF EXISTS t_dim;

CREATE TABLE t_ev (k UInt64, g UInt64, y UInt16) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE t_dim (g UInt64, name String) ENGINE = MergeTree ORDER BY g SETTINGS index_granularity = 1024;
INSERT INTO t_ev SELECT number, number % 1000, 2017 + number % 3 FROM numbers(100000);
INSERT INTO t_dim SELECT number, 'n' || toString(number) FROM numbers(1500);

CREATE VIEW v_inner AS
SELECT g, n, o FROM (SELECT g, count() AS n FROM t_ev WHERE y = 2019 GROUP BY g) AS a
ALL INNER JOIN (SELECT g, count() AS o FROM t_ev WHERE y = 2018 AND g < 700 GROUP BY g) AS b USING (g);

CREATE VIEW v_left AS
SELECT g, n, o FROM (SELECT g, count() AS n FROM t_ev WHERE y = 2019 GROUP BY g) AS a
ALL LEFT JOIN (SELECT g, count() AS o FROM t_ev WHERE y = 2018 AND g < 700 GROUP BY g) AS b USING (g);

CREATE VIEW v_right AS
SELECT g, n, o FROM (SELECT g, count() AS n FROM t_ev WHERE y = 2019 AND g < 700 GROUP BY g) AS a
ALL RIGHT JOIN (SELECT g, count() AS o FROM t_ev WHERE y = 2018 GROUP BY g) AS b USING (g);

CREATE VIEW v_three AS
SELECT a.g AS g, n, o * 1000 + p AS o FROM (SELECT g, count() AS n FROM t_ev WHERE y = 2019 GROUP BY g) AS a
ALL INNER JOIN (SELECT g, count() AS o FROM t_ev WHERE y = 2018 GROUP BY g) AS b ON a.g = b.g
ALL INNER JOIN (SELECT g, count() AS p FROM t_ev WHERE y = 2017 AND g < 700 GROUP BY g) AS c ON a.g = c.g;

CREATE VIEW v_distinct AS
SELECT g, n, 0 AS o FROM (SELECT g, count() AS n FROM t_ev GROUP BY g) AS a
ALL INNER JOIN (SELECT DISTINCT g FROM t_ev WHERE g < 700) AS b USING (g);

CREATE VIEW v_limit AS
SELECT g, n, 0 AS o FROM (SELECT g, count() AS n FROM t_ev GROUP BY g) AS a
ALL INNER JOIN (SELECT g FROM t_dim ORDER BY g LIMIT 10) AS b USING (g);

CREATE VIEW v_join_inside AS
SELECT g, n, length(name) AS o FROM (SELECT g, count() AS n FROM t_ev GROUP BY g) AS a
ALL INNER JOIN (SELECT g, any(name) AS name FROM t_ev ALL INNER JOIN t_dim USING (g) GROUP BY g) AS b USING (g);

-- Nothing makes the rows of `t_dim` fewer on the replicas, so distributing it would only send them all over the network.
CREATE VIEW v_plain_table AS
SELECT g, n, length(name) AS o FROM (SELECT g, count() AS n FROM t_ev GROUP BY g) AS a
ALL INNER JOIN t_dim USING (g);

-- This join is shipped. Every replica needs the whole other side, so that side must not be split.
CREATE VIEW v_shipped_join AS
SELECT g, n, length(name) AS o FROM t_dim
ALL INNER JOIN (SELECT g, count() AS n FROM t_ev GROUP BY g) AS b USING (g);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0, enable_join_runtime_filters = 1,
    join_runtime_filter_min_probe_rows = 0;

SELECT 'the number of plan fragments';
SELECT 'inner', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_inner);
SELECT 'left', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_left);
SELECT 'right', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_right);
SELECT 'three', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_three);
SELECT 'distinct', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_distinct);
SELECT 'limit', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_limit);
SELECT 'join_inside', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_join_inside);
SELECT 'plain_table', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_plain_table);
SELECT 'shipped_join', countIf(explain LIKE '%ReadFromParallelReplicas%') FROM (EXPLAIN SELECT * FROM v_shipped_join);

-- The initiator builds the runtime filter from the rows of all replicas, so the filter is not built inside a fragment.
SELECT 'runtime filter is built above the fragment';
WITH groupArray(explain) AS e, arrayFirstIndex(x -> x LIKE '%BuildRuntimeFilter%', e) AS build
SELECT 'inner', build > 0, arrayExists(x -> x LIKE '%ReadFromParallelReplicas%', arraySlice(e, build + 1))
FROM (EXPLAIN SELECT * FROM v_inner SETTINGS parallel_replicas_local_plan = 0);
WITH groupArray(explain) AS e, arrayFirstIndex(x -> x LIKE '%BuildRuntimeFilter%', e) AS build
SELECT 'distinct', build > 0, arrayExists(x -> x LIKE '%ReadFromParallelReplicas%', arraySlice(e, build + 1))
FROM (EXPLAIN SELECT * FROM v_distinct SETTINGS parallel_replicas_local_plan = 0);

SELECT 'results, parallel_replicas_local_plan = 0';
SET parallel_replicas_local_plan = 0;
SELECT 'inner', count(), sum(g), sum(n), sum(o) FROM v_inner;
SELECT 'left', count(), sum(g), sum(n), sum(o) FROM v_left;
SELECT 'right', count(), sum(g), sum(n), sum(o) FROM v_right;
SELECT 'three', count(), sum(g), sum(n), sum(o) FROM v_three;
SELECT 'distinct', count(), sum(g), sum(n), sum(o) FROM v_distinct;
SELECT 'limit', count(), sum(g), sum(n), sum(o) FROM v_limit;
SELECT 'join_inside', count(), sum(g), sum(n), sum(o) FROM v_join_inside;
SELECT 'plain_table', count(), sum(g), sum(n), sum(o) FROM v_plain_table;
SELECT 'shipped_join', count(), sum(g), sum(n), sum(o) FROM v_shipped_join;

SELECT 'results, parallel_replicas_local_plan = 1';
SET parallel_replicas_local_plan = 1;
SELECT 'inner', count(), sum(g), sum(n), sum(o) FROM v_inner;
SELECT 'left', count(), sum(g), sum(n), sum(o) FROM v_left;
SELECT 'right', count(), sum(g), sum(n), sum(o) FROM v_right;
SELECT 'three', count(), sum(g), sum(n), sum(o) FROM v_three;
SELECT 'distinct', count(), sum(g), sum(n), sum(o) FROM v_distinct;
SELECT 'limit', count(), sum(g), sum(n), sum(o) FROM v_limit;
SELECT 'join_inside', count(), sum(g), sum(n), sum(o) FROM v_join_inside;
SELECT 'plain_table', count(), sum(g), sum(n), sum(o) FROM v_plain_table;
SELECT 'shipped_join', count(), sum(g), sum(n), sum(o) FROM v_shipped_join;

DROP VIEW v_inner;
DROP VIEW v_left;
DROP VIEW v_right;
DROP VIEW v_three;
DROP VIEW v_distinct;
DROP VIEW v_limit;
DROP VIEW v_join_inside;
DROP VIEW v_plain_table;
DROP VIEW v_shipped_join;
DROP TABLE t_dim;
DROP TABLE t_ev;
