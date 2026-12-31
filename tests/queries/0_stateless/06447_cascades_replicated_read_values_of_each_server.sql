-- `queryID`, and `randConstant` with a column, have one value in a server but another value in another server. A step with
-- such a function must not run over the same rows on each node: the broadcast join would mix the rows of the nodes.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;

DROP TABLE IF EXISTS server_values_left;
DROP TABLE IF EXISTS server_values_right;
DROP ROW POLICY IF EXISTS server_values_policy ON server_values_right;

CREATE TABLE server_values_left (x UInt64, payload String) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 128, index_granularity_bytes = 10485760, auto_statistics_types = '';
CREATE TABLE server_values_right (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 128, index_granularity_bytes = 10485760, auto_statistics_types = '';
INSERT INTO server_values_left SELECT number, repeat('a', 100) FROM numbers(20480);
INSERT INTO server_values_right SELECT number FROM numbers(1024);

SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_fallback_to_local_execution = 0;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0;
-- CI may inject other values, which change the join order and the names of the steps in `EXPLAIN`.
SET query_plan_optimize_join_order_algorithm = 'dpsub,greedy', query_plan_merge_expression_into_join = 1;
SET param__internal_join_table_stat_hints = '{"server_values_left": {"cardinality": 100000000}, "server_values_right": {"cardinality": 1024}}';

-- Each row of the right table that passes the filter has 20 rows in the left table.
SELECT '-- in `PREWHERE`';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (SELECT y FROM server_values_right PREWHERE cityHash64(randConstant(y), y) % 2 = 0) AS filtered ON x % 1024 = y
    GROUP BY y
);
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (SELECT y FROM server_values_right PREWHERE cityHash64(queryID(), y) % 2 = 0) AS filtered ON x % 1024 = y
    GROUP BY y
);
SELECT '-- in a row policy';
CREATE ROW POLICY server_values_policy ON server_values_right USING cityHash64(randConstant(y), y) % 2 = 0 TO ALL;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN server_values_right ON x % 1024 = y
    GROUP BY y
);
DROP ROW POLICY server_values_policy ON server_values_right;
CREATE ROW POLICY server_values_policy ON server_values_right USING cityHash64(queryID(), y) % 2 = 0 TO ALL;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN server_values_right ON x % 1024 = y
    GROUP BY y
);
DROP ROW POLICY server_values_policy ON server_values_right;
SELECT '-- in `WHERE`';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (SELECT y FROM server_values_right WHERE cityHash64(randConstant(y), y) % 2 = 0) AS filtered ON x % 1024 = y
    GROUP BY y
)
SETTINGS optimize_move_to_prewhere = 0;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (SELECT y FROM server_values_right WHERE cityHash64(queryID(), y) % 2 = 0) AS filtered ON x % 1024 = y
    GROUP BY y
)
SETTINGS optimize_move_to_prewhere = 0;
SELECT '-- in the condition of a join below the broadcast join';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (
        SELECT a.y AS y FROM server_values_right AS a JOIN server_values_right AS b
        ON a.y = b.y AND cityHash64(randConstant(a.y + b.y), a.y + b.y) % 2 = 0
    ) AS joined ON x % 1024 = y
    GROUP BY y
);
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (
        SELECT a.y AS y FROM server_values_right AS a JOIN server_values_right AS b
        ON a.y = b.y AND cityHash64(queryID(), a.y + b.y) % 2 = 0
    ) AS joined ON x % 1024 = y
    GROUP BY y
);
SELECT '-- in a lambda';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM server_values_left JOIN (SELECT y FROM server_values_right WHERE arrayExists(e -> cityHash64(randConstant(e), e) % 2 = 0, [y])) AS filtered ON x % 1024 = y
    GROUP BY y
);
SELECT '-- a random default of a column that the part does not have: each row of the right table has one value';
ALTER TABLE server_values_right ADD COLUMN z UInt64 DEFAULT randConstant(y);
SELECT countIf(min_value != max_value), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, min(z) AS min_value, max(z) AS max_value, max(payload) AS max_payload
    FROM server_values_left JOIN server_values_right ON x % 1024 = y
    GROUP BY y
);

SET explain_query_plan_default = 'legacy';
SELECT '-- the rows are read once and broadcast';
EXPLAIN SELECT count(), max(payload) FROM server_values_left JOIN (SELECT y FROM server_values_right WHERE cityHash64(randConstant(y), y) % 2 = 0) AS filtered ON x % 1024 = y SETTINGS optimize_move_to_prewhere = 0;
SELECT '-- a runtime filter does not stop the replicated read';
EXPLAIN SELECT count(), max(payload) FROM server_values_left JOIN (SELECT a.y AS y FROM server_values_right AS a JOIN server_values_right AS b ON a.y = b.y) AS joined ON x % 1024 = y
SETTINGS enable_join_runtime_filters = 1, optimize_move_to_prewhere = 1, join_runtime_filter_min_probe_rows = 0, query_plan_optimize_join_order_limit = 10, query_plan_merge_filters = 1, query_plan_merge_filter_into_join_condition = 1;

DROP TABLE server_values_left;
DROP TABLE server_values_right;
