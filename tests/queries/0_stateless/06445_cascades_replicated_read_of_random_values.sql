-- Each task of a replicated read reads the whole table for itself. When the read computes random values, the tasks would
-- have other values or other rows for the same table, and the broadcast join would mix them.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;

DROP TABLE IF EXISTS replicated_read_left;
DROP TABLE IF EXISTS replicated_read_right;
DROP ROW POLICY IF EXISTS replicated_read_policy ON replicated_read_right;

CREATE TABLE replicated_read_left (x UInt64, payload String) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 128, index_granularity_bytes = 10485760, auto_statistics_types = '';
CREATE TABLE replicated_read_right (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, auto_statistics_types = '';
INSERT INTO replicated_read_left SELECT number, repeat('a', 100) FROM numbers(20480);
INSERT INTO replicated_read_right SELECT number FROM numbers(1024);
-- The part does not have these columns, so each read fills them from the `DEFAULT`.
ALTER TABLE replicated_read_right ADD COLUMN z UInt64 DEFAULT rand64();
ALTER TABLE replicated_read_right ADD COLUMN depends_on_z UInt64 DEFAULT z + 1;

SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_fallback_to_local_execution = 0;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0;
SET param__internal_join_table_stat_hints = '{"replicated_read_left": {"cardinality": 100000000}, "replicated_read_right": {"cardinality": 1024}}';

SELECT '-- a random default: each row of the right table has one value';
SELECT count(), countIf(min_value != max_value), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, min(z) AS min_value, max(z) AS max_value, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
);
SELECT count(), countIf(min_value != max_value), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, min(depends_on_z) AS min_value, max(depends_on_z) AS max_value, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
);
EXPLAIN SELECT count(), countIf(min_value != max_value), max(max_payload)
FROM
(
    SELECT y, min(z) AS min_value, max(z) AS max_value, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
)
SETTINGS distributed_aggregation_memory_efficient = 1, query_plan_optimize_join_order_limit = 10;

SELECT '-- a random `PREWHERE`: a row of the right table matches all its 20 rows of the left table or none';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM replicated_read_left JOIN (SELECT y FROM replicated_read_right PREWHERE rand64() % 2 = 0) AS filtered ON x % 1024 = y
    GROUP BY y
);

SELECT '-- the same with a random row policy';
CREATE ROW POLICY replicated_read_policy ON replicated_read_right USING rand64() % 2 = 0 TO ALL;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
);
DROP ROW POLICY replicated_read_policy ON replicated_read_right;

SELECT '-- `randConstant` with an argument has one value in the whole query: in `PREWHERE`, in a row policy, in `WHERE`, in a join condition';
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM replicated_read_left JOIN (SELECT y FROM replicated_read_right PREWHERE randConstant(y) % 8 = y % 8) AS filtered ON x % 1024 = y
    GROUP BY y
);
CREATE ROW POLICY replicated_read_policy ON replicated_read_right USING randConstant(y) % 8 = y % 8 TO ALL;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
);
DROP ROW POLICY replicated_read_policy ON replicated_read_right;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM replicated_read_left JOIN (SELECT y FROM replicated_read_right WHERE randConstant(y) % 8 = y % 8) AS filtered ON x % 1024 = y
    GROUP BY y
)
SETTINGS optimize_move_to_prewhere = 0;
SELECT groupUniqArray(matches), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, count() AS matches, max(payload) AS max_payload
    FROM replicated_read_left JOIN (
        SELECT a.y AS y FROM replicated_read_right AS a JOIN replicated_read_right AS b
        ON a.y = b.y AND randConstant(a.y + b.y) % 7 = (a.y + b.y) % 7
    ) AS joined ON x % 1024 = y
    GROUP BY y
);
SELECT uniqExact(randConstant(x)), max(payload) = repeat('a', 100) FROM replicated_read_left;
SELECT uniqExact(randConstant(toLowCardinality(toString(x)))), uniqExact(randConstant(toNullable(x))), max(payload) = repeat('a', 100) FROM replicated_read_left;

SELECT '-- the column is in the part, so the read can be replicated';
ALTER TABLE replicated_read_right MATERIALIZE COLUMN z SETTINGS mutations_sync = 2, make_distributed_plan = 0;
EXPLAIN SELECT count(), countIf(min_value != max_value), max(max_payload)
FROM
(
    SELECT y, min(z) AS min_value, max(z) AS max_value, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
)
SETTINGS distributed_aggregation_memory_efficient = 1, query_plan_optimize_join_order_limit = 10;
SELECT count(), countIf(min_value != max_value), max(max_payload) = repeat('a', 100)
FROM
(
    SELECT y, min(z) AS min_value, max(z) AS max_value, max(payload) AS max_payload
    FROM replicated_read_left JOIN replicated_read_right ON x % 1024 = y
    GROUP BY y
);

DROP TABLE replicated_read_left;
DROP TABLE replicated_read_right;
