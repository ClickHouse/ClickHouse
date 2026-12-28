SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0, optimize_aggregation_in_order = 1;
SET max_threads = 1, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS ordered_values;
CREATE TABLE ordered_values (k UInt32, tag String, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO ordered_values VALUES (1, 'x', 'b'), (1, 'x', 'a'), (2, 'y', 'a'), (2, 'y', 'z');

-- Each run starts at its own index. Only aggregates insensitive to repeats may skip copies.
SELECT k, any(tag), min(s), max(s), arraySort(groupArray(s))
FROM ordered_values ARRAY JOIN range(3) AS r
GROUP BY k ORDER BY k;

-- Only the prefix is sorted. Adjacent copies now contribute to different aggregate states.
SELECT k, r, min(s), max(s), count()
FROM ordered_values ARRAY JOIN range(2) AS r
GROUP BY k, r ORDER BY k, r;

DROP TABLE ordered_values;
