-- Random settings limits: index_granularity=(8192, None)

DROP TABLE IF EXISTS t_dyn_lc;
CREATE TABLE t_dyn_lc (id UInt64, d Dynamic(max_types = 1)) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1;
SYSTEM STOP MERGES t_dyn_lc;

-- Part 1: LowCardinality(String) is the only variant.
INSERT INTO t_dyn_lc SELECT number, ('a' || toString(number))::LowCardinality(String)::Dynamic FROM numbers(4);
-- Part 2: UInt64 is the variant, the single LowCardinality(String) value goes to the shared variant.
INSERT INTO t_dyn_lc SELECT number, if(number = 13, ('a' || toString(number))::LowCardinality(String)::Dynamic, number::Dynamic) FROM numbers(10, 5);

-- PREWHERE checks each part as stored: a merge before WHERE (read in order) rebuilds the Dynamic layout.
SELECT id, dynamicType(d) FROM t_dyn_lc PREWHERE isDynamicElementInSharedData(d) ORDER BY id;

SET join_algorithm = 'hash', query_plan_join_swap_table = false, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

-- Runs of two rows from each part (insertRangeFrom).
SELECT l.id, r.d, dynamicType(r.d)
FROM (SELECT toUInt64(arrayJoin([0, 1, 12, 13])) AS id) AS l
INNER JOIN t_dyn_lc AS r ON l.id = r.id
ORDER BY l.id;

-- A single row from the second part (insertFrom).
SELECT l.id, r.d, dynamicType(r.d)
FROM (SELECT toUInt64(arrayJoin([0, 1, 13])) AS id) AS l
INNER JOIN t_dyn_lc AS r ON l.id = r.id
ORDER BY l.id;

DROP TABLE t_dyn_lc;
