-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the `Granules:` line of the skip index differs with `SharedMergeTree`; 05294_minmax_index_json_typed_path_bool checks the rows there.

-- A min-max index over a JSON column with a declared Bool path, a dynamic Bool path or an integer path compared with a typed constant prunes granules.

-- The statistics part pruner prints its own Granules: line; it is randomized.
SET use_statistics_for_part_pruning = 0, materialize_statistics_on_insert = 0;

CREATE TABLE t
(
    id UInt64,
    j_bool JSON(a Bool),
    j_dynamic JSON,
    j_int JSON,
    INDEX i_bool j_bool TYPE minmax GRANULARITY 1,
    INDEX i_dynamic j_dynamic TYPE minmax GRANULARITY 1,
    INDEX i_int j_int TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 3, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;

-- Rows 1-3 hold false (1 for the integer), rows 4-6 hold true (2); each insert makes a part of one granule.
INSERT INTO t SELECT number + 1, '{"a": false}', '{"a": false}', '{"n": 1}' FROM numbers(3);
INSERT INTO t SELECT number + 4, '{"a": true}', '{"a": true}', '{"n": 2}' FROM numbers(3);

SELECT 'bool prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM t WHERE j_bool <= '{"a": false}') WHERE explain LIKE '%Granules: 1/2%';
SELECT 'dynamic prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM t WHERE j_dynamic <= '{"a": false}') WHERE explain LIKE '%Granules: 1/2%';
SELECT 'int typed constant prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM t WHERE j_int <= '{"n": 1}'::JSON(n Int64)) WHERE explain LIKE '%Granules: 1/2%';

DROP TABLE t;
