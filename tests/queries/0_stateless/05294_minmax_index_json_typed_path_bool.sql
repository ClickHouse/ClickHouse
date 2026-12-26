-- Min-max indexes over a JSON column with a declared Bool path return the same rows as a full scan.
-- Each column is a separate case with its own index; a condition on one column uses only that column's index.

-- The statistics part pruner prints its own Granules: line; it is randomized.
SET use_statistics_for_part_pruning = 0, materialize_statistics_on_insert = 0;
SET allow_suspicious_low_cardinality_types = 1;

CREATE TABLE t
(
    id UInt64,
    j_bool JSON(a Bool),
    j_nullable JSON(a Nullable(Bool)),
    j_array JSON(a Array(Bool)),
    j_tuple JSON(a Tuple(Bool)),
    j_map JSON(a Map(String, Bool)),
    j_nested JSON(a JSON(b Bool)),
    j_mixed JSON(a Bool),
    j_array_of_json Array(JSON(a Bool)),
    j_tuple_of_json Tuple(x JSON(a Bool), y UInt8),
    j_map_of_json Map(String, JSON(a Bool)),
    j_dynamic JSON,
    j_shared JSON(max_dynamic_paths = 0),
    j_uint8 JSON(a UInt8),
    j_int JSON,
    j_low_cardinality JSON(a LowCardinality(Bool)),
    j_simple_aggregate JSON(a SimpleAggregateFunction(any, Bool)),
    j_nullable_json Nullable(JSON(a Bool)),
    INDEX i_bool j_bool TYPE minmax GRANULARITY 1,
    INDEX i_nullable j_nullable TYPE minmax GRANULARITY 1,
    INDEX i_array j_array TYPE minmax GRANULARITY 1,
    INDEX i_tuple j_tuple TYPE minmax GRANULARITY 1,
    INDEX i_map j_map TYPE minmax GRANULARITY 1,
    INDEX i_nested j_nested TYPE minmax GRANULARITY 1,
    INDEX i_mixed j_mixed TYPE minmax GRANULARITY 1,
    INDEX i_array_of_json j_array_of_json TYPE minmax GRANULARITY 1,
    INDEX i_tuple_of_json j_tuple_of_json TYPE minmax GRANULARITY 1,
    INDEX i_map_of_json j_map_of_json TYPE minmax GRANULARITY 1,
    INDEX i_dynamic j_dynamic TYPE minmax GRANULARITY 1,
    INDEX i_shared j_shared TYPE minmax GRANULARITY 1,
    INDEX i_uint8 j_uint8 TYPE minmax GRANULARITY 1,
    INDEX i_int j_int TYPE minmax GRANULARITY 1,
    INDEX i_low_cardinality j_low_cardinality TYPE minmax GRANULARITY 1,
    INDEX i_simple_aggregate j_simple_aggregate TYPE minmax GRANULARITY 1,
    INDEX i_nullable_json j_nullable_json TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 3, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;

-- Rows 1-3 hold false (0, 1 for the integers), rows 4-6 hold true (1, 2); each insert makes a part of one granule.
CREATE VIEW v AS SELECT
    number + 1 AS id,
    if(id <= 3, '{"a": false}', '{"a": true}') AS j_bool,
    if(id <= 3, '{"a": false}', '{"a": true}') AS j_nullable,
    if(id <= 3, '{"a": [false]}', '{"a": [true]}') AS j_array,
    if(id <= 3, '{"a": [false]}', '{"a": [true]}') AS j_tuple,
    if(id <= 3, '{"a": {"k": false}}', '{"a": {"k": true}}') AS j_map,
    if(id <= 3, '{"a": {"b": false}}', '{"a": {"b": true}}') AS j_nested,
    if(id <= 3, '{"a": false, "b": true}', '{"a": true, "b": false}') AS j_mixed,
    [if(id <= 3, '{"a": false}', '{"a": true}')] AS j_array_of_json,
    tuple(if(id <= 3, '{"a": false}', '{"a": true}'), 1) AS j_tuple_of_json,
    map('k', if(id <= 3, '{"a": false}', '{"a": true}')) AS j_map_of_json,
    if(id <= 3, '{"a": false}', '{"a": true}') AS j_dynamic,
    if(id <= 3, '{"a": false}', '{"a": true}') AS j_shared,
    if(id <= 3, '{"a": 0}', '{"a": 1}') AS j_uint8,
    if(id <= 3, '{"n": 1}', '{"n": 2}') AS j_int,
    if(id <= 3, '{"a": false}', '{"a": true}') AS j_low_cardinality,
    if(id <= 3, '{"a": false}', '{"a": true}') AS j_simple_aggregate,
    if(id = 3, NULL, if(id <= 3, '{"a": false}', '{"a": true}')) AS j_nullable_json
FROM numbers(6);
INSERT INTO t SELECT * FROM v WHERE id <= 3;
INSERT INTO t SELECT * FROM v WHERE id > 3;

SET param_p = '{"a": false}';

SELECT 'bool <=', count(), sum(id) FROM t WHERE j_bool <= '{"a": false}';
SELECT 'bool <= noidx', count(), sum(id) FROM t WHERE j_bool <= '{"a": false}' SETTINGS use_skip_indexes = 0;
SELECT 'bool =', count(), sum(id) FROM t WHERE j_bool = '{"a": false}';
SELECT 'bool >=', count(), sum(id) FROM t WHERE j_bool >= '{"a": false}';
SELECT 'bool typed constant', count(), sum(id) FROM t WHERE j_bool <= '{"a": false}'::JSON(a Bool);
SELECT 'bool parameter', count(), sum(id) FROM t WHERE j_bool = {p:JSON(a Bool)};
SELECT 'nullable', count(), sum(id) FROM t WHERE j_nullable <= '{"a": false}';
SELECT 'array', count(), sum(id) FROM t WHERE j_array <= '{"a": [false]}';
SELECT 'tuple', count(), sum(id) FROM t WHERE j_tuple <= '{"a": [false]}';
SELECT 'tuple noidx', count(), sum(id) FROM t WHERE j_tuple <= '{"a": [false]}' SETTINGS use_skip_indexes = 0;
SELECT 'map', count(), sum(id) FROM t WHERE j_map <= '{"a": {"k": false}}';
SELECT 'nested json', count(), sum(id) FROM t WHERE j_nested <= '{"a": {"b": false}}';
SELECT 'mixed <=', count(), sum(id) FROM t WHERE j_mixed <= '{"a": false, "b": true}';
SELECT 'mixed =', count(), sum(id) FROM t WHERE j_mixed = '{"a": false, "b": true}';
SELECT 'array of json', count(), sum(id) FROM t WHERE j_array_of_json <= CAST(['{"a": false}'], 'Array(JSON(a Bool))');
SELECT 'tuple of json', count(), sum(id) FROM t WHERE j_tuple_of_json <= CAST(tuple('{"a": false}', 1), 'Tuple(x JSON(a Bool), y UInt8)');
SELECT 'map of json', count(), sum(id) FROM t WHERE j_map_of_json <= CAST(map('k', '{"a": false}'), 'Map(String, JSON(a Bool))');
SELECT 'dynamic <=', count(), sum(id) FROM t WHERE j_dynamic <= '{"a": false}';
SELECT 'dynamic >=', count(), sum(id) FROM t WHERE j_dynamic >= '{"a": false}';
SELECT 'dynamic typed constant <=', count(), sum(id) FROM t WHERE j_dynamic <= '{"a": false}'::JSON(a Bool);
SELECT 'dynamic typed constant =', count(), sum(id) FROM t WHERE j_dynamic = '{"a": false}'::JSON(a Bool);
SELECT 'dynamic typed constant noidx', count(), sum(id) FROM t WHERE j_dynamic <= '{"a": false}'::JSON(a Bool) SETTINGS use_skip_indexes = 0;
SELECT 'shared data', count(), sum(id) FROM t WHERE j_shared <= '{"a": false}';
SELECT 'uint8', count(), sum(id) FROM t WHERE j_uint8 <= '{"a": 0}';
SELECT 'int typed constant', count(), sum(id) FROM t WHERE j_int <= '{"n": 1}'::JSON(n Int64);
SELECT 'low cardinality', count(), sum(id) FROM t WHERE j_low_cardinality <= '{"a": false}';
SELECT 'simple aggregate function', count(), sum(id) FROM t WHERE j_simple_aggregate <= '{"a": false}';
SELECT 'nullable json <=', count(), sum(id) FROM t WHERE j_nullable_json <= '{"a": false}';
SELECT 'nullable json <= noidx', count(), sum(id) FROM t WHERE j_nullable_json <= '{"a": false}' SETTINGS use_skip_indexes = 0;
SELECT 'nullable json is null', count(), sum(id) FROM t WHERE j_nullable_json IS NULL;

SELECT 'bool prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM t WHERE j_bool <= '{"a": false}') WHERE explain LIKE '%Granules: 1/2%';
SELECT 'dynamic prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM t WHERE j_dynamic <= '{"a": false}') WHERE explain LIKE '%Granules: 1/2%';
SELECT 'int typed constant prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM t WHERE j_int <= '{"n": 1}'::JSON(n Int64)) WHERE explain LIKE '%Granules: 1/2%';

DROP VIEW v;
DROP TABLE t;
