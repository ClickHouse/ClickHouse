SET max_threads = 1, enable_parallel_replicas = 0;
SET query_plan_filter_push_down = 0, query_plan_split_filter = 0, optimize_move_to_prewhere = 0;
SET short_circuit_function_evaluation = 'disable';

-- The first row takes the only dedicated path and type. Filtering it out before parsing
-- would move both the path `b` and the string `"x"` out of shared storage.
CREATE TABLE json_source (n UInt8, obj String, value String) ENGINE = Memory;
INSERT INTO json_source VALUES (0, '{"a":1}', '1'), (1, '{"b":2}', '"x"');

SET query_plan_merge_filters = 0;
SELECT count() FROM json_source WHERE n > 0 AND has(JSONDynamicPaths(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND mapContains(JSONDynamicPathsWithTypes(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND has(JSONSharedDataPaths(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND mapContains(JSONSharedDataPathsWithTypes(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND isDynamicElementInSharedData(JSONExtract(value, 'Dynamic(max_types=1)'));

SET query_plan_merge_filters = 1;
SELECT count() FROM json_source WHERE n > 0 AND has(JSONDynamicPaths(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND mapContains(JSONDynamicPathsWithTypes(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND has(JSONSharedDataPaths(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND mapContains(JSONSharedDataPathsWithTypes(obj::JSON(max_dynamic_paths=1)), 'b');
SELECT count() FROM json_source WHERE n > 0 AND isDynamicElementInSharedData(JSONExtract(value, 'Dynamic(max_types=1)'));

DROP TABLE json_source;
