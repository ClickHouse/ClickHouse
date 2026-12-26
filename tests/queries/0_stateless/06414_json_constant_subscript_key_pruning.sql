SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_json_subscript_key;
CREATE TABLE t_json_subscript_key (j JSON(k UInt64, v UInt64))
ENGINE = MergeTree ORDER BY j['k'::String] SETTINGS index_granularity = 1;
INSERT INTO t_json_subscript_key SELECT concat('{"k":', toString(number), ',"v":', toString(100 - number), '}') FROM numbers(100);

-- A key and its folded spelling should still use the primary index.
SELECT j.v FROM t_json_subscript_key WHERE j['k'] = 42 SETTINGS force_primary_key = 1;
-- A different path remains eligible for the subcolumn rewrite.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT j['v'] FROM t_json_subscript_key) WHERE explain LIKE '%column_name: j.@`v`%';
SELECT j.v FROM t_json_subscript_key WHERE j['k'::String] = 42 SETTINGS force_primary_key = 1;
DROP TABLE t_json_subscript_key;

CREATE TABLE t_json_subscript_key (j JSON(k UInt64, v UInt64))
ENGINE = MergeTree ORDER BY j[concat('k', '')] SETTINGS index_granularity = 1;
INSERT INTO t_json_subscript_key SELECT concat('{"k":', toString(number), ',"v":', toString(100 - number), '}') FROM numbers(100);

SELECT j.v FROM t_json_subscript_key WHERE j[concat('k', '')] = 42 SETTINGS force_primary_key = 1;
DROP TABLE t_json_subscript_key;
