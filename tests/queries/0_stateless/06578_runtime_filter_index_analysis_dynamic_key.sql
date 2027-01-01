-- The runtime filter of a JOIN on keys with a `Dynamic` common type must not try to prune the probe side by an `IN` set:
-- `in` does not accept an argument of type `Dynamic`.

SET allow_dynamic_type_in_join_keys = 1;
SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1, join_runtime_filter_min_probe_rows = 0;
SET query_plan_join_swap_table = 0, enable_analyzer = 1;

DROP TABLE IF EXISTS t_probe;
DROP TABLE IF EXISTS t_build;

CREATE TABLE t_probe (c0 Int32) ENGINE = MergeTree ORDER BY c0 SETTINGS index_granularity = 1;
CREATE TABLE t_build (c0 Dynamic) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_probe SELECT number FROM numbers(10);
INSERT INTO t_build VALUES (1::Int32), (5::Int32);

SELECT t_probe.c0 FROM t_probe JOIN t_build ON t_probe.c0 = t_build.c0 ORDER BY 1;

DROP TABLE t_probe;
DROP TABLE t_build;
