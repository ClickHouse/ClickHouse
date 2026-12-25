-- Random settings limits: query_plan_optimize_lazy_materialization=(1, None); query_plan_max_limit_for_lazy_materialization=(10, None)

-- The additional filter separates the calculation of `delta` from the rename of its sorting key.
DROP TABLE IF EXISTS lazy_alias_filter;
CREATE TABLE lazy_alias_filter (k Int32, v Int64, s Int32, delta Int64 ALIAS v - s) ENGINE = MergeTree ORDER BY k;
INSERT INTO lazy_alias_filter SELECT number, number * 10, number FROM numbers(100);

SELECT k, v, s, delta FROM lazy_alias_filter ORDER BY s LIMIT 3
SETTINGS query_plan_merge_expressions = 0, additional_table_filters = {'lazy_alias_filter': 'k > 0'};
SELECT k, v, s, delta FROM lazy_alias_filter ORDER BY s LIMIT 3
SETTINGS query_plan_enable_optimizations = 0, additional_table_filters = {'lazy_alias_filter': 'k > 0'};

-- A stateful filter prevents merging even with the default optimizer settings.
SELECT k, v, s, delta FROM lazy_alias_filter ORDER BY s LIMIT 3
SETTINGS additional_table_filters = {'lazy_alias_filter': 'rowNumberInAllBlocks() >= 0'};

DROP TABLE lazy_alias_filter;
