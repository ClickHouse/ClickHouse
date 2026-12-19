-- The correlated aggregate over a `Nullable` argument takes the `-Array` form, and it must skip NaN values
-- also when the query plan is serialized, where the aggregate functions are created by name.

SET enable_analyzer = 1, enable_lateral_join = 1, aggregate_functions_skip_nan = 1;

DROP TABLE IF EXISTS o_nan;
DROP TABLE IF EXISTS i_nan;

CREATE TABLE o_nan (k UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE i_nan (k UInt8, x Nullable(Float64), y Float64) ENGINE = MergeTree ORDER BY k;
INSERT INTO o_nan VALUES (1), (2), (3);
INSERT INTO i_nan VALUES (1, 1, 10), (1, nan, 20), (1, 3, nan), (1, NULL, 40), (3, nan, nan);

SELECT o.k, finalizeAggregation(a.s), finalizeAggregation(a.c), finalizeAggregation(a.w)
FROM o_nan AS o
LEFT JOIN LATERAL
    (SELECT sumState(x) AS s, countState(x) AS c, avgWeightedState(x, y) AS w FROM i_nan AS i WHERE i.k = o.k) AS a ON true
ORDER BY o.k;

SELECT o.k, finalizeAggregation(a.s), finalizeAggregation(a.c), finalizeAggregation(a.w)
FROM o_nan AS o
LEFT JOIN LATERAL
    (SELECT sumState(x) AS s, countState(x) AS c, avgWeightedState(x, y) AS w FROM i_nan AS i WHERE i.k = o.k) AS a ON true
ORDER BY o.k
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 0, distributed_plan_max_rows_to_broadcast = 0,
    enable_join_runtime_filters = 0;

DROP TABLE o_nan;
DROP TABLE i_nan;
