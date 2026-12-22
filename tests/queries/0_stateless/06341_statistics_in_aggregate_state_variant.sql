-- https://github.com/ClickHouse/ClickHouse/issues/143477
-- `IN` over a `Variant` with an aggregate state can't be turned into ranges for statistics, because the states can't be ordered.

SET use_statistics = 1, min_marks_per_part_to_load_statistics = 0, materialize_statistics_on_insert = 1;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, allow_reorder_prewhere_conditions = 1;

DROP TABLE IF EXISTS t_06341;
CREATE TABLE t_06341 (id UInt64, x UInt64, v Variant(AggregateFunction(sum, UInt64), String) STATISTICS(basic))
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_06341 SELECT number, number, initializeAggregation('sumState', toUInt64(number)) FROM numbers(4);

SELECT count() FROM t_06341 WHERE v IN (initializeAggregation('sumState', toUInt64(0))) AND x < 1000;
SELECT count() FROM t_06341 WHERE v IN (initializeAggregation('sumState', toUInt64(0)), initializeAggregation('sumState', toUInt64(1))) AND x < 1000;
SELECT count() FROM t_06341 WHERE v IN (initializeAggregation('sumState', toUInt64(0))) AND v IN (initializeAggregation('sumState', toUInt64(0))) AND x < 1000;
SELECT count() FROM t_06341 WHERE (v IN (initializeAggregation('sumState', toUInt64(0))) OR v IN (initializeAggregation('sumState', toUInt64(1)))) AND x < 1000;

DROP TABLE t_06341;
