-- The constants compared with a `Dynamic` or `Variant` column keep types whose values may not compare,
-- which must not fail the selectivity estimation.

SET use_statistics = 1, min_marks_per_part_to_load_statistics = 0, materialize_statistics_on_insert = 1;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, allow_reorder_prewhere_conditions = 1;

DROP TABLE IF EXISTS t_dynamic;
DROP TABLE IF EXISTS t_variant;

CREATE TABLE t_dynamic (id UInt64, x UInt64, d Dynamic STATISTICS(basic)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dynamic SELECT number, number, if(number = 3, NULL, toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + toIntervalYear(number)) FROM numbers(4);

-- `x < 1000` makes the filter a conjunction, which is what the estimator orders.
SELECT count() FROM t_dynamic WHERE (d = toDateTime64('2020-01-01 00:00:00', 3, 'UTC') OR d = '2021-01-01 00:00:00') AND x < 1000;
SELECT count() FROM t_dynamic WHERE (d != toDateTime64('2020-01-01 00:00:00', 3, 'UTC') OR d != '2021-01-01 00:00:00') AND x < 1000;
SELECT count() FROM t_dynamic WHERE (d < toDateTime64('2021-01-01 00:00:00', 3, 'UTC') OR d = '2022-01-01 00:00:00') AND x < 1000;
SELECT count() FROM t_dynamic WHERE (d = toDateTime64('2020-01-01 00:00:00', 3, 'UTC') AND d = '2021-01-01 00:00:00') AND x < 1000;

CREATE TABLE t_variant (id UInt64, x UInt64, v Variant(UInt64, UUID) STATISTICS(basic)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_variant VALUES (1, 1, 5::UInt64), (2, 2, '61f0c404-5cb3-11e7-907b-a6006ad3dba0'::UUID), (3, 3, NULL);

SELECT count() FROM t_variant WHERE v IN ('5', '61f0c404-5cb3-11e7-907b-a6006ad3dba0') AND x < 1000;
SELECT count() FROM t_variant WHERE v NOT IN ('5', '61f0c404-5cb3-11e7-907b-a6006ad3dba0') AND x < 1000;

DROP TABLE t_dynamic;
DROP TABLE t_variant;
