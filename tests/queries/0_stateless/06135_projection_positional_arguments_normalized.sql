-- A positional argument in the `GROUP BY` of a projection is stored as the column it refers to, so the table
-- can be attached without `enable_positional_arguments_for_projections`, and the projection stays the same.

SET enable_positional_arguments_for_projections = 1;

DROP TABLE IF EXISTS t_alter;
DROP TABLE IF EXISTS t_create;
DROP TABLE IF EXISTS t_alias;
DROP TABLE IF EXISTS t_star;
DROP TABLE IF EXISTS t_kept;

CREATE TABLE t_alter (a UInt64, b String) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_alter ADD PROJECTION p (SELECT b, sum(a), count() GROUP BY 1);

CREATE TABLE t_create (a UInt64, b String, PROJECTION p (SELECT a % 3, b, count() GROUP BY 1, -2))
ENGINE = MergeTree ORDER BY a;

-- the alias is the column of the projection, not the column of the table that it shadows
CREATE TABLE t_alias (user_id UInt64, PROJECTION p (SELECT CAST(user_id, 'String') AS user_id GROUP BY 1))
ENGINE = MergeTree ORDER BY user_id;

CREATE TABLE t_star (a UInt64, b String, PROJECTION p (SELECT *, count() GROUP BY 1, 2))
ENGINE = MergeTree ORDER BY a;

-- a position whose reference would not mean the same is stored as written
CREATE TABLE t_kept (a UInt64, b String) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_kept ADD PROJECTION p_tuple (SELECT (a % 2, b), count() GROUP BY 1);
ALTER TABLE t_kept ADD PROJECTION p_subquery (SELECT b, sum(a) WHERE a IN (SELECT number FROM numbers(10) ORDER BY 1 DESC LIMIT 2) GROUP BY 1);
SELECT name, query FROM system.projections WHERE database = currentDatabase() AND table = 't_kept' ORDER BY name;
DROP TABLE t_kept;

SYSTEM STOP MERGES t_alter;
SYSTEM STOP MERGES t_create;
SYSTEM STOP MERGES t_alias;
SYSTEM STOP MERGES t_star;

INSERT INTO t_alter SELECT number % 7, toString(number % 3) FROM numbers(20);
INSERT INTO t_create SELECT number % 7, toString(number % 3) FROM numbers(20);
INSERT INTO t_alias SELECT number % 7 FROM numbers(20);
INSERT INTO t_star SELECT number % 7, toString(number % 3) FROM numbers(20);

SELECT table, query, sorting_key FROM system.projections WHERE database = currentDatabase() ORDER BY table;

SET enable_positional_arguments_for_projections = 0;

DETACH TABLE t_alter;
ATTACH TABLE t_alter;
DETACH TABLE t_create;
ATTACH TABLE t_create;
DETACH TABLE t_alias;
ATTACH TABLE t_alias;
DETACH TABLE t_star;
ATTACH TABLE t_star;

SYSTEM STOP MERGES t_alter;
SYSTEM STOP MERGES t_create;
SYSTEM STOP MERGES t_alias;
SYSTEM STOP MERGES t_star;

INSERT INTO t_alter SELECT number % 7, toString(number % 3) FROM numbers(13);
INSERT INTO t_create SELECT number % 7, toString(number % 3) FROM numbers(13);
INSERT INTO t_alias SELECT number % 7 FROM numbers(13);
INSERT INTO t_star SELECT number % 7, toString(number % 3) FROM numbers(13);

SELECT table, query, sorting_key FROM system.projections WHERE database = currentDatabase() ORDER BY table;

-- the parts written before and after the reload have the same columns
SELECT table, count(), uniqExact(columns)
FROM
(
    SELECT table, parent_name, arraySort(groupArray((column, type))) AS columns
    FROM system.projection_parts_columns
    WHERE database = currentDatabase() AND active
    GROUP BY table, parent_name
)
GROUP BY table
ORDER BY table;

-- The projection optimization does not match an aggregate projection when the aggregation is done in
-- order, and it is not supported with parallel replicas, so pin the settings which the test
-- randomization may flip - the test forces the projection.
SET optimize_aggregation_in_order = 0, parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1;
SET optimize_use_projections = 1, force_optimize_projection = 1;

SELECT b, sum(a), count() FROM t_alter GROUP BY b ORDER BY b;
SELECT a % 3 AS k, b, count() FROM t_create GROUP BY k, b ORDER BY k, b;
SELECT CAST(user_id, 'String') AS k FROM t_alias GROUP BY k ORDER BY k;
SELECT a, b, count() FROM t_star GROUP BY a, b ORDER BY a, b LIMIT 3;

DROP TABLE t_alter;
DROP TABLE t_create;
DROP TABLE t_alias;
DROP TABLE t_star;
