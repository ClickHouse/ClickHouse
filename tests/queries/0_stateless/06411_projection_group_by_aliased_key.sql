-- A projection `GROUP BY` key with an alias is written as `x AS k`, so the parser has to accept it back.

SELECT formatQuerySingleLine('CREATE TABLE t (x UInt64, PROJECTION p (SELECT count() GROUP BY (x AS k))) ENGINE = MergeTree ORDER BY x');
SELECT formatQuerySingleLine('CREATE TABLE t (x UInt64, PROJECTION p (SELECT count() GROUP BY x AS k, x + 1 AS l)) ENGINE = MergeTree ORDER BY x');

DROP TABLE IF EXISTS t_projection_group_by_alias;
CREATE TABLE t_projection_group_by_alias
(
    x UInt64,
    PROJECTION p (SELECT count() GROUP BY (x AS k))
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO t_projection_group_by_alias SELECT number % 3 FROM numbers(10);

SHOW CREATE TABLE t_projection_group_by_alias FORMAT Null;

DETACH TABLE t_projection_group_by_alias SYNC;
ATTACH TABLE t_projection_group_by_alias;

SELECT x, count() FROM t_projection_group_by_alias GROUP BY x ORDER BY x SETTINGS force_optimize_projection = 1;

DROP TABLE t_projection_group_by_alias;
