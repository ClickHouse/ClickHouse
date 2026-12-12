-- A normal projection serving the read must keep the header of the steps it replaces: a column read only to count rows
-- must not be passed through to the next step.
SET optimize_use_projections = 1, force_optimize_projection = 1;
SET query_plan_remove_unused_columns = 0, query_plan_optimize_lazy_materialization = 0;

DROP TABLE IF EXISTS t_proj_unused_column;
CREATE TABLE t_proj_unused_column (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_proj_unused_column VALUES (1, 10), (2, 20);

SELECT count() OVER () FROM t_proj_unused_column;
SELECT count() FROM (SELECT toUInt64(7) AS a FROM t_proj_unused_column) AS x, (SELECT 1 AS b) AS y;
SELECT count() FROM (SELECT NULL FROM remote('127.0.0.{1,2}', currentDatabase(), t_proj_unused_column) SHUFFLE LIMIT 100)
SETTINGS allow_experimental_shuffle_query = 1;

-- An aggregate projection next to the normal one, a window over GROUP BY ALL with QUALIFY.
DROP TABLE IF EXISTS t_proj_unused_column_two;
CREATE TABLE t_proj_unused_column_two (id UInt64, g UInt16, val Int64, f Float32, tag String,
    PROJECTION p_agg (SELECT g, count(), sum(val), max(f) GROUP BY g),
    PROJECTION p_ord (SELECT * ORDER BY tag, val))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128;
INSERT INTO t_proj_unused_column_two SELECT number, number % 7, number, number / 3, toString(number % 5) FROM numbers(1000);
SELECT DISTINCT count(128) IGNORE NULLS OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS w, 3.4028234663852886e38
FROM t_proj_unused_column_two WHERE isDistinctFrom(materialize(NULL), materialize(NULL)) GROUP BY ALL QUALIFY 2147483647 >= w;
SELECT count(), min(w), max(w) FROM (SELECT DISTINCT count() OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS w
    FROM t_proj_unused_column_two GROUP BY ALL QUALIFY 2147483647 >= w);

-- Some parts have no projection.
DROP TABLE IF EXISTS t_proj_unused_column_partial;
CREATE TABLE t_proj_unused_column_partial (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_proj_unused_column_partial VALUES (1, 10);
ALTER TABLE t_proj_unused_column_partial ADD PROJECTION p (SELECT * ORDER BY b);
INSERT INTO t_proj_unused_column_partial VALUES (2, 20);
SELECT count() OVER () FROM t_proj_unused_column_partial;

DROP TABLE t_proj_unused_column;
DROP TABLE t_proj_unused_column_two;
DROP TABLE t_proj_unused_column_partial;
