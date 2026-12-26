-- The projection of `ADD PROJECTION` and `MODIFY PROJECTION` is analyzed with the global context, but a scalar subquery
-- of it is executed during the analysis, and a table function in that subquery needs the query context of the issuer.

DROP TABLE IF EXISTS t_proj_scalar_tf;

CREATE TABLE t_proj_scalar_tf (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_proj_scalar_tf SELECT number, number FROM numbers(10);

ALTER TABLE t_proj_scalar_tf ADD PROJECTION p (SELECT a, b + (SELECT count() FROM numbers(3)) AS c ORDER BY c);
ALTER TABLE t_proj_scalar_tf MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT a FROM t_proj_scalar_tf WHERE b + 3 = 5 SETTINGS force_optimize_projection = 1;

ALTER TABLE t_proj_scalar_tf MODIFY PROJECTION p (SELECT a, b + (SELECT count() FROM numbers(3)) AS c ORDER BY c) WITH SETTINGS (index_granularity = 4);
SELECT a FROM t_proj_scalar_tf WHERE b + 3 = 7 SETTINGS force_optimize_projection = 1;

DROP TABLE t_proj_scalar_tf;
