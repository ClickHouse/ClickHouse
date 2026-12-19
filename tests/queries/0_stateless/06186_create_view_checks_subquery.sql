CREATE TABLE t_create_view_subquery (x UInt64) ENGINE = Log;

-- A view over a query that cannot be executed is rejected when it is created, also when that query is a subquery.
CREATE VIEW v_create_view_subquery_rejected AS SELECT x FROM t_create_view_subquery PREWHERE x > 0; -- { serverError ILLEGAL_PREWHERE }
CREATE VIEW v_create_view_subquery_rejected AS SELECT * FROM (SELECT x FROM t_create_view_subquery PREWHERE x > 0); -- { serverError ILLEGAL_PREWHERE }

-- A view over a valid subquery is created with the columns of the subquery.
CREATE VIEW v_create_view_subquery AS SELECT * FROM (SELECT x, toString(x) AS s FROM t_create_view_subquery WHERE x > 0);
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'v_create_view_subquery' ORDER BY position;
