-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_like_pattern;
CREATE TABLE t_substrait_like_pattern (s String, p String) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_substrait_like_pattern VALUES ('50%', '50\\%');

SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s LIKE '5_%');

EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s LIKE '5_\%'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s LIKE '5_\\%'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s ILIKE '5_\\%'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s NOT LIKE '5_\\%'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s NOT ILIKE '5_\\%'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s LIKE p; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT s FROM t_substrait_like_pattern WHERE s LIKE '5_#%' ESCAPE '#'; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_substrait_like_pattern;
