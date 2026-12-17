-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_hidden_literal;
CREATE TABLE t_substrait_hidden_literal (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_hidden_literal VALUES (1);

EXPLAIN SUBSTRAIT SELECT 'https://alice:secret@example.com/' AS url FROM t_substrait_hidden_literal; -- { serverError ACCESS_DENIED }
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT 'https://alice:secret@example.com/' AS url FROM t_substrait_hidden_literal); -- { serverError ACCESS_DENIED }

EXPLAIN SUBSTRAIT SELECT 'TOPSECRET.TOPSECRET' AS s FROM t_substrait_hidden_literal; -- { serverError ACCESS_DENIED }

SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT 'https://example.com/' AS url FROM t_substrait_hidden_literal);

DROP TABLE t_substrait_hidden_literal;
