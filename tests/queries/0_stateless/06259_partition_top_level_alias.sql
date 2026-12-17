-- A top-level alias in a partition expression is formatted after the parentheses, where it cannot be parsed back, so it is rejected.
SELECT formatQuery('OPTIMIZE TABLE t PARTITION (1 AS x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER TABLE t DROP PARTITION (1 AS x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('CHECK TABLE t PARTITION (1 AS x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('DELETE FROM t IN PARTITION (1 AS x) WHERE 1'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER TABLE t DELETE IN PARTITION (1 AS x) WHERE 1'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER TABLE t DROP PARTITION (tuple(1, 2) AS x)'); -- { serverError SYNTAX_ERROR }

-- A nested alias stays inside the parentheses.
SELECT formatQuery('OPTIMIZE TABLE t PARTITION tuple((1 AS x), 2)');
SELECT formatQuery('OPTIMIZE TABLE t PARTITION (1)');
