SELECT formatQuery('OPTIMIZE TABLE t PARTITION (1 AS x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER TABLE t DROP PARTITION (1 AS x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('CHECK TABLE t PARTITION (1 AS x)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('DELETE FROM t IN PARTITION (1 AS x) WHERE 1'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER TABLE t DELETE IN PARTITION (1 AS x) WHERE 1'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER TABLE t DROP PARTITION (tuple(1, 2) AS x)'); -- { serverError SYNTAX_ERROR }

SELECT formatQuery('OPTIMIZE TABLE t PARTITION tuple((1 AS x), 2)');
SELECT formatQuery('OPTIMIZE TABLE t PARTITION (1)');
