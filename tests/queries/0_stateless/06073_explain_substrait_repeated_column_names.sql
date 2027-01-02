-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_repeated_names;
CREATE TABLE t_substrait_repeated_names (x Int64, y Int64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_substrait_repeated_names VALUES (1, 2);

SELECT JSONExtract(explain, 'relations', 1, 'root', 'input', 'set', 'inputs', 2, 'read', 'baseSchema', 'names', 'Array(String)')
FROM (EXPLAIN SUBSTRAIT SELECT x, x FROM t_substrait_repeated_names UNION ALL SELECT x, y FROM t_substrait_repeated_names);

-- The DISTINCT covers both columns.
SELECT arrayMap(
    expression -> JSONExtractUInt(expression, 'selection', 'directReference', 'structField', 'field'),
    JSONExtractArrayRaw(explain, 'relations', 1, 'root', 'input', 'aggregate', 'groupingExpressions'))
FROM (EXPLAIN SUBSTRAIT SELECT x, x FROM t_substrait_repeated_names UNION DISTINCT SELECT x, y FROM t_substrait_repeated_names);

DROP TABLE t_substrait_repeated_names;
