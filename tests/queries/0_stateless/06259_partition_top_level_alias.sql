-- A top-level alias in a partition expression is formatted inside the parentheses, so the query parses back.
SELECT formatQuerySingleLine('OPTIMIZE TABLE t PARTITION (1 AS x)') AS f, formatQuerySingleLineOrNull(f) = f;
SELECT formatQuerySingleLine('ALTER TABLE t DROP PARTITION (1 AS x)') AS f, formatQuerySingleLineOrNull(f) = f;
SELECT formatQuerySingleLine('CHECK TABLE t PARTITION (1 AS x)') AS f, formatQuerySingleLineOrNull(f) = f;
SELECT formatQuerySingleLine('DELETE FROM t IN PARTITION (1 AS x) WHERE 1') AS f, formatQuerySingleLineOrNull(f) = f;
SELECT formatQuerySingleLine('ALTER TABLE t DELETE IN PARTITION (1 AS x) WHERE 1') AS f, formatQuerySingleLineOrNull(f) = f;
SELECT formatQuerySingleLine('ALTER TABLE t DROP PARTITION (tuple(1, 2) AS x)') AS f, formatQuerySingleLineOrNull(f) = f;

-- The same partition from the AST JSON format.
SELECT formatQueryFromJSON('{"type":"OptimizeQuery","table":{"type":"Identifier","name":"t"},"partition":{"type":"Partition","value":{"type":"Literal","value":{"field_type":"UInt64","value":1},"alias":"x","parenthesized":true},"fields_count":1}}') AS f, formatQuerySingleLineOrNull(f) = f;

-- A nested alias stays inside the parentheses.
SELECT formatQuery('OPTIMIZE TABLE t PARTITION tuple((1 AS x), 2)');
SELECT formatQuery('OPTIMIZE TABLE t PARTITION (1)');
