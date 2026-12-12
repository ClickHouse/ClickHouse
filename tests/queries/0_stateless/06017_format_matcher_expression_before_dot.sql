-- A literal or an aliased expression before `.*` / `.COLUMNS(...)` is formatted in parentheses: without them
-- `1.*` lexes as the float `1.`, and `(t) AS x.*` puts the dot on the alias.

-- The query found by the AST fuzzer. Debug builds check that its formatted text parses back.
SELECT 0 .* FORMAT Null;

SELECT q, formatQuerySingleLine(q) AS f, formatQuerySingleLineOrNull(f) = f
FROM values('q String',
    'SELECT 1 .*', 'SELECT -1 .*', 'SELECT 1 .* EXCEPT (a)', 'SELECT 1 .COLUMNS(a)', 'SELECT 1 .COLUMNS(\'a\')',
    'SELECT 1 .* LIKE \'a\'', 'SELECT a + 1 .*', 'SELECT (1 AS x).*', 'SELECT (t AS x).*',
    'SELECT (tuple(1, 2) AS t).COLUMNS(a)', 'SELECT (1).*', 'SELECT (1, 2).*', 'SELECT f(x).*', 'SELECT x[1] .*');

-- A query rebuilt from its JSON AST has no source parentheses.
SELECT q, formatQueryFromJSON(parseQueryToJSON(q)) AS j, j = formatQuerySingleLine(q)
FROM values('q String',
    'SELECT (a + b).*', 'SELECT (a + b).COLUMNS(c)', 'SELECT (a + b).COLUMNS(\'c\')', 'SELECT (-(-a)).*', 'SELECT (x).*',
    'SELECT (t AS x).*', 'SELECT 1 .*');

-- A view stores its formatted query, which is parsed again when the view is attached.
CREATE VIEW v AS SELECT 1 .*;
DETACH TABLE v;
ATTACH TABLE v;
DROP TABLE v;
-- Temporary line to make the flaky check run this test.
