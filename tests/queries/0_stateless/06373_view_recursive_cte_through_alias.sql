-- A view whose recursive CTE has the name of an `Alias` of that view. Asking whether the view needs the whole query
-- (`readRequiresFullQuery`) took the unqualified name of the CTE for the `Alias`, which leads back to the view, and
-- recursed until `TOO_DEEP_RECURSION`.

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- Created from another database, so that the dependency of the view on the name of its CTE does not point to the `Alias`.
CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.v AS
WITH RECURSIVE a AS
(
    SELECT 1 AS x
    UNION ALL
    SELECT x + 1 FROM a WHERE x < 3
)
SELECT * FROM a;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.a ENGINE = Alias('v');

-- A query parameter in the definition of a view would make it a parameterized view.
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE VIEW w AS SELECT * FROM a;
USE {CLICKHOUSE_DATABASE:Identifier};

SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.a ORDER BY x SETTINGS analyzer_inline_views = 0;
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.w SETTINGS analyzer_inline_views = 0;
SELECT count() FROM remote('127.0.0.2', {CLICKHOUSE_DATABASE_1:Identifier}, w)
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, analyzer_inline_views = 0;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
