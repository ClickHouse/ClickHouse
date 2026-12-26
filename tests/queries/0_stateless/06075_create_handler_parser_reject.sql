-- Each optional clause of CREATE/ALTER HANDLER accepts one kind of token, and the query of the
-- AS clause may be wrapped in one pair of parentheses.
--
-- Expected behaviour source: the `CREATE HANDLER` syntax block of
-- `ParserCreateHandlerQuery::getDocumentation()` in src/Parsers/ParserCreateHandlerQuery.cpp:
--     CREATE HANDLER [IF NOT EXISTS] name [ON CLUSTER cluster] [PROTOCOL protocol_name|ANY]
--     URL [PREFIX|REGEXP] '/path' [METHODS (GET, POST)] [TYPE query] AS [SELECT|INSERT|...] ...
-- So the handler name, the cluster, the protocol name and the type are identifiers, the URL is a
-- string literal, and "the query can be put in parentheses for disambiguation".
--
-- `formatQuerySingleLineOrNull` is documented to return NULL for a query it cannot parse, so it
-- reports the verdict of the parser as a value. The parser is driven through that function, so this
-- test creates no handler and does not touch the server-wide handler namespace.

-- A statement that puts the wrong kind of token into exactly one clause is not a HANDLER statement:
-- the parser rejects the whole statement instead of reading the clause as something else.
SELECT 'name', formatQuerySingleLineOrNull('CREATE HANDLER 42 URL \'/x\' AS SELECT 1') IS NULL;
SELECT 'cluster', formatQuerySingleLineOrNull('CREATE HANDLER h ON CLUSTER 42 URL \'/x\' AS SELECT 1') IS NULL;
SELECT 'protocol', formatQuerySingleLineOrNull('CREATE HANDLER h PROTOCOL 42 URL \'/x\' AS SELECT 1') IS NULL;
SELECT 'url', formatQuerySingleLineOrNull('CREATE HANDLER h URL 42 AS SELECT 1') IS NULL;
SELECT 'type', formatQuerySingleLineOrNull('CREATE HANDLER h URL \'/x\' TYPE 42 AS SELECT 1') IS NULL;

-- The parenthesized form of the AS clause takes a query and one closing bracket.
SELECT 'as query', formatQuerySingleLineOrNull('CREATE HANDLER h URL \'/x\' AS (42)') IS NULL;
SELECT 'as closing bracket', formatQuerySingleLineOrNull('CREATE HANDLER h URL \'/x\' AS (SHOW DATABASES') IS NULL;

-- The same clauses with the token they take are accepted. The second column shows that the formatted
-- statement parses back to itself: the server re-parses the stored text of a handler whenever the
-- handler is reloaded or invoked.
SELECT formatQuerySingleLineOrNull('CREATE HANDLER h ON CLUSTER c PROTOCOL p URL \'/x\' TYPE query AS SELECT 1') AS f, formatQuerySingleLineOrNull(f) = f;

-- `SHOW DATABASES` is one of the query kinds that `ParserQuery` does not accept inside parentheses on
-- their own, so `AS (SHOW DATABASES)` is where the wrapping pair of parentheses is consumed. They are
-- only a disambiguation wrapper, so the formatted statement does not keep them.
SELECT formatQuerySingleLineOrNull('CREATE HANDLER h URL \'/x\' AS (SHOW DATABASES)') AS f, formatQuerySingleLineOrNull(f) = f;
SELECT formatQuerySingleLineOrNull('ALTER HANDLER h ON CLUSTER c PROTOCOL p URL REGEXP \'/x/(.+)\' METHODS (GET, POST) TYPE query AS (SHOW DATABASES)') AS f, formatQuerySingleLineOrNull(f) = f;
