-- Every optional clause of ALTER NAMED COLLECTION accepts one kind of token, and the two list
-- clauses need one element after every comma.
--
-- Expected behaviour source: the `ALTER NAMED COLLECTION` syntax block of
-- `ParserAlterNamedCollectionQuery::getDocumentation()` in
-- src/Parsers/ParserAlterNamedCollectionQuery.cpp:
--     ALTER NAMED COLLECTION [IF EXISTS] name [ON CLUSTER cluster]
--     [ SET key_name1 = 'some value' [[NOT] OVERRIDABLE], ... ] | [ DELETE key_name3, ... ]
-- So the name is an identifier, the cluster is an identifier or a string literal, SET takes
-- `key = value` pairs and DELETE takes keys.
--
-- `formatQuerySingleLineOrNull` is documented to return NULL for a query it cannot parse, so it
-- reports the verdict of the parser as a value. The parser is driven through that function, so this
-- test alters no named collection and does not touch the server-wide collection namespace.

-- A statement that puts the wrong kind of token into exactly one clause is not an ALTER NAMED
-- COLLECTION statement: the parser rejects the whole statement instead of reading the clause as
-- something else.
SELECT 'name', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION 1 SET a = 1') IS NULL;
SELECT 'ON without CLUSTER', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION c ON x SET a = 1') IS NULL;
SELECT 'cluster', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION c ON CLUSTER 1 SET a = 1') IS NULL;

-- SET takes at least one pair and DELETE at least one key, and a comma in either list must be
-- followed by one more element.
SELECT 'SET without a pair', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION c SET') IS NULL;
SELECT 'SET comma without a pair', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION c SET a = 1,') IS NULL;
SELECT 'DELETE without a key', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION c DELETE') IS NULL;
SELECT 'DELETE comma without a key', formatQuerySingleLineOrNull('ALTER NAMED COLLECTION c DELETE a,') IS NULL;

-- Every clause of the syntax block, with the token it takes, is accepted. The second column shows
-- that the formatted statement parses back to itself.
SELECT formatQuerySingleLineOrNull('ALTER NAMED COLLECTION IF EXISTS c ON CLUSTER test_shard_localhost SET a = \'2\' OVERRIDABLE, b = \'3\' NOT OVERRIDABLE') AS f, formatQuerySingleLineOrNull(f) = f;

-- A quoted identifier is a name and a string literal is a cluster, so the statements above are
-- rejected for the kind of their token, not for its characters.
SELECT formatQuerySingleLineOrNull('ALTER NAMED COLLECTION `1` ON CLUSTER \'test_shard_localhost\' DELETE a, b') AS f, formatQuerySingleLineOrNull(f) = f;
