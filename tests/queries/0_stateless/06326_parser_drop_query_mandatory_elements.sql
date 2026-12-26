-- Syntax acceptance matrix for the mandatory elements of DROP / DETACH / TRUNCATE.
-- The grammar is the one documented for these statements:
--   docs/reference/statements/drop.mdx:19
--     DROP DATABASE [IF EXISTS] db [ON CLUSTER cluster] [SYNC]
--   docs/reference/statements/drop.mdx:33
--     DROP [TEMPORARY] TABLE [IF EXISTS] [IF EMPTY] [db1.]name_1[, [db2.]name_2, ...] [ON CLUSTER cluster] [SYNC]
--   docs/reference/statements/truncate.mdx:47
--     TRUNCATE [ALL] TABLES FROM [IF EXISTS] db [LIKE | ILIKE | NOT LIKE '<pattern>'] [ON CLUSTER cluster]
--   docs/reference/statements/detach.mdx:15
--     DETACH TABLE|VIEW|DICTIONARY|DATABASE [IF EXISTS] [db.]name [ON CLUSTER cluster] [PERMANENTLY] [SYNC]
-- Five elements of that grammar are not optional: the database name of DROP DATABASE, the database
-- name after TABLES FROM, the pattern after LIKE, the pattern after ILIKE, and the table list of
-- DROP TABLE; the cluster name after ON CLUSTER is mandatory once ON CLUSTER is written. The name
-- positions take an identifier, the pattern positions take a string literal, and the cluster takes
-- an identifier or a string literal. Each of the six is checked by writing a number - which is
-- neither - in exactly that one position: the result must no longer be a DROP / TRUNCATE statement.
--
-- formatQuerySingleLine[OrNull]() runs the full parser registry (src/Parsers/registerParsers.cpp)
-- on its argument server-side and returns NULL when no registered parser accepts the string, so a
-- rejected form prints 1 and an accepted form prints its canonical single-line text. Nothing here
-- is analysed or executed, so no database and no table has to exist and the names below are
-- deliberately not created.

-- Accepted: the documented forms round-trip to their canonical text.
SELECT formatQuerySingleLine('DROP DATABASE IF EXISTS db');
SELECT formatQuerySingleLine('DROP DATABASE db ON CLUSTER c');
SELECT formatQuerySingleLine('DETACH DATABASE db SYNC');
SELECT formatQuerySingleLine('TRUNCATE TABLES FROM db');
SELECT formatQuerySingleLine('TRUNCATE ALL TABLES FROM IF EXISTS db LIKE ''a%''');
SELECT formatQuerySingleLine('TRUNCATE TABLES FROM db NOT LIKE ''a%''');
SELECT formatQuerySingleLine('TRUNCATE TABLES FROM db ILIKE ''a%''');
SELECT formatQuerySingleLine('TRUNCATE TABLES FROM db NOT ILIKE ''a%''');
SELECT formatQuerySingleLine('DROP TABLE IF EXISTS db.t1, db.t2');
SELECT formatQuerySingleLine('DROP TABLE t ON CLUSTER c');

-- Rejected: a number in a position that the grammar reserves for a name or for a pattern.
SELECT 'database_name_not_identifier', formatQuerySingleLineOrNull('DROP DATABASE 1') IS NULL;
SELECT 'tables_from_name_not_identifier', formatQuerySingleLineOrNull('TRUNCATE TABLES FROM 1') IS NULL;
SELECT 'like_pattern_not_string_literal', formatQuerySingleLineOrNull('TRUNCATE TABLES FROM db LIKE 1') IS NULL;
SELECT 'ilike_pattern_not_string_literal', formatQuerySingleLineOrNull('TRUNCATE TABLES FROM db ILIKE 1') IS NULL;
SELECT 'table_list_not_identifier', formatQuerySingleLineOrNull('DROP TABLE 1') IS NULL;
SELECT 'cluster_name_not_identifier', formatQuerySingleLineOrNull('DROP TABLE t ON CLUSTER 1') IS NULL;
