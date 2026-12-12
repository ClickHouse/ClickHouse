-- Grammar of one column declaration in CREATE TABLE. Documented in
-- docs/reference/statements/create/table.mdx:
--     name1 [type1] [NULL|NOT NULL] [DEFAULT|MATERIALIZED|EPHEMERAL|ALIAS expr1]
--           [COMMENT 'comment for column'] [compression_codec] [TTL expr1]
-- plus STATISTICS, COLLATE, PRIMARY KEY and per-column SETTINGS, which "can be written in any
-- order, and each of them at most once", and are printed back in the canonical order COMMENT,
-- CODEC, STATISTICS, TTL, COLLATE, SETTINGS (same file). EPHEMERAL takes an optional expression,
-- so a column that has neither a type nor an expression cannot be declared.
--
-- Every declaration is handed to formatQuerySingleLine as a string, so that the *server* parses
-- it. A malformed CREATE TABLE typed at the client is rejected by the client's own parser before
-- it is ever sent (02269_create_table_with_collation.sql asserts clientError for exactly that),
-- so writing these declarations out directly would not reach the server parser at all.
--
-- The accepted declarations assert the canonical text they format back to; the rejected ones
-- assert only the error code.

SELECT '-- accepted: each modifier in its documented form, formatted back canonically';
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 NOT NULL) ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (x String NULL COLLATE utf8_bin) ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (x String COMMENT ''c'' COLLATE utf8_bin) ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 EPHEMERAL COMMENT ''c'') ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 STATISTICS(tdigest)) ENGINE = MergeTree ORDER BY x');
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 SETTINGS (max_compress_block_size = 1)) ENGINE = MergeTree ORDER BY x');

SELECT '-- NOT is only a modifier as part of NOT NULL, both after the type and after a default';
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 NOT 1) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 DEFAULT 1 NOT 5) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- DEFAULT, MATERIALIZED and ALIAS must be followed by an expression';
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 DEFAULT) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 MATERIALIZED) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 ALIAS) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- EPHEMERAL may omit its expression, but then the column needs a type';
SELECT formatQuerySingleLine('CREATE TABLE t (x EPHEMERAL) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- a column name followed only by a modifier keyword declares no type at all';
SELECT formatQuerySingleLine('CREATE TABLE t (x PRIMARY KEY) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- COMMENT must be followed by a string literal, after EPHEMERAL and on its own';
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 EPHEMERAL COMMENT 5) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 COMMENT 5) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- STATISTICS and TTL must be followed by their argument';
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 STATISTICS) ENGINE = MergeTree ORDER BY x'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 TTL) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- COLLATE needs a known collation name, both right after NULL and later in the list';
SELECT formatQuerySingleLine('CREATE TABLE t (x String NULL COLLATE utf8) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (x String COMMENT ''c'' COLLATE utf8) ENGINE = Memory'); -- { serverError SYNTAX_ERROR }

SELECT '-- per-column SETTINGS is a comma-separated list in brackets that has to be closed';
SELECT formatQuerySingleLine('CREATE TABLE t (x Int32 SETTINGS (max_compress_block_size = 1 min_compress_block_size = 2)) ENGINE = MergeTree ORDER BY x'); -- { serverError SYNTAX_ERROR }
