#!/usr/bin/env bash
# The names in the body of a SQL function get the database of the `CREATE` that calls it (issue #123489).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

F=${CLICKHOUSE_DATABASE}
OTHER=${CLICKHOUSE_DATABASE}_other

$CLICKHOUSE_CLIENT --query "
DROP DATABASE IF EXISTS ${OTHER};
CREATE DATABASE ${OTHER};

CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toUInt64(42) AS v')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY e (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toUInt64(99) AS v')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY ${CLICKHOUSE_DATABASE} (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toUInt64(42) AS v')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY currentDatabase (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toUInt64(99) AS v')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE src (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO src VALUES (42);
CREATE TABLE ${OTHER}.src (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO ${OTHER}.src VALUES (7);

CREATE OR REPLACE FUNCTION ${F}_dict AS x -> dictGet(d, 'v', x);
CREATE OR REPLACE FUNCTION ${F}_table AS () -> (SELECT max(v) FROM src);
CREATE OR REPLACE FUNCTION ${F}_cte AS () -> (WITH src AS (SELECT v + 1000 AS v, v AS src FROM src AS src) SELECT max(v) FROM src);
CREATE OR REPLACE FUNCTION ${F}_cte_twice AS () -> (WITH src AS (SELECT v + 1000 AS v FROM src), src AS (SELECT v + 1 AS v FROM src) SELECT max(v) FROM src SETTINGS analyzer_compatibility_allow_cte_redefinition = 1);
CREATE OR REPLACE FUNCTION ${F}_in AS (x, a) -> x IN a;
CREATE OR REPLACE FUNCTION ${F}_in_column AS x -> x IN arr;
CREATE OR REPLACE FUNCTION ${F}_alias AS x -> (WITH 'd' AS e SELECT (SELECT dictGet(e, 'v', x) AS e));
CREATE OR REPLACE FUNCTION ${F}_alias_column AS x -> if(('d' AS e) = '', 0, dictGet(e, 'v', x));
CREATE OR REPLACE FUNCTION ${F}_alias_constant AS x -> (WITH s AS e, concat('d', '') AS s SELECT (WITH 'd' AS s SELECT dictGet(e, 'v', x)));
CREATE OR REPLACE FUNCTION ${F}_argument AS x -> (WITH (y, e) -> dictGet(e, 'v', y) AS f SELECT f(x, 'd'));
CREATE OR REPLACE FUNCTION ${F}_alias_lambda AS x -> arraySum(y -> if(('d' AS e) = '', 0, dictGet(e, 'v', y)), [x]);
CREATE OR REPLACE FUNCTION ${F}_alias_string AS x -> (dictGet('d' AS s, 'v', x), s);
CREATE OR REPLACE FUNCTION ${F}_alias_table AS () -> (SELECT max(b.v) FROM (SELECT toUInt64(6) AS v) AS src, src AS b);
CREATE OR REPLACE FUNCTION ${F}_no_parentheses AS x -> dictGet(currentDatabase, 'v', x);
CREATE OR REPLACE FUNCTION ${F}_case AS x -> x IN (WITH SRC AS (SELECT toUInt64(6) AS v) SELECT v FROM src SETTINGS enable_case_insensitive_syntax = 1);

CREATE TABLE t (id UInt64, u ALIAS length('x' AS d), v ALIAS ${F}_dict(id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t (id) VALUES (1), (2);

CREATE TABLE ${OTHER}.t_own_name (id UInt64, d ALIAS ${F}_dict(id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${OTHER}.t_own_name (id) VALUES (1);

CREATE VIEW ${OTHER}.view_table AS SELECT ${F}_table() AS src;
CREATE VIEW ${OTHER}.view_cte AS SELECT ${F}_cte() AS r;
CREATE VIEW ${OTHER}.view_cte_twice AS SELECT ${F}_cte_twice() AS r;
CREATE VIEW ${OTHER}.view_outer_cte AS WITH src AS (SELECT toUInt64(1) AS v) SELECT ${F}_table() AS r, v FROM src;

CREATE TABLE ins (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW ${OTHER}.mv ENGINE = MergeTree ORDER BY tuple() AS SELECT id, assumeNotNull(${F}_table()) AS r FROM ins AS src;
INSERT INTO ins VALUES (1);
CREATE VIEW ${OTHER}.view_dict_alias AS SELECT ${F}_dict(1) AS d;
CREATE VIEW ${OTHER}.view_dict AS SELECT ${F}_dict(id) AS r FROM (SELECT 1 AS id) AS d WHERE (SELECT 'x' AS d) = 'x' AND arrayExists(y -> ('x' AS d) = y, ['x']);
-- The alias and the argument have the name of the database that the dictionary gets.
CREATE VIEW ${OTHER}.view_database AS WITH CAST(tuple('e'), 'Tuple(d String)') AS ${CLICKHOUSE_DATABASE} SELECT ${F}_dict(toUInt64(1)) AS r, arraySum(${CLICKHOUSE_DATABASE} -> ${F}_dict(${CLICKHOUSE_DATABASE}), [toUInt64(1)]) AS s;
-- The column list names the output columns, it does not change what the function reads.
CREATE VIEW ${OTHER}.view_columns (d, r) AS SELECT 'e', ${F}_dict(toUInt64(1)) UNION ALL SELECT toString(id), ${F}_dict(id) FROM (SELECT toUInt64(1) AS id);
CREATE MATERIALIZED VIEW ${OTHER}.rmv REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() AS SELECT assumeNotNull(${F}_table()) AS r;
SYSTEM WAIT VIEW ${OTHER}.rmv;

-- These names are a column, an alias, an argument of a lambda or a function, not a table or a dictionary.
CREATE TABLE ${OTHER}.t_in (id UInt64, arr Array(UInt64), v ALIAS ${F}_in(id, arr)) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${OTHER}.t_in (id, arr) VALUES (1, [1]), (2, [1]);
CREATE TABLE ${OTHER}.t_alias (id UInt64, v ALIAS ${F}_alias_column(id), w ALIAS ${F}_alias_lambda(id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${OTHER}.t_alias (id) VALUES (1);
-- An async insert is flushed with another current database, so the strings that INSERT looks up (here and in mv_marked) have a database.
CREATE TABLE ${OTHER}.t_default (id UInt64, d String DEFAULT '${CLICKHOUSE_DATABASE}.e', v UInt64 DEFAULT ${F}_dict(id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${OTHER}.t_default (id) VALUES (1);
CREATE VIEW ${OTHER}.view_no_parentheses AS SELECT ${F}_no_parentheses(toUInt64(1)) AS r;
CREATE VIEW ${OTHER}.view_alias AS SELECT ${F}_alias(toUInt64(1)) AS r;
CREATE VIEW ${OTHER}.view_alias_constant AS SELECT ${F}_alias_constant(toUInt64(1)) AS r;
CREATE VIEW ${OTHER}.view_alias_string AS SELECT ${F}_alias_string(toUInt64(1)) AS r;
CREATE VIEW ${OTHER}.view_argument AS SELECT ${F}_argument(toUInt64(1)) AS r;
CREATE VIEW ${OTHER}.view_alias_table AS SELECT ${F}_alias_table() AS r;
CREATE VIEW ${OTHER}.view_case AS WITH 'e' AS D SELECT ${F}_dict(toUInt64(1)) AS r UNION ALL SELECT 1 WHERE 0 SETTINGS enable_case_insensitive_syntax = 1;
CREATE TABLE ${OTHER}.t_case (id UInt64, CONSTRAINT c CHECK ${F}_case(id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${OTHER}.t_case VALUES (6);
SELECT 't_alias', v, w FROM ${OTHER}.t_alias;
SELECT 't_default', v FROM ${OTHER}.t_default;
SELECT 'view_no_parentheses', * FROM ${OTHER}.view_no_parentheses;
SELECT 'view_alias', * FROM ${OTHER}.view_alias;
SELECT 'view_alias_constant', * FROM ${OTHER}.view_alias_constant;
SELECT 'view_alias_string', * FROM ${OTHER}.view_alias_string;
SELECT 'view_argument', * FROM ${OTHER}.view_argument;
SELECT 'view_alias_table', * FROM ${OTHER}.view_alias_table;
SELECT 'view_case', * FROM ${OTHER}.view_case;
SELECT 't_case', id FROM ${OTHER}.t_case;

-- With this setting the names in the body are marked as tables before they are inlined.
SET skip_redundant_aliases_in_udf = 1;
CREATE TABLE ${OTHER}.t_marked (id UInt64, arr Array(UInt64), v ALIAS ${F}_dict(id), w ALIAS ${F}_in_column(id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${OTHER}.t_marked (id, arr) VALUES (1, [1]), (2, [1]);
ALTER TABLE ${OTHER}.t_marked ADD COLUMN u UInt64 ALIAS if(('${CLICKHOUSE_DATABASE}.e' AS d) = '', 0, ${F}_dict(id));
CREATE VIEW ${OTHER}.view_argument_marked AS WITH d -> ${F}_dict(toUInt64(1)) AS f SELECT f('e') AS r;
SELECT 'view_argument_marked', * FROM ${OTHER}.view_argument_marked;
CREATE TABLE ins_marked (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv_marked ENGINE = MergeTree ORDER BY tuple() AS WITH '${CLICKHOUSE_DATABASE}.e' AS d SELECT ${F}_dict(id) AS r FROM ins_marked;
INSERT INTO ins_marked VALUES (1);
ALTER TABLE mv_marked MODIFY QUERY WITH '${CLICKHOUSE_DATABASE}.e' AS d SELECT ${F}_dict(id) + 1 AS r FROM ins_marked;
INSERT INTO ins_marked VALUES (1);
SELECT 'mv_marked', r FROM mv_marked ORDER BY r;
"

$CLICKHOUSE_CLIENT --query "
USE ${OTHER};
SELECT 't', id, v FROM ${CLICKHOUSE_DATABASE}.t ORDER BY id;
SELECT 't_own_name', d FROM t_own_name;
SELECT 'view_table', * FROM view_table;
SELECT 'view_cte', * FROM view_cte;
SELECT 'view_cte_twice', * FROM view_cte_twice;
SELECT 'view_outer_cte', * FROM view_outer_cte;
SELECT 'mv', r FROM mv;
SELECT 'view_dict_alias', * FROM view_dict_alias;
SELECT 'view_dict', * FROM view_dict;
SELECT 'view_database', * FROM view_database;
SELECT 'view_columns', r FROM view_columns;
SELECT 'rmv', r FROM rmv;
SELECT 't_in', id, v FROM t_in ORDER BY id;
SELECT 't_marked', id, v, w, u FROM t_marked ORDER BY id;
DELETE FROM ${CLICKHOUSE_DATABASE}.t WHERE v = 42;
SELECT 'left', id FROM ${CLICKHOUSE_DATABASE}.t;
"

$CLICKHOUSE_CLIENT --query "
DROP DATABASE ${OTHER};
DROP TABLE mv_marked, ins_marked, t, ins, src;
DROP DICTIONARY d;
DROP DICTIONARY e;
DROP DICTIONARY ${CLICKHOUSE_DATABASE};
DROP DICTIONARY currentDatabase;
DROP FUNCTION ${F}_dict;
DROP FUNCTION ${F}_table;
DROP FUNCTION ${F}_cte;
DROP FUNCTION ${F}_cte_twice;
DROP FUNCTION ${F}_in;
DROP FUNCTION ${F}_in_column;
DROP FUNCTION ${F}_alias;
DROP FUNCTION ${F}_alias_column;
DROP FUNCTION ${F}_alias_constant;
DROP FUNCTION ${F}_argument;
DROP FUNCTION ${F}_alias_lambda;
DROP FUNCTION ${F}_alias_string;
DROP FUNCTION ${F}_alias_table;
DROP FUNCTION ${F}_no_parentheses;
DROP FUNCTION ${F}_case;
"
