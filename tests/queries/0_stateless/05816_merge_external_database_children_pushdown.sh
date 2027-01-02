#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the SQLite library, which is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

# Every external-database child of a `Merge` table gets the filter pushed down and checked by
# `external_table_strict_query`, also when an earlier child has the same column structure.
# The SQLite tables are STRICT and the columns `Nullable`, so a filter over `id` is pushed down.

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
DB_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/merge_external.db"
trap 'mssql_cleanup; rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"' EXIT
rm -f "$DB_PATH"

sqlite3 "$DB_PATH" "
CREATE TABLE src (id INTEGER, v TEXT) STRICT;
INSERT INTO src VALUES (5, 's5'), (6, 's6'), (7, 's7');
CREATE TABLE src2 (id INTEGER, v TEXT) STRICT;
INSERT INTO src2 VALUES (5, 'q5'), (8, 'q8');
CREATE TABLE loose (id INTEGER, v TEXT);
INSERT INTO loose VALUES (5, 'w5');
"

TABLES="
CREATE TABLE t_l (id Nullable(Int64), v Nullable(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_l VALUES (1, 'l1'), (5, 'l5');
CREATE TABLE t_s (id Nullable(Int64), v Nullable(String)) ENGINE = SQLite('${DB_PATH}', 'src');
CREATE TABLE t_s2 (id Nullable(Int64), v Nullable(String)) ENGINE = SQLite('${DB_PATH}', 'src2');
CREATE TABLE t_w (id Nullable(Int64), v Nullable(String)) ENGINE = SQLite('${DB_PATH}', 'loose');
CREATE TABLE t_q (id Nullable(Int64), v Nullable(String)) ENGINE = SQLite('${DB_PATH}', query('SELECT id, v FROM src'));
CREATE TABLE m (id Nullable(Int64), v Nullable(String)) ENGINE = Merge(currentDatabase(), '^t_(l|s)$');
"

echo 'MergeTree and SQLite:'
${CLICKHOUSE_LOCAL} --query="${TABLES}
SELECT id, v FROM m WHERE id = 5 ORDER BY v;
"
${CLICKHOUSE_LOCAL} --send_logs_level=trace --query="${TABLES}
SELECT id, v FROM m WHERE id = 5 FORMAT Null;
" 2>&1 | grep -oE 'Query: SELECT .* FROM `src`.*$'

echo 'Two SQLite tables:'
${CLICKHOUSE_LOCAL} --send_logs_level=trace --query="${TABLES}
SELECT id, v FROM merge(currentDatabase(), '^t_s2?$') WHERE id = 5 FORMAT Null;
" 2>&1 | grep -oE 'Query: SELECT .* FROM `src2?`.*$' | sort

# The filter over the non-preserving side of an outer join must not reach SQLite, also after a local table
# with the same columns: the rows the join pads with NULL have to reach it.
echo 'LEFT JOIN, a local table first:'
${CLICKHOUSE_LOCAL} --query="${TABLES}
CREATE TABLE t_e (id Nullable(Int64), v Nullable(String)) ENGINE = Memory;
CREATE TABLE orders (id Int64) ENGINE = Memory;
INSERT INTO orders VALUES (5), (9);
SELECT o.id FROM orders AS o LEFT JOIN merge(currentDatabase(), '^t_(e|s)$') AS p ON o.id = p.id
WHERE p.v IS NULL ORDER BY o.id;
"

echo 'Strict mode, a filter SQLite cannot evaluate:'
${CLICKHOUSE_LOCAL} --query="${TABLES}
SELECT id, v FROM m WHERE v LIKE 's%' SETTINGS external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

echo 'Strict mode, a table without STRICT:'
${CLICKHOUSE_LOCAL} --query="${TABLES}
SELECT id, v FROM merge(currentDatabase(), '^t_(s|w)$') WHERE id = 5 SETTINGS external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

echo 'Strict mode, a query-backed table:'
${CLICKHOUSE_LOCAL} --query="${TABLES}
SELECT id, v FROM merge(currentDatabase(), '^t_(l|q)$') WHERE id = 5 SETTINGS external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

start_fake_mssql_server main

OTHER_TABLES="
SET enable_mssql = 1, enable_oracle = 1;
CREATE TABLE a_l (id Int32, name Nullable(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO a_l VALUES (2, 'l2');
CREATE TABLE z_ms (id Int32, name Nullable(String))
    ENGINE = MSSQL('127.0.0.1:${MSSQL_PORT}', 'testdb', 'numbers', 'tester', 'Pass word 😀') SETTINGS trust_server_certificate = 1;
CREATE TABLE m_ms (id Int32, name Nullable(String)) ENGINE = Merge(currentDatabase(), '^(a_l|z_ms)\$');
CREATE TABLE a_o (x Int64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE z_or (x Int64) ENGINE = Oracle('127.0.0.1:1', 'service', query('SELECT 1 AS x FROM dual'), 'user', 'password');
CREATE TABLE m_or (x Int64) ENGINE = Merge(currentDatabase(), '^(a_o|z_or)\$');
"

echo 'MergeTree and MSSQL:'
${CLICKHOUSE_LOCAL} --query="${OTHER_TABLES}
SELECT id, name FROM m_ms WHERE id = 2 ORDER BY name;
"
mssql_new_log_lines main '^query: SELECT'

echo 'Strict mode, MergeTree and MSSQL:'
${CLICKHOUSE_LOCAL} --query="${OTHER_TABLES}
SELECT id, name FROM m_ms WHERE name LIKE 't%' SETTINGS external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

# Nothing listens on the port 1: the query is refused before a connection is made.
echo 'Strict mode, MergeTree and a query-backed Oracle table:'
${CLICKHOUSE_LOCAL} --query="${OTHER_TABLES}
SELECT x FROM m_or WHERE x = 1 SETTINGS external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

${CLICKHOUSE_CLIENT} --multiquery --query "
CREATE TABLE t_l (id Nullable(Int64), v Nullable(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_l VALUES (1, 'l1'), (5, 'l5');
CREATE TABLE t_my (id Nullable(Int64), v Nullable(String))
    ENGINE = MySQL('127.0.0.1:${CLICKHOUSE_PORT_MYSQL}', currentDatabase(), 't_l', 'default', '')
    SETTINGS connect_timeout = 100, connection_wait_timeout = 100;
CREATE TABLE m_my (id Nullable(Int64), v Nullable(String)) ENGINE = Merge(currentDatabase(), '^t_(l|my)\$');
CREATE TABLE t_s (id Nullable(Int64), v Nullable(String)) ENGINE = SQLite('${DB_PATH}', 'src');
DROP USER IF EXISTS pg_self_${CLICKHOUSE_DATABASE};
CREATE USER pg_self_${CLICKHOUSE_DATABASE} IDENTIFIED WITH plaintext_password BY 'pgpass';
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO pg_self_${CLICKHOUSE_DATABASE};
CREATE TABLE t_pg (id Nullable(Int64), v Nullable(String))
    ENGINE = PostgreSQL('localhost:${CLICKHOUSE_PORT_POSTGRESQL}', '${CLICKHOUSE_DATABASE}', 't_l', 'pg_self_${CLICKHOUSE_DATABASE}', 'pgpass');
CREATE TABLE m_pg (id Nullable(Int64), v Nullable(String)) ENGINE = Merge(currentDatabase(), '^t_(l|pg)\$');
CREATE TABLE t_q (id Nullable(Int64), v Nullable(String)) ENGINE = SQLite('${DB_PATH}', query('SELECT id, v FROM src'));
CREATE TABLE m_s (id Nullable(Int64), v Nullable(String)) ENGINE = Merge(currentDatabase(), '^t_s\$');
DROP USER IF EXISTS strict_${CLICKHOUSE_DATABASE};
CREATE USER strict_${CLICKHOUSE_DATABASE} IDENTIFIED WITH plaintext_password BY 'strictpass' SETTINGS external_table_strict_query = 1;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO strict_${CLICKHOUSE_DATABASE};
CREATE TABLE r_s (id Nullable(Int64), v Nullable(String))
    AS remote('127.0.0.2', currentDatabase(), t_s, 'strict_${CLICKHOUSE_DATABASE}', 'strictpass');
CREATE TABLE r_d (id Nullable(Int64), v Nullable(String)) AS remote('127.0.0.2', currentDatabase(), t_s);
CREATE TABLE mv_src (id Nullable(Int64), v Nullable(String)) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_definer TO t_s DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id, v FROM mv_src;
CREATE MATERIALIZED VIEW mv_none TO t_s SQL SECURITY NONE AS SELECT id, v FROM mv_src;
"

echo 'MergeTree and MySQL:'
${CLICKHOUSE_CLIENT} --send_logs_level=trace --query "
SELECT id, v FROM m_my WHERE id = 5 FORMAT Null;
" 2>&1 | grep -oE 'Query: SELECT .* FROM `[^`]+`\.`t_l`.*$'

echo 'MergeTree and PostgreSQL:'
${CLICKHOUSE_CLIENT} --send_logs_level=trace --query "
SELECT id, v FROM m_pg WHERE id = 5 FORMAT Null;
" 2>&1 | grep -oE 'Query: SELECT .* FROM "t_l".*$'

# The receiving side of a serialized query plan has no query tree until it analyzes the read itself.
echo 'Serialized query plan:'
${CLICKHOUSE_CLIENT} --query "
SELECT id, v FROM remote('127.0.0.2', currentDatabase(), t_s) WHERE id = 5
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
"

echo 'Serialized query plan, strict mode:'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
SELECT id, v FROM remote('127.0.0.2', currentDatabase(), t_s) WHERE v LIKE 's%'
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

echo 'Serialized query plan, strict mode, a filter SQLite evaluates:'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
SELECT id, v FROM remote('127.0.0.2', currentDatabase(), t_s) WHERE id = 5
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, external_table_strict_query = 1;
" 2>&1 | grep -c 'INCORRECT_QUERY'

echo 'Serialized query plan, strict mode of the remote user:'
for t in t_s t_q m_s; do
    ${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
    SELECT id, v FROM remote('127.0.0.2', currentDatabase(), $t, 'strict_${CLICKHOUSE_DATABASE}', 'strictpass') WHERE v LIKE 's%'
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
    " 2>&1 | grep -c 'INCORRECT_QUERY'
done

# A received plan may have left the filter on an earlier server, so strict mode rejects any external read from one.
echo 'Serialized query plan, strict mode of the remote user, no filter:'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
SELECT id, v FROM remote('127.0.0.2', currentDatabase(), m_s, 'strict_${CLICKHOUSE_DATABASE}', 'strictpass') ORDER BY id
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
" 2>&1 | grep -c 'INCORRECT_QUERY'

echo 'Serialized query plan, strict mode, a materialized view with SQL SECURITY DEFINER or NONE:'
for t in mv_definer mv_none; do
    ${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
    SELECT id, v FROM remote('127.0.0.2', currentDatabase(), $t) WHERE v LIKE 's%'
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, external_table_strict_query = 1;
    " 2>&1 | grep -c 'INCORRECT_QUERY'
done

echo 'Serialized query plan through two servers, strict mode of the last user:'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
SELECT id, v FROM remote('127.0.0.2', currentDatabase(), r_s) WHERE v LIKE 's%'
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
" 2>&1 | grep -c 'INCORRECT_QUERY'

echo 'Serialized query plan through two servers, strict mode of the first user:'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
SELECT id, v FROM remote('127.0.0.2', currentDatabase(), r_d, 'strict_${CLICKHOUSE_DATABASE}', 'strictpass') WHERE v LIKE 's%'
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, allow_push_predicate_ast_for_distributed_subqueries = 0;
" 2>&1 | grep -c 'INCORRECT_QUERY'

${CLICKHOUSE_CLIENT} --query "DROP TABLE mv_definer, mv_none, mv_src, m_my, m_pg, m_s, r_d, r_s, t_my, t_pg, t_q, t_s, t_l"
${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS pg_self_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS strict_${CLICKHOUSE_DATABASE}"
