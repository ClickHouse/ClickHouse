#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: MySQL, MongoDB and YTsaurus are not in that build
# no-replicated-database: a named collection is server-global, not database-scoped

# A new `CREATE TABLE ... AS mysql(...)`, `AS mongodb(...)`, `AS ytsaurus(...)`, `AS executable(...)`, `AS fuzzQuery(...)` or
# `AS fuzzJSON(...)` without a column list is stored as a table of the engine, with the arguments as they are written,
# without `structure`, the `SETTINGS` of the call as the `SETTINGS` of the table.
# A query with a column list, a copy `AS` such a table and a call with an argument that is not a literal, a name or
# `key = value` of these keep the table function: the engine would store the value of the expression.
# Only `mysql` opens a connection when the table is created: to this server, over its MySQL port.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

NC_FJ="nc_fj_06319_${CLICKHOUSE_DATABASE}"
NC_MY="nc_my_06319_${CLICKHOUSE_DATABASE}"
MY="'127.0.0.1:${CLICKHOUSE_PORT_MYSQL}', '${CLICKHOUSE_DATABASE}'"

# The tables are dropped before the collections they use.
trap '${CLICKHOUSE_CLIENT} -q "SET ast_fuzzer_any_query = 0; DROP TABLE IF EXISTS t_fj_nc; DROP TABLE IF EXISTS t_fj_nc_expr; DROP TABLE IF EXISTS t_my_nc; DROP TABLE IF EXISTS t_my_nc_settings" && ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS ${NC_FJ}; DROP NAMED COLLECTION IF EXISTS ${NC_MY}"' EXIT

show_tables="SELECT name, engine, replaceAll(replaceAll(create_table_query, currentDatabase(), 'db'), ':${CLICKHOUSE_PORT_MYSQL}', ':PORT') FROM system.tables WHERE database = currentDatabase() AND name != 'src'"

# ast_fuzzer_any_query = 0: the AST fuzzer must not replay these DDLs as clones that outlive the collections.
${CLICKHOUSE_CLIENT} -q "$(cat <<EOF
SET send_logs_level = 'fatal'; -- failed connection tries are ok, if it succeeded after retry.
SET ast_fuzzer_any_query = 0;
SET enable_ytsaurus_table_function = 1, enable_ytsaurus_table_engine = 1;
SET allow_nondeterministic_engine_arguments = 1; -- for getMacro

CREATE TABLE src (key UInt32, s String) ENGINE = TinyLog;
INSERT INTO src VALUES (1, 'a'), (2, 'b');

DROP NAMED COLLECTION IF EXISTS ${NC_FJ};
DROP NAMED COLLECTION IF EXISTS ${NC_MY};
CREATE NAMED COLLECTION ${NC_FJ} AS json_str = '{}';
CREATE NAMED COLLECTION ${NC_MY} AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_MYSQL}, user = 'default', password = '', database = '${CLICKHOUSE_DATABASE}', table = 'src';

CREATE TABLE t_fq AS fuzzQuery('SELECT 1', 500, 5);
CREATE TABLE t_fj AS fuzzJSON('{"a": 1}', 5);
CREATE TABLE t_fj_nc AS fuzzJSON(${NC_FJ}, random_seed = 5);
-- The script is looked up when the table is read. The engine stores the name of the format as a string.
CREATE TABLE t_ex AS executable('s_06319.sh a', TSV, 'x UInt8', (SELECT key FROM src), SETTINGS command_read_timeout = 100);
-- The engine takes the options before the oid columns: the empty options are the only argument that is not written.
CREATE TABLE t_mongo AS mongodb('127.0.0.1:1', 'db', 'c', 'u', 'secret_06319', 'x UInt8', oid_columns = 'x');
CREATE TABLE t_mongo_uri AS mongodb('mongodb://u:secret_06319@127.0.0.1:1/db', 'c', 'x UInt8');
CREATE TABLE t_yt AS ytsaurus('http://localhost:1', '//tmp/t', 'secret_06319', 'x UInt64', SETTINGS max_streams = 8);
-- The engine does not read the setting of the function, so its value is stored in the table. The call has precedence over it.
SET ytsaurus_check_table_schema = 0;
CREATE TABLE t_yt_no_check AS ytsaurus('http://localhost:1', '//tmp/t', 'secret_06319', 'x UInt64');
CREATE TABLE t_yt_no_check_streams AS ytsaurus('http://localhost:1', '//tmp/t', 'secret_06319', 'x UInt64', SETTINGS max_streams = 8);
CREATE TABLE t_yt_check AS ytsaurus('http://localhost:1', '//tmp/t', 'secret_06319', 'x UInt64', SETTINGS check_table_schema = 1);
SET ytsaurus_check_table_schema = 1;
CREATE TABLE t_my AS mysql(${MY}, src, 'default', '', SETTINGS connect_timeout = 100, connection_wait_timeout = 100);
CREATE TABLE t_my_nc AS mysql(${NC_MY});

-- These keep the table function.
CREATE TABLE t_fq_list (query String) AS fuzzQuery('SELECT 1', 500, 5);
CREATE TABLE t_fq_copy AS t_fq_list;
-- The engine would store the value of the expression instead of the expression.
CREATE TABLE t_fq_expr AS fuzzQuery(concat('SELECT ', '1'), 500, 5);
CREATE TABLE t_fj_nc_expr AS fuzzJSON(${NC_FJ}, random_seed = 2 + 3);
CREATE TABLE t_fj_equality AS fuzzJSON('{}', 1 = 1);
CREATE TABLE t_ex_macro AS executable(getMacro('test'), TSV, 'x UInt8');
CREATE TABLE t_mongo_expr AS mongodb('127.0.0.1:1', 'db', 'c', 'u', 'p', 'x UInt8', oid_columns = concat('x', ''));
CREATE TABLE t_my_expr AS mysql('127.0.0.1:${CLICKHOUSE_PORT_MYSQL}', currentDatabase(), src, 'default', '');
-- The engine splits the script at every space, the function reads the quotes.
CREATE TABLE t_ex_quoted AS executable('s_06319.sh "a b"', TSV, 'x UInt8');
CREATE TABLE t_ex_list (x UInt8) AS executable('s_06319.sh a', TSV, 'x UInt8', (SELECT key FROM src));
-- The function gives precedence to the collection over SETTINGS, the engine to SETTINGS.
CREATE TABLE t_my_nc_settings AS mysql(${NC_MY}, SETTINGS connect_timeout = 100);
-- The engine has a setting of its own.
SET enable_ytsaurus_table_engine = 0;
CREATE TABLE t_yt_gate AS ytsaurus('http://localhost:1', '//tmp/t', 'tok', 'x UInt64');

SELECT '--- the definitions';
${show_tables} ORDER BY name;

SELECT '--- the definitions that show a secret';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND create_table_query LIKE '%secret_06319%';

-- An engine table is attached without the settings of the session that created it.
SET enable_ytsaurus_table_function = 0;
DETACH TABLE t_fq;
ATTACH TABLE t_fq;
DETACH TABLE t_fj;
ATTACH TABLE t_fj;
DETACH TABLE t_fj_nc;
ATTACH TABLE t_fj_nc;
DETACH TABLE t_ex;
ATTACH TABLE t_ex;
DETACH TABLE t_mongo;
ATTACH TABLE t_mongo;
DETACH TABLE t_mongo_uri;
ATTACH TABLE t_mongo_uri;
DETACH TABLE t_yt;
ATTACH TABLE t_yt;
DETACH TABLE t_yt_no_check;
ATTACH TABLE t_yt_no_check;
DETACH TABLE t_my;
ATTACH TABLE t_my;
DETACH TABLE t_my_nc;
ATTACH TABLE t_my_nc;

SELECT '--- the definitions after the tables are attached again';
${show_tables} AND name IN ('t_fq', 't_fj', 't_fj_nc', 't_ex', 't_mongo', 't_mongo_uri', 't_yt', 't_yt_no_check', 't_my', 't_my_nc') ORDER BY name;

SELECT '--- the tables are read';
SELECT * FROM t_my ORDER BY key;
SELECT * FROM t_my_nc ORDER BY key;
SELECT count() FROM (SELECT * FROM t_fq LIMIT 3);
SELECT count() FROM (SELECT * FROM t_fj LIMIT 3);

-- The engine table holds its named collection.
DROP TABLE t_fj_nc_expr;
DROP TABLE t_my_nc_settings;
DROP NAMED COLLECTION ${NC_FJ}; -- { serverError NAMED_COLLECTION_IS_USED }
DROP NAMED COLLECTION ${NC_MY}; -- { serverError NAMED_COLLECTION_IS_USED }

DROP TABLE t_fq;
DROP TABLE t_fj;
DROP TABLE t_fj_nc;
DROP TABLE t_ex;
DROP TABLE t_mongo;
DROP TABLE t_mongo_uri;
DROP TABLE t_yt;
DROP TABLE t_yt_no_check;
DROP TABLE t_yt_no_check_streams;
DROP TABLE t_yt_check;
DROP TABLE t_my;
DROP TABLE t_my_nc;
DROP TABLE t_fq_copy;
DROP TABLE t_fq_list;
DROP TABLE t_fq_expr;
DROP TABLE t_fj_equality;
DROP TABLE t_ex_macro;
DROP TABLE t_ex_quoted;
DROP TABLE t_ex_list;
DROP TABLE t_mongo_expr;
DROP TABLE t_my_expr;
DROP TABLE t_yt_gate;
DROP TABLE src;
EOF
)"
