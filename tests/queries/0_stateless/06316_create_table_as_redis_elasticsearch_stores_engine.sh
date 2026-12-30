#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: a named collection is server-global, not database-scoped

# A new `CREATE TABLE ... AS redis(...)` or `AS elasticsearch(...)` without a column list is stored as a table of the engine:
# `Redis(host:port[, db_index[, password[, pool_size]]]) PRIMARY KEY key`, and `Elasticsearch(...)` with the same arguments
# without `structure`, the `SETTINGS` of the call as the `SETTINGS` of the table.
# A query with a column list, a copy `AS` such a table and a named collection with a key that is set to an expression
# keep the table function.
# Neither storage opens a connection at creation time, so every check below runs without a Redis or an Elasticsearch server.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

NC="nc_06316_${CLICKHOUSE_DATABASE}"

# The tables are dropped before the collection they use.
trap '${CLICKHOUSE_CLIENT} -q "SET ast_fuzzer_any_query = 0; DROP TABLE IF EXISTS t_es_collection; DROP TABLE IF EXISTS t_es_collection_expression" && ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS ${NC}"' EXIT

show_tables="SELECT name, engine, replaceAll(create_table_query, currentDatabase(), 'db') FROM system.tables WHERE database = currentDatabase()"

# ast_fuzzer_any_query = 0: the AST fuzzer must not replay these DDLs as clones that outlive the collection.
${CLICKHOUSE_CLIENT} -q "$(cat <<EOF
SET enable_elasticsearch = 1;
SET ast_fuzzer_any_query = 0;
SET allow_nondeterministic_engine_arguments = 1; -- For getSetting
SET log_comment = 'logs';

DROP NAMED COLLECTION IF EXISTS ${NC};
CREATE NAMED COLLECTION ${NC} AS url = 'http://localhost:1', index = 'idx';

CREATE TABLE t_redis AS redis('127.0.0.1:1', 'k', 'k String, v UInt32');
-- An address without a port stays as written, an expression is stored as its value, the password is at the slot of the engine.
CREATE TABLE t_redis_all AS redis('127.0.0.1', 'k', 'k String, v UInt32', 1 + 1, 'secret_06316', 8);
CREATE TABLE t_es AS elasticsearch('http://localhost:1', getSetting('log_comment'));
CREATE TABLE t_es_all AS elasticsearch('http://localhost:1', 'idx', 'u', 'secret_06316', query('{"term": {"id": 2}}'), structure = 'doc JSON', SETTINGS page_size = 2, keep_alive = 30);
-- Without a named collection, the function and the engine both evaluate the expression of a key at each load.
CREATE TABLE t_es_key AS elasticsearch('http://localhost:1', 'idx', api_key = concat('secret_', '06316'));
CREATE TABLE t_es_collection AS elasticsearch(${NC}, query('{}'), user = 'u');

-- These keep the table function.
CREATE TABLE t_redis_list (k String, v UInt32) AS redis('127.0.0.1:1', 'k', 'k String, v UInt32');
CREATE TABLE t_redis_copy AS t_redis_list;
CREATE TABLE t_es_list (document JSON) AS elasticsearch('http://localhost:1', 'idx');
-- The engine would store the value of the expression instead of the expression.
CREATE TABLE t_es_collection_expression AS elasticsearch(${NC}, user = concat('u', 'ser'));

SELECT '--- the definitions';
${show_tables} ORDER BY name;
SHOW CREATE TABLE t_redis_all FORMAT TSVRaw;
SHOW CREATE TABLE t_es_all FORMAT TSVRaw;

SELECT '--- the definitions that show a secret';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND create_table_query LIKE '%secret_06316%';

-- An engine table is attached without the settings of the session that created it.
SET enable_elasticsearch = 0;
SET log_comment = '';
DETACH TABLE t_redis;
ATTACH TABLE t_redis;
DETACH TABLE t_redis_all;
ATTACH TABLE t_redis_all;
DETACH TABLE t_es;
ATTACH TABLE t_es;
DETACH TABLE t_es_all;
ATTACH TABLE t_es_all;
DETACH TABLE t_es_key;
ATTACH TABLE t_es_key;
DETACH TABLE t_es_collection;
ATTACH TABLE t_es_collection;

SELECT '--- the definitions after the tables are attached again';
${show_tables} AND name IN ('t_redis', 't_redis_all', 't_es', 't_es_all', 't_es_key', 't_es_collection') ORDER BY name;

-- The engine table holds its named collection.
DROP TABLE t_es_collection_expression;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }

DROP TABLE t_redis;
DROP TABLE t_redis_all;
DROP TABLE t_es;
DROP TABLE t_es_all;
DROP TABLE t_es_key;
DROP TABLE t_es_collection;
DROP TABLE t_redis_copy;
DROP TABLE t_redis_list;
DROP TABLE t_es_list;
EOF
)"
