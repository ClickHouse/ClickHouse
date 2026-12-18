#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Remote` database over a remote database whose name contains a dot. The table definitions it
# generates must name that database unambiguously, so that the password is masked and the
# definition reaches the same table when replayed.

DOTTED_DB="${CLICKHOUSE_DATABASE}.sub"
PROXY_DB="${CLICKHOUSE_DATABASE}_proxy"
PROXY_SHARDED_DB="${CLICKHOUSE_DATABASE}_proxy_sharded"
REMOTE_USER="u_${CLICKHOUSE_DATABASE}"
REMOTE_PASSWORD="pw_$RANDOM$RANDOM"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m --query "
        DROP DATABASE IF EXISTS ${PROXY_DB};
        DROP DATABASE IF EXISTS ${PROXY_SHARDED_DB};
        DROP VIEW IF EXISTS ${CLICKHOUSE_DATABASE}.dependent_view;
        DROP DATABASE IF EXISTS \`${DOTTED_DB}\`;
        DROP USER IF EXISTS ${REMOTE_USER};
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m --query "
    CREATE DATABASE \`${DOTTED_DB}\`;
    CREATE TABLE \`${DOTTED_DB}\`.leaf (s String) ENGINE = Memory;
    INSERT INTO \`${DOTTED_DB}\`.leaf VALUES ('row');
    CREATE USER ${REMOTE_USER} IDENTIFIED BY '${REMOTE_PASSWORD}';
    GRANT SELECT, SHOW ON \`${DOTTED_DB}\`.* TO ${REMOTE_USER};
    CREATE DATABASE ${PROXY_DB} ENGINE = Remote('127.0.0.1', '${DOTTED_DB}', '${REMOTE_USER}', '${REMOTE_PASSWORD}');
    CREATE DATABASE ${PROXY_SHARDED_DB} ENGINE = Remote('127.0.0.1,127.0.0.1', '${DOTTED_DB}', '${REMOTE_USER}', '${REMOTE_PASSWORD}');
"

function show()
{
    sed -e "s/${REMOTE_PASSWORD}/<password>/g" -e "s/${REMOTE_USER}/<user>/g" -e "s/${CLICKHOUSE_DATABASE}/<db>/g"
}

echo '-- system.tables'
${CLICKHOUSE_CLIENT} --query "SELECT create_table_query FROM system.tables WHERE database = '${PROXY_DB}' AND name = 'leaf' FORMAT TSVRaw" | show
echo '-- SHOW CREATE TABLE'
${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${PROXY_DB}.leaf FORMAT TSVRaw" | show
echo '-- SHOW CREATE TABLE with the implicit sharding key'
${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${PROXY_SHARDED_DB}.leaf FORMAT TSVRaw" | show

echo '-- the proxy reads the table'
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${PROXY_DB}.leaf"

echo '-- the emitted form reads the same table'
${CLICKHOUSE_CLIENT} --query "SELECT * FROM remote('127.0.0.1', '\`${DOTTED_DB}\`.\`leaf\`', '${REMOTE_USER}', '${REMOTE_PASSWORD}')"
${CLICKHOUSE_CLIENT} -m --query "
    CREATE TABLE ${CLICKHOUSE_DATABASE}.replay ENGINE = Remote('127.0.0.1', '\`${DOTTED_DB}\`.\`leaf\`', '${REMOTE_USER}', '${REMOTE_PASSWORD}');
    SELECT * FROM ${CLICKHOUSE_DATABASE}.replay;
    DROP TABLE ${CLICKHOUSE_DATABASE}.replay;
"

echo '-- a string accepted before keeps its meaning: one dot splits it into a database and a table'
${CLICKHOUSE_CLIENT} --query "SELECT * FROM remote('127.0.0.1', '\`${DOTTED_DB}\`', 'leaf', '${REMOTE_USER}')" 2>&1 | grep -c -m1 "UNKNOWN_DATABASE"

echo '-- a database written as one identifier with a dot is read as db.table'
${CLICKHOUSE_CLIENT} --query "SELECT * FROM remote('127.0.0.1', \`${DOTTED_DB}\`, 'leaf', '${REMOTE_USER}', '${REMOTE_PASSWORD}')" 2>&1 | grep -c -m1 "UNKNOWN_TABLE"

${CLICKHOUSE_CLIENT} --query "SELECT * FROM remote('127.0.0.1', \`${DOTTED_DB}\`, 'leaf', bare_user, '${REMOTE_PASSWORD}')" 2>&1 | grep -c -m1 "BAD_ARGUMENTS"

echo '-- an empty database argument is the current database, which can have a dot'
${CLICKHOUSE_CLIENT} -m --query "USE \`${DOTTED_DB}\`; SELECT * FROM remote('127.0.0.1', '', 'leaf', '${REMOTE_PASSWORD}')" 2>&1 | grep -c -m1 "UNKNOWN_TABLE"

echo '-- the passwords are masked in the query log'
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT query FROM system.query_log
    WHERE current_database IN (currentDatabase(), '${DOTTED_DB}') AND type IN ('QueryFinish', 'ExceptionBeforeStart')
        AND query LIKE 'SELECT * FROM remote(%'
    ORDER BY event_time_microseconds
    FORMAT TSVRaw" | show

echo '-- a cluster over the emitted form depends on the table it reads'
${CLICKHOUSE_CLIENT} -m --query "
    CREATE VIEW ${CLICKHOUSE_DATABASE}.dependent_view AS SELECT * FROM cluster('test_shard_localhost', '\`${DOTTED_DB}\`.\`leaf\`');
    SELECT * FROM ${CLICKHOUSE_DATABASE}.dependent_view;
"
${CLICKHOUSE_CLIENT} --check_referential_table_dependencies 1 --query "DROP TABLE \`${DOTTED_DB}\`.leaf" 2>&1 | grep -c -m1 "HAVE_DEPENDENT_OBJECTS"
