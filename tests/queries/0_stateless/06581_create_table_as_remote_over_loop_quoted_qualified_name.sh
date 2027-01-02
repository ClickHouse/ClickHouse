#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: such a database creates the table with no user, so no row policy is checked

# `loop` splits a name at its dot even if the name is quoted as a whole. A table defined by `remote` over such a `loop`
# reads the same table as the query to the function, and the row policies of that table are checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
src="${CLICKHOUSE_DATABASE}_src"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_${CLICKHOUSE_DATABASE} ON ${src}.policied"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${src}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${src};
    CREATE TABLE ${src}.t (s String) ENGINE = Memory;
    INSERT INTO ${src}.t VALUES ('table t of the other database');
    CREATE TABLE \`${src}.t\` (s String) ENGINE = Memory;
    INSERT INTO \`${src}.t\` VALUES ('table with a dot in its name');
    CREATE TABLE ${src}.policied (s String) ENGINE = Memory;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT SELECT, INSERT ON ${src}.* TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
    CREATE ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${src}.policied FOR SELECT USING s = 'visible' TO ${user};
"

$CLICKHOUSE_CLIENT -q "
    SET prefer_localhost_replica = 0;
    SELECT 'function', s FROM remote('127.0.0.1', loop(\`${src}.t\`)) LIMIT 1;

    CREATE TABLE in_loop AS remote('127.0.0.1', loop(\`${src}.t\`));
    SELECT 'in_loop', s FROM in_loop LIMIT 1;
    CREATE TABLE in_view AS remote('127.0.0.1', view(SELECT * FROM loop(\`${src}.t\`) LIMIT 1));
    SELECT 'in_view', s FROM in_view;
    CREATE TABLE in_cluster AS cluster('test_shard_localhost', loop(\`${src}.t\`));
    SELECT 'in_cluster', s FROM in_cluster LIMIT 1;
    CREATE TABLE in_engine (s String) ENGINE = Remote('127.0.0.1', loop(\`${src}.t\`));
    SELECT 'in_engine', s FROM in_engine LIMIT 1;

    CREATE TABLE two_dots AS remote('127.0.0.1', loop(\`${src}.t.t\`)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
"

$CLICKHOUSE_CLIENT -q "
    SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name LIKE 'in\\_%' ORDER BY name FORMAT TSVRaw
" | sed "s/${CLICKHOUSE_DATABASE}/db/g"

$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE over_policied (s String) AS remote('127.0.0.1', loop(\`${src}.policied\`))" 2>&1 | grep -o -m1 "a row policy applies to it"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE in_loop;
    DROP TABLE in_view;
    DROP TABLE in_cluster;
    DROP TABLE in_engine;
    DROP TABLE \`${src}.t\`;
"
