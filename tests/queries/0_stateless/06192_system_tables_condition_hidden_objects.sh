#!/usr/bin/env bash

# A user without SHOW on a database or table must not learn its name through the WHERE condition of a query on
# system.databases, system.tables, system.columns or system.detached_tables: a condition that throws on a hidden
# name (throwIf, toUInt64) must behave as if the object did not exist.
# Suppress style check: database=$CLICKHOUSE_DATABASE

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

db="${CLICKHOUSE_DATABASE}"
hidden="${db}_hidden"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
    for d in "${hidden}" "${db}_col" "${db}_wild"; do
        ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${d}"
    done
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS ${db}.visible, ${db}.secret_name"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE ${db}.visible (x UInt8) ENGINE = Memory;
    CREATE TABLE ${db}.secret_name (x UInt8) ENGINE = Memory;
    CREATE DATABASE ${hidden};
    CREATE TABLE ${hidden}.t (x UInt8) ENGINE = Null;
    CREATE TABLE ${hidden}.det (x UInt8) ENGINE = Memory;
    DETACH TABLE ${hidden}.det PERMANENTLY;
    CREATE DATABASE ${db}_col;
    CREATE TABLE ${db}_col.c (x UInt8, y UInt8) ENGINE = Memory;
    CREATE TABLE ${db}_col.abc (x UInt8) ENGINE = Null;
    CREATE TABLE ${db}_col.abd (x UInt8) ENGINE = Memory;
    DETACH TABLE ${db}_col.abd PERMANENTLY;
    CREATE DATABASE ${db}_wild;
    CREATE TABLE ${db}_wild.abc (x UInt8) ENGINE = Memory;
    CREATE TABLE ${db}_wild.zzz (x UInt8) ENGINE = Memory;
    CREATE TABLE ${db}_wild.abd (x UInt8) ENGINE = Memory;
    DETACH TABLE ${db}_wild.abd PERMANENTLY;
    CREATE USER ${user} IDENTIFIED WITH PLAINTEXT_PASSWORD BY 'hello';
    GRANT SELECT ON ${db}.visible TO ${user};
    GRANT SELECT(x) ON ${db}_col.c TO ${user};
    GRANT SELECT ON ${db}_wild.ab* TO ${user};
    GRANT SELECT ON system.detached_tables TO ${user};
"

# Prints the result, or only the error code, so that no name can reach the reference.
probe()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${user}" --password hello -q "$1" 2>&1); then
        echo "${out}"
    else
        echo "${out}" | grep -oE 'Code: [0-9]+' | head -n 1
    fi
}

echo "system.databases"
probe "SELECT count() FROM system.databases WHERE name LIKE '${db}%' AND NOT throwIf(name = '${hidden}')"
probe "SELECT count() FROM system.databases WHERE name LIKE '${db}%' AND NOT throwIf(name = '${hidden}_wrong')"
probe "SELECT count() FROM system.databases WHERE name LIKE '${db}%' AND toUInt64(if(name IN ('${db}', '${db}_col', '${db}_wild'), '1', name)) > 10"

echo "system.tables"
probe "SELECT count() FROM system.tables WHERE database LIKE '${db}%' AND NOT throwIf(database = '${hidden}')"
probe "SELECT count() FROM system.tables WHERE database LIKE '${db}%' AND NOT throwIf(database = '${hidden}_wrong')"
probe "SELECT count() FROM system.tables WHERE database = '${db}' AND NOT throwIf(name = 'secret_name')"
probe "SELECT count() FROM system.tables WHERE database = '${db}' AND NOT throwIf(name = 'secret_wrong')"
probe "SELECT count() FROM system.tables WHERE database = '${db}' AND toUInt64(if(name = 'visible', '1', name)) > 10"
probe "SELECT count() FROM system.tables WHERE database LIKE '${db}%' AND NOT throwIf(engine = 'Null')"

echo "system.columns"
probe "SELECT count() FROM system.columns WHERE database = '${db}' AND NOT throwIf(table = 'secret_name')"
probe "SELECT count() FROM system.columns WHERE database = '${db}' AND NOT throwIf(table = 'secret_wrong')"
probe "SELECT count() FROM system.columns WHERE database LIKE '${db}%' AND NOT throwIf(database = '${hidden}')"
probe "SELECT count() FROM system.columns WHERE database LIKE '${db}%' AND NOT throwIf(database = '${hidden}_wrong')"

echo "system.detached_tables"
probe "SELECT count() FROM system.detached_tables WHERE database LIKE '${db}%' AND NOT throwIf(database = '${hidden}')"
probe "SELECT count() FROM system.detached_tables WHERE database LIKE '${db}%' AND NOT throwIf(table = 'det')"
probe "SELECT count() FROM system.detached_tables WHERE database = '${db}_col' AND NOT throwIf(table = 'abd')"
probe "SELECT count() FROM system.detached_tables WHERE database = '${db}_col' AND NOT throwIf(table = 'abd_wrong')"

echo "visible objects"
probe "SELECT replaceOne(database, '${db}', ''), name FROM system.tables WHERE database LIKE '${db}%' ORDER BY ALL"
probe "SELECT replaceOne(database, '${db}', ''), table, name FROM system.columns WHERE database LIKE '${db}%' ORDER BY ALL"
probe "SELECT count() FROM system.databases WHERE name LIKE '${db}%'"

echo "same name in two databases"
probe "SELECT replaceOne(database, '${db}', ''), name, engine FROM system.tables WHERE database LIKE '${db}%' AND name = 'abc'"
probe "SELECT count() FROM system.tables WHERE database LIKE '${db}%' AND name = 'abc' AND NOT throwIf(engine = 'Null')"
probe "SELECT replaceOne(database, '${db}', ''), table, name FROM system.columns WHERE database LIKE '${db}%' AND table = 'abc'"
probe "SELECT replaceOne(database, '${db}', ''), table FROM system.detached_tables WHERE database LIKE '${db}%' AND table = 'abd'"
probe "SHOW TABLES FROM ${db}_col"

echo "hidden tables are not enumerated"
probe "SELECT name FROM system.tables WHERE database = '${db}_col' AND engine != '' ORDER BY name SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_enum_tables'"
probe "SELECT DISTINCT table FROM system.columns WHERE database = '${db}_col' ORDER BY table SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_enum_columns'"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "
    SELECT replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''), ProfileEvents['DatabaseTablesEnumerated']
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND user = '${user}'
        AND log_comment IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_enum_tables', '${CLICKHOUSE_TEST_UNIQUE_NAME}_enum_columns')
    ORDER BY 1"

echo "full access"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${hidden}'"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.detached_tables WHERE database = '${hidden}'"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${db}_col'"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.detached_tables WHERE database = '${db}_col'"
