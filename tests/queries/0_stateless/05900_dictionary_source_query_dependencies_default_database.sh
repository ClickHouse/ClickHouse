#!/usr/bin/env bash
# Regression test: the source query of a `CLICKHOUSE` dictionary is not executed by the session which creates the dictionary,
# so an unqualified name of a `joinGet` table in it is resolved against the default database of the server,
# not against the current database of that session. The dependency must point there too,
# so that the table which is actually read cannot be dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -ue

OWNER_DB="${CLICKHOUSE_DATABASE}_owner"
# The table lives in the `default` database, so its name is unique for the test.
JOIN_TABLE="j_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${OWNER_DB}"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS default.${JOIN_TABLE}"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${OWNER_DB} ENGINE = Atomic"

# The same name in the default database of the server and in the current database of the session.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE default.${JOIN_TABLE} (id UInt64, val String) ENGINE = Join(ANY, LEFT, id);
    INSERT INTO default.${JOIN_TABLE} VALUES (1, 'default');
    CREATE TABLE ${JOIN_TABLE} (id UInt64, val String) ENGINE = Join(ANY, LEFT, id);
    INSERT INTO ${JOIN_TABLE} VALUES (1, 'session');
"

$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY ${OWNER_DB}.d (id UInt64, val String)
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, joinGet(\'${JOIN_TABLE}\', \'val\', toUInt64(1)) AS val'))
    LAYOUT(FLAT()) LIFETIME(0)"

$CLICKHOUSE_CLIENT -q "SELECT dictGetString('${OWNER_DB}.d', 'val', toUInt64(1))"

$CLICKHOUSE_CLIENT -q "DROP TABLE default.${JOIN_TABLE} SETTINGS check_referential_table_dependencies = 1" 2>&1 \
    | grep -o -m1 "HAVE_DEPENDENT_OBJECTS" || echo "the table in the default database dropped"
$CLICKHOUSE_CLIENT -q "DROP TABLE ${JOIN_TABLE} SETTINGS check_referential_table_dependencies = 1" 2>&1 \
    | grep -o -m1 "HAVE_DEPENDENT_OBJECTS" || echo "the table in the current database dropped"

$CLICKHOUSE_CLIENT -q "SYSTEM RELOAD DICTIONARY ${OWNER_DB}.d"
$CLICKHOUSE_CLIENT -q "SELECT dictGetString('${OWNER_DB}.d', 'val', toUInt64(1))"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${OWNER_DB}"
$CLICKHOUSE_CLIENT -q "DROP TABLE default.${JOIN_TABLE}"
