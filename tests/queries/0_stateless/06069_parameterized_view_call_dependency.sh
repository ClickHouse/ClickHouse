#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A call of a parameterized view `db.pv(...)` is a dependency of the object which reads it.

db1="${CLICKHOUSE_DATABASE}_1"
db2="${CLICKHOUSE_DATABASE}_2"
backup_name="${CLICKHOUSE_DATABASE}_backup"

function create_view()
{
    $CLICKHOUSE_CLIENT -q "CREATE VIEW IF NOT EXISTS ${db1}.pv AS SELECT x FROM ${db1}.dim WHERE p = {p:UInt8}"
}

function drop_view()
{
    local out
    out=$($CLICKHOUSE_CLIENT -q "DROP TABLE ${db1}.pv $1" 2>&1)
    if [[ -z "$out" ]]; then
        echo "dropped"
    elif grep -q "HAVE_DEPENDENT_OBJECTS" <<< "$out"; then
        echo "refused"
    else
        echo "$out"
    fi
}

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS ${db1};
    DROP DATABASE IF EXISTS ${db2};
    CREATE DATABASE ${db1};
    CREATE TABLE ${db1}.dim (x UInt64, p UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db1}.dim VALUES (1, 1), (2, 1), (3, 2);
    CREATE TABLE ${db1}.src (x UInt64) ENGINE = MergeTree ORDER BY x;
"
create_view

echo "refreshable materialized view"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW ${db1}.rmv REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY x EMPTY AS SELECT x FROM ${db1}.pv(p = 1)"
drop_view "SETTINGS check_referential_table_dependencies = 1"
$CLICKHOUSE_CLIENT -q "DROP TABLE ${db1}.rmv"
create_view

echo "materialized view with a join"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW ${db1}.mv ENGINE = MergeTree ORDER BY x AS SELECT s.x AS x FROM ${db1}.src AS s INNER JOIN ${db1}.pv(p = 1) AS v ON s.x = v.x"
drop_view "SETTINGS check_referential_table_dependencies = 1"
$CLICKHOUSE_CLIENT -q "DROP TABLE ${db1}.mv"
create_view

echo "dictionary over a view whose own name has a dot"
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${db2};
    CREATE VIEW ${db1}.\`${db2}.pv\` AS SELECT {p:UInt64} AS x;
    CREATE DICTIONARY ${db1}.d_dot (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT x FROM \`${db2}.pv\`(p = 1)')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY ${db2}.pv (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT x FROM ${db1}.d_dot')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT 'created';
    DROP DICTIONARY ${db2}.pv;
    DROP DICTIONARY ${db1}.d_dot;
    DROP TABLE ${db1}.\`${db2}.pv\`;
    DROP DATABASE ${db2};
"

echo "dictionary"
$CLICKHOUSE_CLIENT -q "CREATE DICTIONARY ${db1}.d (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT x FROM ${db1}.pv(p = 1)')) LAYOUT(FLAT()) LIFETIME(0)"
$CLICKHOUSE_CLIENT -q "SELECT dictHas('${db1}.d', toUInt64(1)), dictHas('${db1}.d', toUInt64(3))"
drop_view ""
$CLICKHOUSE_CLIENT -q "DROP DICTIONARY ${db1}.d"
create_view

echo "restore"
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW ${db1}.rmv REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY x EMPTY AS SELECT x FROM ${db1}.pv(p = 1);
    CREATE MATERIALIZED VIEW ${db1}.mv ENGINE = MergeTree ORDER BY x AS SELECT s.x AS x FROM ${db1}.src AS s INNER JOIN ${db1}.pv(p = 1) AS v ON s.x = v.x;
"
$CLICKHOUSE_CLIENT -q "BACKUP DATABASE ${db1} TO Disk('backups', '${backup_name}')" | grep -o "BACKUP_CREATED"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db1} SYNC"
$CLICKHOUSE_CLIENT -q "RESTORE DATABASE ${db1} FROM Disk('backups', '${backup_name}')" | grep -o "RESTORED"
$CLICKHOUSE_CLIENT -q "
    SYSTEM REFRESH VIEW ${db1}.rmv;
    SYSTEM WAIT VIEW ${db1}.rmv;
    SELECT count() FROM ${db1}.rmv;
    INSERT INTO ${db1}.src VALUES (1), (3);
    SELECT x FROM ${db1}.mv;
"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db1}"
