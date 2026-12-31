#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-fasttest
# zookeeper: `ON CLUSTER`.
# no-replicated-database: `ON CLUSTER` is not supported in a `Replicated` database.
# no-fasttest: creates a `Replicated` database, uses S3.

# Functions of a restored table definition are checked against the restoring user, also when the tables are
# created without the user: by the hosts of `RESTORE ... ON CLUSTER`, or through the queue of a `Replicated` database.
# `demangle` requires the `INTROSPECTION` privilege.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_DATABASE}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
s3_backup_udf="http://localhost:11111/test/backups/${CLICKHOUSE_TEST_UNIQUE_NAME}_udf"
backup_udf="S3('$s3_backup_udf', 'test', 'testtest')"
backup_mv="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_mv')"

$CLICKHOUSE_CLIENT --allow_introspection_functions 1 -q "
    DROP USER IF EXISTS $user;
    DROP FUNCTION IF EXISTS ${db}_demangle;
    CREATE FUNCTION ${db}_demangle AS (x) -> demangle(x);
    CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY demangle(s);
    CREATE TABLE $db.src (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE $db.dst (s String) ENGINE = MergeTree ORDER BY s;
    CREATE MATERIALIZED VIEW $db.mv TO $db.dst AS SELECT demangle(s) AS s FROM $db.src;
    CREATE DATABASE ${db}_repl ENGINE = Replicated('/test/${CLICKHOUSE_DATABASE}/repl', 's1', 'r1');
    CREATE USER $user;
    GRANT CREATE TABLE, CREATE VIEW, SELECT, INSERT ON $db.* TO $user;
    GRANT CREATE TABLE, SELECT, INSERT ON ${db}_repl.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT READ ON DISK TO $user;
    GRANT READ ON S3 TO $user;
    GRANT CLUSTER ON *.* TO $user;
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $backup FORMAT Null"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $backup_udf FORMAT Null"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.mv TO $backup_mv FORMAT Null"
$CLICKHOUSE_CLIENT -q "DROP TABLE $db.t SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE $db.mv SYNC"

# A backup written by the user can call a SQL UDF in the definition: a stored definition has UDFs expanded.
metadata="s3('$s3_backup_udf/metadata/$db/t.sql', 'test', 'testtest', 'RawBLOB')"
definition=$($CLICKHOUSE_CLIENT -q "SELECT replaceOne(raw_blob, 'ORDER BY demangle(s)', 'ORDER BY ${db}_demangle(s)') FROM $metadata FORMAT TSVRaw")
echo -n "$definition" | $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION $metadata SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB"

function run()
{
    echo "$1"
    $CLICKHOUSE_CLIENT --user "$user" --allow_introspection_functions 1 -q "$2" 2>&1 \
        | grep -o -m1 -E 'necessary to have the grant demangle' || echo 'OK'
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '$3' AND name = '${4:-t}'"
}

run "ON CLUSTER" "RESTORE TABLE $db.t ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" "$db"
run "ON CLUSTER through a SQL UDF" "RESTORE TABLE $db.t ON CLUSTER test_shard_localhost FROM $backup_udf FORMAT Null" "$db"
# The query of a materialized view is checked too, as the local restore does.
run "Materialized view ON CLUSTER" "RESTORE TABLE $db.mv ON CLUSTER test_shard_localhost FROM $backup_mv FORMAT Null" "$db" "mv"
run "Replicated database" "RESTORE TABLE $db.t AS ${db}_repl.t FROM $backup FORMAT Null" "${db}_repl"

$CLICKHOUSE_CLIENT -q "GRANT INTROSPECTION ON *.* TO $user"
run "ON CLUSTER with the privilege" "RESTORE TABLE $db.t ON CLUSTER test_shard_localhost FROM $backup FORMAT Null" "$db"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $db.t, $db.mv, $db.src, $db.dst SYNC"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_repl SYNC"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION ${db}_demangle"
$CLICKHOUSE_CLIENT -q "DROP USER $user"
