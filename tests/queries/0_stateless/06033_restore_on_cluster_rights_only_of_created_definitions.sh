#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of `RESTORE ... ON CLUSTER` may use the named collections of the definitions that they create. A definition
# that the restore does not create (`create_database = 'must-exist'`) gives no rights to the other restored objects.

db="${CLICKHOUSE_DATABASE}_atomic"
replicated="${CLICKHOUSE_DATABASE}_replicated"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_cache"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db SYNC; DROP DATABASE IF EXISTS $replicated SYNC;
        DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS path = '${CLICKHOUSE_TEST_UNIQUE_NAME}', max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki';
    CREATE DATABASE $replicated ENGINE = Replicated('/clickhouse/databases/${CLICKHOUSE_TEST_UNIQUE_NAME}', 's', 'r')
        SETTINGS collection_name = '$nc';
    CREATE TABLE $db.cache (x UInt32) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = disk(type = cache, disk = 'local_disk', name = '$disk', cache_name = '$nc');
    CREATE TABLE $db.payload (x UInt32) ENGINE = MergeTree ORDER BY x;
    BACKUP DATABASE $replicated, TABLE $db.payload TO $backup SETTINGS structure_only = 1 FORMAT Null;
    CREATE USER $user;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    GRANT SELECT ON $replicated.* TO $user;
    GRANT CREATE TEMPORARY TABLE, CLUSTER ON *.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT READ ON DISK TO $user;
    GRANT READ, WRITE ON * TO $user;"

# Prints the missing grant or whether the table was restored.
restore()
{
    local label=$1 elements=$2 table=$3
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
        RESTORE $elements ON CLUSTER test_shard_localhost FROM $backup
        SETTINGS structure_only = 1, create_database = 'must-exist', storage_policy = '__$disk', allow_different_table_def = 1
        FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*" | head -1 | sed "s/$nc/nc/; s/\[HIDDEN\]/nc/")
    echo "$label: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = '$table'")}"
}

restore "the table alone" "TABLE $db.payload AS $db.payload_alone" payload_alone
restore "with the existing database that uses the collection" "DATABASE $replicated, TABLE $db.payload AS $db.payload_with_database" payload_with_database
