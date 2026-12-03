#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RESTORE`, local and `ON CLUSTER`, requires `NAMED COLLECTION` on the collections that the restored definitions use:
# the first argument of an engine and `cache_name` of a disk.

db="${CLICKHOUSE_DATABASE}_atomic"
nc_url="nc_url_${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc_cache="nc_cache_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db SYNC;
        DROP NAMED COLLECTION IF EXISTS $nc_url; DROP NAMED COLLECTION IF EXISTS $nc_cache; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc_url AS url = 'http://localhost:11111/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv', format = 'TSV';
    CREATE NAMED COLLECTION $nc_cache AS path = '${CLICKHOUSE_TEST_UNIQUE_NAME}', max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki';
    CREATE TABLE $db.url (x UInt32) ENGINE = URL($nc_url);
    CREATE TABLE $db.cache (x UInt32) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = disk(type = cache, disk = 'local_disk', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', cache_name = '$nc_cache');
    BACKUP TABLE $db.url, TABLE $db.cache TO $backup FORMAT Null;
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT CLUSTER, CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT READ ON DISK TO $user;
    GRANT TABLE ENGINE ON URL, TABLE ENGINE ON MergeTree TO $user;
    GRANT READ, WRITE ON URL TO $user;"

# Prints the missing grant or whether the table was restored.
restore()
{
    local table=$1
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
            RESTORE TABLE $db.$table AS $db.restored $on_cluster FROM $backup SETTINGS structure_only = 1 FORMAT Null" 2>&1 \
            | grep -o -m1 "the grant NAMED COLLECTION ON [^:.()]*" | sed "s/_${CLICKHOUSE_TEST_UNIQUE_NAME}//")
        echo "$table, $where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'restored'")}"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.restored SYNC"
    done
}

echo "without NAMED COLLECTION"
restore url
restore cache

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc_url, NAMED COLLECTION ON $nc_cache TO $user"
restore url
restore cache
