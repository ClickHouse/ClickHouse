#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The key `cache_name` of a cache disk defined in a query reads the settings of the cache from a named collection,
# so it requires the grant `NAMED COLLECTION` on that collection.

db=${CLICKHOUSE_DATABASE}
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP TABLE IF EXISTS $db.t SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE NAMED COLLECTION $nc AS path = '${CLICKHOUSE_TEST_UNIQUE_NAME}', max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki';
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;"

create_table()
{
    local disk_name=$1
    ${CLICKHOUSE_CLIENT} --user "$user" -q "
        CREATE TABLE $db.t (x UInt32) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = disk(type = cache, disk = 'local_disk', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$disk_name', cache_name = '$nc')" 2>&1 \
        | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'"
}

echo "without NAMED COLLECTION"
create_table without_grant

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
create_table with_grant
