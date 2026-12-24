#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ALTER TABLE ... MODIFY SETTING disk = disk(type = cache, ..., cache_name = ...)` reads the settings of the cache from a
# named collection, so it requires the grant `NAMED COLLECTION` on it, also with `ON CLUSTER`.

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS path = '${CLICKHOUSE_TEST_UNIQUE_NAME}', max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki';
    CREATE TABLE $db.t (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE USER $user;
    GRANT ALTER ON $db.* TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT READ, WRITE ON * TO $user;"

# Prints the missing grant, or that the query passed the checks of the named collection: the disk itself is refused later,
# because the new storage policy must contain the disk of the old one.
alter_table()
{
    local suffix=$1
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
            ALTER TABLE $db.t $on_cluster MODIFY SETTING
            disk = disk(type = cache, disk = 'local_disk', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${suffix}_${where// /_}', cache_name = '$nc')
            FORMAT Null" 2>&1)
        local grant
        grant=$(echo "$output" | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/; s/\[HIDDEN\]/nc/")
        echo "$where: ${grant:-passed}"
    done
}

echo "without NAMED COLLECTION"
alter_table without_grant

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
alter_table with_grant
