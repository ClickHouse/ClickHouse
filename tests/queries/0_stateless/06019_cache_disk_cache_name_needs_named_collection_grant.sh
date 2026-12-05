#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The key `cache_name` of a cache disk defined in a query reads the settings of the cache from a named collection,
# so it requires the grant `NAMED COLLECTION` on that collection: also with `ON CLUSTER` (`CREATE OR REPLACE` too), with
# the name as an identifier, and when the same disk was already defined by a table of another user (named directly, by
# its storage policy, or wrapped by another disk). With `ON CLUSTER`, a name that the disk takes from another key is
# refused by the hosts, which use only the names that the initiator checked.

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
    CREATE USER $user;
    GRANT CREATE TABLE, DROP TABLE ON $db.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT CLUSTER ON *.* TO $user;"

disk_of()
{
    echo "disk(type = cache, disk = 'local_disk', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1', cache_name = '$nc')"
}

disk_with_identifier_of()
{
    echo "disk(type = cache, disk = 'local_disk', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1', cache_name = $nc)"
}

wrapper_of()
{
    echo "disk(type = cache, disk = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_wrapper', path = '${CLICKHOUSE_TEST_UNIQUE_NAME}_wrapper', max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki')"
}

# Prints the missing grant or whether the table was created.
create_table()
{
    local label=$1 setting=$2 on_cluster=$3 create=${4:-CREATE}
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
        $create TABLE $db.t $on_cluster (x UInt32) ENGINE = MergeTree ORDER BY x SETTINGS $setting FORMAT Null" 2>&1 \
        | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/")
    echo "$label: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'")}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
}

echo "without NAMED COLLECTION"
create_table local "disk = $(disk_of local_without_grant)"
create_table "on cluster" "disk = $(disk_of on_cluster_without_grant)" "ON CLUSTER test_shard_localhost"
create_table "create or replace, on cluster" "disk = $(disk_of replace_on_cluster_without_grant)" "ON CLUSTER test_shard_localhost" "CREATE OR REPLACE"
create_table "identifier, on cluster" "disk = $(disk_with_identifier_of identifier_on_cluster_without_grant)" "ON CLUSTER test_shard_localhost"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.owner (x UInt32) ENGINE = MergeTree ORDER BY x SETTINGS disk = $(disk_of reused)"
create_table "a disk defined by another table" "disk = $(disk_of reused)"
create_table "the storage policy of a disk defined by another table" "storage_policy = '__${CLICKHOUSE_TEST_UNIQUE_NAME}_reused'"
create_table "a disk that wraps a disk defined by another table" "disk = $(wrapper_of reused)"

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
create_table local "disk = $(disk_of local_with_grant)"
create_table "on cluster" "disk = $(disk_of on_cluster_with_grant)" "ON CLUSTER test_shard_localhost"
create_table "create or replace, on cluster" "disk = $(disk_of replace_on_cluster_with_grant)" "ON CLUSTER test_shard_localhost" "CREATE OR REPLACE"
create_table "identifier, on cluster" "disk = $(disk_with_identifier_of identifier_on_cluster_with_grant)" "ON CLUSTER test_shard_localhost"
create_table "a disk defined by another table" "disk = $(disk_of reused)"
create_table "the storage policy of a disk defined by another table" "storage_policy = '__${CLICKHOUSE_TEST_UNIQUE_NAME}_reused'"
create_table "a disk that wraps a disk defined by another table" "disk = $(wrapper_of reused)"

echo "a name from another key"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON \`\${chosen}\` TO $user"
substituted_disk="disk(type = cache, disk = 'local_disk', name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_substituted', cache_name = '\${chosen}', chosen = '$nc')"
create_table "on cluster" "disk = $substituted_disk" "ON CLUSTER test_shard_localhost"
create_table "create or replace, on cluster" "disk = $substituted_disk" "ON CLUSTER test_shard_localhost" "CREATE OR REPLACE"
