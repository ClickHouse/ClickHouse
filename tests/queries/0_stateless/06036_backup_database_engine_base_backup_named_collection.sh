#!/usr/bin/env bash
# Tags: no-fasttest, no-encrypted-storage
# Tag no-fasttest: requires S3
# Tag no-encrypted-storage: a `Backup` database cannot read the parts of a table on an encrypted disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Backup` database reads the base backups of its backup from the locators stored in the backup, which may name a named
# collection. So creating it requires the grant on that collection, also `ON CLUSTER`, and the grant to read the source
# of the base backups.

db="${CLICKHOUSE_DATABASE}_atomic"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
base="S3(s3_conn, 'backups/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_base')"
incremental="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db SYNC; DROP DATABASE IF EXISTS ${db}_mounted SYNC; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE TABLE $db.t (x UInt32) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.t VALUES (42);
    BACKUP DATABASE $db TO $base FORMAT Null;
    BACKUP DATABASE $db TO $incremental SETTINGS base_backup = $base FORMAT Null;
    CREATE USER $user;
    GRANT CREATE DATABASE, SELECT ON ${db}_mounted.* TO $user;
    GRANT TABLE ENGINE ON *.* TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT READ ON DISK TO $user;"

# Prints the missing grant or the rows of the table in the database.
create_database()
{
    local label=$1 on_cluster=$2
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
        CREATE DATABASE ${db}_mounted $on_cluster ENGINE = Backup('$db', $incremental)" 2>&1 \
        | grep -o -m1 "the grant [^:.()]*" | head -1)
    echo "$label: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT * FROM ${db}_mounted.t")}"
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${db}_mounted SYNC"
}

echo "without NAMED COLLECTION"
create_database local ""
create_database "on cluster" "ON CLUSTER test_shard_localhost"

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON s3_conn, READ ON S3 TO $user"
create_database local ""
create_database "on cluster" "ON CLUSTER test_shard_localhost"
