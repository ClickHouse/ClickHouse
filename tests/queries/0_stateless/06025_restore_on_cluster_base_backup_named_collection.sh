#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RESTORE ... ON CLUSTER` of an incremental backup opens its base backup from the locator stored in the backup, which
# may name a named collection, with keys that replace those of the collection: the hosts may read that collection, as the
# initiator did. The initiator opens the base backups with the user's context, also when the metadata it needs is all in
# the incremental backup, so a user without the grant on that collection is refused.

db="${CLICKHOUSE_DATABASE}_atomic"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
base="S3(s3_conn, 'backups/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_base')"
incremental="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental')"
base_with_url="S3(s3_conn, url = 'http://localhost:11111/test/backups/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_base')"
incremental_with_url="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental_with_url')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE TABLE $db.t (x UInt32) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.t VALUES (42);
    BACKUP TABLE $db.t TO $base FORMAT Null;
    BACKUP TABLE $db.t TO $incremental SETTINGS base_backup = $base FORMAT Null;
    RESTORE TABLE $db.t AS $db.restored ON CLUSTER test_shard_localhost FROM $incremental FORMAT Null;
    SELECT * FROM $db.restored;
    BACKUP TABLE $db.t TO $incremental_with_url SETTINGS base_backup = $base_with_url FORMAT Null;
    RESTORE TABLE $db.t AS $db.restored_with_url ON CLUSTER test_shard_localhost FROM $incremental_with_url FORMAT Null;
    SELECT * FROM $db.restored_with_url;"

incremental_changed="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental_changed')"
${CLICKHOUSE_CLIENT} -m -q "
    ALTER TABLE $db.t ADD COLUMN y UInt64 DEFAULT 1;
    BACKUP TABLE $db.t TO $incremental_changed SETTINGS base_backup = $base FORMAT Null;
    CREATE USER $user;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT CLUSTER, CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT READ ON DISK TO $user;"
${CLICKHOUSE_CLIENT} --user "$user" -q "
    RESTORE TABLE $db.t AS $db.restored_by_user ON CLUSTER test_shard_localhost FROM $incremental_changed FORMAT Null" 2>&1 \
    | grep -o -m1 "the grant NAMED COLLECTION ON s3_conn"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'restored_by_user'"
