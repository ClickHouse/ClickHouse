#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RESTORE ... ON CLUSTER` of an incremental backup opens its base backup from the locator stored in the backup, which
# may name a named collection, with keys that replace those of the collection: the hosts may read that collection, as the
# initiator did.

db="${CLICKHOUSE_DATABASE}_atomic"
base="S3(s3_conn, 'backups/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_base')"
incremental="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental')"
base_with_url="S3(s3_conn, url = 'http://localhost:11111/test/backups/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_base')"
incremental_with_url="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental_with_url')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $db SYNC"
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
