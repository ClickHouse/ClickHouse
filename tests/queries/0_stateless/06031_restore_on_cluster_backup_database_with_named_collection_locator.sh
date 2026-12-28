#!/usr/bin/env bash
# Tags: no-fasttest, no-encrypted-storage
# Tag no-fasttest: requires S3
# Tag no-encrypted-storage: a `Backup` database cannot read the parts of a table on an encrypted disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Backup` database reads its backup from a locator that may name a named collection. `RESTORE ... ON CLUSTER` of such a
# database: the hosts may read that collection, as the initiator did.

source_db="${CLICKHOUSE_DATABASE}_source"
backup_db="${CLICKHOUSE_DATABASE}_backup"
restored_db="${CLICKHOUSE_DATABASE}_restored"
inner="S3(s3_conn, 'backups/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_inner')"
outer="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_outer')"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $restored_db SYNC; DROP DATABASE IF EXISTS $backup_db SYNC; DROP DATABASE IF EXISTS $source_db SYNC;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $source_db ENGINE = Atomic;
    CREATE TABLE $source_db.t (x UInt32) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $source_db.t VALUES (42);
    BACKUP DATABASE $source_db TO $inner FORMAT Null;
    CREATE DATABASE $backup_db ENGINE = Backup('$source_db', $inner);
    BACKUP DATABASE $backup_db TO $outer FORMAT Null;
    RESTORE DATABASE $backup_db AS $restored_db ON CLUSTER test_shard_localhost FROM $outer FORMAT Null;
    SELECT * FROM $restored_db.t;"
