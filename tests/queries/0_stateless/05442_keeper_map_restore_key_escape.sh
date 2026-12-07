#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database
# Tag: no-fasttest - requires S3

# A backup is user input. A key in the data file of the backup must not reach Keeper nodes outside of the data node of the table.

# In this branch `BACKUP` to S3 logs a warning about `s3_disable_checksum` when `max_backup_bandwidth` is set (it is set in the test config).
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup_url="http://localhost:11111/test/backups/$CLICKHOUSE_DATABASE/keeper_map_restore_key_escape"
s3_location="'$backup_url', 'test', 'testtest'"
escaping_key="/${CLICKHOUSE_DATABASE}_05442"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS keeper_map_restore SYNC;
    CREATE TABLE keeper_map_restore (key UInt64, value UInt64) ENGINE = KeeperMap('/$CLICKHOUSE_DATABASE/restore_esc') PRIMARY KEY key;
    INSERT INTO keeper_map_restore SELECT 1, 11;
"

$CLICKHOUSE_CLIENT -q "BACKUP TABLE keeper_map_restore TO S3($s3_location)" | cut -f2
$CLICKHOUSE_CLIENT -q "DROP TABLE keeper_map_restore SYNC"

# `_path` starts with the bucket name, the URL of the file does not.
data_file=$($CLICKHOUSE_CLIENT -q "SELECT _path FROM s3('$backup_url/**', 'test', 'testtest', 'One') WHERE _path LIKE '%/data.bin'")
data_url="http://localhost:11111/${data_file}"

# Replace the data file with one that has an absolute key: it would create the node at the root of Keeper.
# `RESTORE` does not verify the sizes or checksums of the backup files, so the edited file is accepted.
$CLICKHOUSE_CLIENT -q "SELECT '$escaping_key', 'v' FORMAT RowBinary" \
    | $CLICKHOUSE_COMPRESSOR \
    | $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('$data_url', 'test', 'testtest', 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB"

restore_error=$($CLICKHOUSE_CLIENT -q "RESTORE TABLE keeper_map_restore FROM S3($s3_location)" 2>&1)
[[ "$restore_error" == *KEEPER_EXCEPTION* ]] && echo 'KEEPER_EXCEPTION'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/' AND name = '${escaping_key#/}'"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS keeper_map_restore SYNC"
