#!/usr/bin/env bash
# A failed `RENAME TABLE` on a `plain_rewritable` disk over a local object storage writes back every directory marker
# that it may have changed. The local object storage truncates a marker already when the write buffer is created, so a
# fault right after that must not leave the marker empty: the part would disappear after the metadata is reloaded.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

cat > "$dir/config.xml" <<CONFIG
<clickhouse><custom_local_disks_base_directory>$dir/</custom_local_disks_base_directory></clickhouse>
CONFIG

$CLICKHOUSE_LOCAL --config-file "$dir/config.xml" --path "$dir/state" --multiquery --ignore-error --query "
SET allow_deprecated_database_ordinary = 1;
CREATE DATABASE d ENGINE = Ordinary;
CREATE TABLE d.t (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = 'disk_06443', type = 'object_storage',
    object_storage_type = 'local', path = '$dir/blobs/',
    metadata_type = 'plain_rewritable', metadata_snapshot_enabled = 0);
INSERT INTO d.t VALUES (1);
SELECT count() FROM d.t;
SYSTEM ENABLE FAILPOINT plain_object_storage_write_fail_on_directory_move;
RENAME TABLE d.t TO d.t2;
SYSTEM DISABLE FAILPOINT plain_object_storage_write_fail_on_directory_move;
SYSTEM RESTART DISK disk_06443;
DETACH TABLE d.t;
ATTACH TABLE d.t;
SELECT count() FROM d.t;
" 2>/dev/null

rm -rf "$dir"
