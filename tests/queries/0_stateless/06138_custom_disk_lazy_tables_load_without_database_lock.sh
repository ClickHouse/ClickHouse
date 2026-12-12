#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --database_atomic_wait_for_drop_and_detach_synchronously 1 --multiline"

# With `lazy_load_tables`, a table referring by name to a disk defined inline by another table loads that table first.
# It must not wait for the mutex of the database, which `RENAME TABLE` holds while it loads the renamed table, nor for
# another table referring to the same disk, which may be loading at the same time.
db="${CLICKHOUSE_DATABASE}_lazy_lock"
disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"

$CLIENT -q "
DROP DATABASE IF EXISTS $db SYNC;
CREATE DATABASE $db ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE $db.z_defining (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$disk', type = 'local_blob_storage', path = '${CLICKHOUSE_DISKS_FILES}/$disk/');
CREATE TABLE $db.a_policy (a Int32) ENGINE = MergeTree() ORDER BY tuple() SETTINGS storage_policy = '__$disk';
CREATE TABLE $db.b_policy (a Int32) ENGINE = MergeTree() ORDER BY tuple() SETTINGS storage_policy = '__$disk';
CREATE TABLE $db.c_policy (a Int32) ENGINE = MergeTree() ORDER BY tuple() SETTINGS storage_policy = '__$disk';

INSERT INTO $db.z_defining SELECT number FROM numbers(5);
INSERT INTO $db.a_policy SELECT number FROM numbers(6);
INSERT INTO $db.b_policy SELECT number FROM numbers(7);
INSERT INTO $db.c_policy SELECT number FROM numbers(8);

DETACH DATABASE $db;
ATTACH DATABASE $db;
RENAME TABLE $db.a_policy TO $db.a_renamed;
SELECT 'rows in the renamed table', count() FROM $db.a_renamed;

DETACH DATABASE $db;
ATTACH DATABASE $db;
"

out_b="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_b"
out_c="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_c"
$CLIENT -q "SELECT 'rows in b', count() FROM $db.b_policy" > "$out_b" 2>&1 &
$CLIENT -q "SELECT 'rows in c', count() FROM $db.c_policy" > "$out_c" 2>&1 &
wait
cat "$out_b" "$out_c"
rm -f "$out_b" "$out_c"

$CLIENT -q "
SELECT 'rows in the defining table', count() FROM $db.z_defining;
DROP DATABASE $db SYNC;
SELECT 'disks after drop', count() FROM system.disks WHERE name = '$disk';
"
