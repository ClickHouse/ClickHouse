#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree
# no-parallel: the fail point is global, and would pause the shutdown of the custom disks of other tests.
# no-fasttest: tests that enable a fail point run alone, and are kept out of the fast test.
# no-replicated-database: the custom disk should not be shared between replicas.
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A custom disk with `local` metadata is unregistered when the last table using it is dropped, and then shut down in
# the background. Until then, it still writes to its metadata directory: its queue of blobs to remove is kept in
# `.metadata/blobs_to_remove.log` there, and is compacted on shutdown. A disk with another name and the same explicit
# `metadata_path` waits for it, so that the old disk does not rewrite the queue of the new one.

CLIENT="${CLICKHOUSE_CLIENT} --database_atomic_wait_for_drop_and_detach_synchronously 1"

base="${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
old_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_old"
new_disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_new"

disk_definition()
{
    echo "disk(name = '$1', type = local_blob_storage, path = '$base/objects/', metadata_path = '$base/metadata/')"
}

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT custom_disk_registry_pause_before_shutdown"' EXIT

$CLIENT -q "
DROP TABLE IF EXISTS t_old SYNC;
DROP TABLE IF EXISTS t_new SYNC;

CREATE TABLE t_old (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS disk = $(disk_definition "$old_disk");
INSERT INTO t_old SELECT number FROM numbers(10);
"

$CLIENT -q "SYSTEM ENABLE FAILPOINT custom_disk_registry_pause_before_shutdown"
$CLIENT -q "DROP TABLE t_old SYNC"
$CLIENT -q "SYSTEM WAIT FAILPOINT custom_disk_registry_pause_before_shutdown PAUSE"

echo "-- the old disk is unregistered, but not shut down yet"
$CLIENT -q "SELECT count() FROM system.disks WHERE name = '$old_disk'"

query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_create_new_$RANDOM"
$CLIENT --query_id "$query_id" -q "CREATE TABLE t_new (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS disk = $(disk_definition "$new_disk")" &
create_pid=$!

# Wait until the creation of the table on the new disk has started.
for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id'")" = "1" ] && break
    sleep 0.1
done

echo "-- the new disk waits for the old one"
$CLIENT -q "SELECT count() FROM system.disks WHERE name = '$new_disk'"
$CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id'"

$CLIENT -q "SYSTEM DISABLE FAILPOINT custom_disk_registry_pause_before_shutdown"
wait $create_pid

echo "-- after the shutdown of the old disk"
$CLIENT -q "
SELECT count() FROM system.disks WHERE name IN ('$old_disk', '$new_disk');
INSERT INTO t_new SELECT number FROM numbers(20);
SELECT count() FROM t_new;
DROP TABLE t_new SYNC;
"
