#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --database_atomic_wait_for_drop_and_detach_synchronously 1 --multiline"

# With `lazy_load_tables`, the disks defined inline with `disk(...)` are created only when the defining table is loaded
# on first access. A `Distributed` table is always loaded eagerly, so when it uses the implicit storage policy of such a
# disk, `ATTACH DATABASE` must create the disk for it after the disk was released together with the database.
# The disk is a plain `local` disk: `Distributed` writes its queue files into the directory of the disk directly.
db="${CLICKHOUSE_DATABASE}_lazy_dist"
disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"

$CLIENT -q "
DROP DATABASE IF EXISTS $db SYNC;
CREATE DATABASE $db ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE $db.z_defining (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$disk', type = 'local', path = '${CLICKHOUSE_DISKS_FILES}/$disk/');

CREATE TABLE $db.a_distributed (a Int32) ENGINE = Distributed(test_shard_localhost, $db, z_defining, rand(), '__$disk');

INSERT INTO $db.z_defining SELECT number FROM numbers(5);

DETACH DATABASE $db;
SELECT 'disks after detach', count() FROM system.disks WHERE name = '$disk';

ATTACH DATABASE $db;
SELECT 'disks after attach', count() FROM system.disks WHERE name = '$disk';
INSERT INTO $db.a_distributed SELECT number FROM numbers(3);
SYSTEM FLUSH DISTRIBUTED $db.a_distributed;
SELECT 'rows in the defining table', count() FROM $db.z_defining;

DROP DATABASE $db SYNC;
SELECT 'disks after drop', count() FROM system.disks WHERE name = '$disk';
"
