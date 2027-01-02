#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --database_atomic_wait_for_drop_and_detach_synchronously 1 --multiline"

# With `lazy_load_tables`, a table referring by name to a disk defined inline by another table loads that table first.
# Only the tables defining the missing disks are loaded: another table of the database defining a disk inline, which
# cannot be loaded because the disk it wraps is gone, must not make the access to the first table fail.
db="${CLICKHOUSE_DATABASE}_lazy_only_defining"
good="${CLICKHOUSE_TEST_UNIQUE_NAME}_good"
other="${CLICKHOUSE_TEST_UNIQUE_NAME}_other"
cache="${CLICKHOUSE_TEST_UNIQUE_NAME}_cache"

other_definition="disk(name = '$other', type = 'local_blob_storage', path = '${CLICKHOUSE_DISKS_FILES}/$other/')"

$CLIENT -q "
DROP DATABASE IF EXISTS $db SYNC;
CREATE DATABASE $db ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE $db.def_good (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$good', type = 'local_blob_storage', path = '${CLICKHOUSE_DISKS_FILES}/$good/');
CREATE TABLE $db.def_other (a Int32) ENGINE = MergeTree() ORDER BY tuple() SETTINGS disk = $other_definition;
CREATE TABLE $db.uses_cache (a Int32) ENGINE = MergeTree() ORDER BY tuple()
SETTINGS disk = disk(name = '$cache', type = cache, max_size = '1Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki', path = '$cache/', disk = '$other');
CREATE TABLE $db.dep (a Int32) ENGINE = MergeTree() ORDER BY tuple() SETTINGS storage_policy = '__$good';

INSERT INTO $db.def_good SELECT number FROM numbers(5);
INSERT INTO $db.dep SELECT number FROM numbers(6);

-- After this, the disk wrapped by the cache disk is defined by no table, so \`uses_cache\` cannot be loaded.
DROP TABLE $db.def_other SYNC;

DETACH DATABASE $db;
ATTACH DATABASE $db;

SELECT 'rows in dep', count() FROM $db.dep;
SELECT 'rows in def_good', count() FROM $db.def_good;

-- Define the wrapped disk again, so that the table on the cache disk can be loaded to be dropped. It is dropped before
-- the database: \`DROP DATABASE\` does not know that it depends on \`def_other_again\` and may drop that one first.
CREATE TABLE $db.def_other_again (a Int32) ENGINE = MergeTree() ORDER BY tuple() SETTINGS disk = $other_definition;
DROP TABLE $db.uses_cache SYNC;
DROP DATABASE $db SYNC;
SELECT 'disks after drop', count() FROM system.disks WHERE name IN ('$good', '$other', '$cache');
"
