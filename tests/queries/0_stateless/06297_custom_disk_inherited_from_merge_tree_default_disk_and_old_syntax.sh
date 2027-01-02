#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table that takes its custom disk from the server's `merge_tree` defaults without naming it has to keep the disk
# registered: dropping the table that defined the disk must not take the disk away from it. The disk comes from
# the default `disk`, or from the default `storage_policy` `__<disk>` for a table in the old `MergeTree` syntax,
# which has no `SETTINGS`.
for mode in default_disk old_syntax
do
    work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_${mode}"
    rm -rf "$work"
    mkdir -p "$work/blobs"
    disk="d_${CLICKHOUSE_TEST_UNIQUE_NAME}"

    if [ "$mode" = default_disk ]
    then
        default_setting="<disk>$disk</disk>"
        columns='x UInt8'
        engine='MergeTree ORDER BY x'
        first='(1)'
        second='(2)'
    else
        default_setting="<storage_policy>__$disk</storage_policy>"
        columns='dt Date, x UInt8'
        engine='MergeTree(dt, x, 8192)'
        first="('2026-12-17', 1)"
        second="('2026-12-17', 2)"
    fi

    cat > "$work/config.xml" <<XML
<clickhouse>
    <merge_tree>$default_setting</merge_tree>
    <custom_local_disks_base_directory>$work/blobs/</custom_local_disks_base_directory>
</clickhouse>
XML

    echo "$mode"
    $CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --query "
    SET allow_deprecated_syntax_for_merge_tree = 1;
    CREATE DATABASE test ENGINE = Atomic;
    CREATE TABLE test.defining (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(name = '$disk', type = local, path = '$work/blobs/$disk/');
    CREATE TABLE test.dependent ($columns) ENGINE = $engine;
    INSERT INTO test.dependent VALUES $first;
    DROP TABLE test.defining SYNC;
    SELECT 'disks after dropping the defining table', count() FROM system.disks WHERE name = '$disk';
    INSERT INTO test.dependent VALUES $second;
    SELECT 'rows', count() FROM test.dependent;
    DROP TABLE test.dependent SYNC;
    SELECT 'disks after dropping all tables', count() FROM system.disks WHERE name = '$disk';
    "

    rm -rf "$work"
done
