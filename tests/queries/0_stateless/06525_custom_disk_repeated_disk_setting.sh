#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A setting can be repeated, and its last occurrence wins. So a table with two inline `disk` settings uses the last disk,
# and the first one is not needed. It must not be looked up after it was released: neither when the table is created,
# nor when it is loaded (also lazily), nor by an `ALTER TABLE ... MODIFY SETTING`.
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work/blobs"
first="first_${CLICKHOUSE_TEST_UNIQUE_NAME}"
second="second_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cat > "$work/config.xml" <<XML
<clickhouse>
    <custom_local_disks_base_directory>$work/blobs/</custom_local_disks_base_directory>
</clickhouse>
XML

for lazy in 0 1
do
    $CLICKHOUSE_LOCAL --path "$work/data_$lazy" --config-file "$work/config.xml" --query "
    CREATE DATABASE test ENGINE = Atomic SETTINGS lazy_load_tables = $lazy;
    CREATE TABLE test.t (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(name = '$first', type = local, path = '$work/blobs/first_$lazy/'),
             disk = disk(name = '$second', type = local, path = '$work/blobs/second_$lazy/');
    INSERT INTO test.t VALUES (1);
    SELECT 'lazy_load_tables = $lazy, rows', count() FROM test.t;
    SELECT 'lazy_load_tables = $lazy, disks', replaceOne(name, '_${CLICKHOUSE_TEST_UNIQUE_NAME}', '') FROM system.disks
    WHERE name IN ('$first', '$second') ORDER BY name;
    ALTER TABLE test.t MODIFY SETTING merge_max_block_size = 8191;
    SELECT 'lazy_load_tables = $lazy, rows after ALTER', count() FROM test.t;
    "

    $CLICKHOUSE_LOCAL --path "$work/data_$lazy" --config-file "$work/config.xml" --query "
    SELECT 'lazy_load_tables = $lazy, rows after restart', count() FROM test.t;
    ALTER TABLE test.t MODIFY SETTING merge_max_block_size = 8190;
    INSERT INTO test.t VALUES (2);
    SELECT 'lazy_load_tables = $lazy, rows after restart and ALTER', count() FROM test.t;
    SELECT 'lazy_load_tables = $lazy, disks after restart', replaceOne(name, '_${CLICKHOUSE_TEST_UNIQUE_NAME}', '') FROM system.disks
    WHERE name IN ('$first', '$second') ORDER BY name;
    DROP DATABASE test SYNC;
    "
done

rm -rf "$work"
