#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If a disk is full, only the parts on it have to wait. The parts on the other disks of the storage policy are still
# mutated, although the background job looks for a merge first, and a merge of the parts on the full disk cannot get
# space either. `system.mutations` shows why the remaining parts are postponed, and `OPTIMIZE` tells why it did nothing.
#
# A policy with several disks needs a configuration file, so the test runs `clickhouse-local`. With
# `keep_free_space_ratio` = 1 a disk reports no free space, whatever the real disk has. With `move_factor` = 0
# parts are not moved from the hot disk in background when the real disk is almost full.

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_full_disk"
mkdir -p "${WORK}"

function write_config()
{
    local config=$1
    local keep_free_space_ratio=$2

    cat > "${WORK}/${config}.xml" <<XML
<clickhouse>
    <storage_configuration>
        <disks>
            <hot><type>local</type><path>${WORK}/hot/</path></hot>
            <cold>
                <type>local</type>
                <path>${WORK}/cold/</path>
                <keep_free_space_ratio>${keep_free_space_ratio}</keep_free_space_ratio>
            </cold>
        </disks>
        <policies>
            <hot_and_cold>
                <volumes><hot><disk>hot</disk></hot><cold><disk>cold</disk></cold></volumes>
                <move_factor>0</move_factor>
            </hot_and_cold>
        </policies>
    </storage_configuration>
</clickhouse>
XML
}

function local_query()
{
    ${CLICKHOUSE_LOCAL} --config-file="${WORK}/$1.xml" --path="${WORK}/db" -q "$2"
}

# `clickhouse-local` stops the background mutations when it exits, so the wait is a part of the same run:
# repeat a query that sleeps while the mutation has not reached the state, and does nothing otherwise.
function wait_until()
{
    for seconds in 0.01 0.02 0.05 0.1 0.2 0.5 1 $(yes 2 | head -n 30)
    do
        echo "SELECT sleep($seconds) FROM system.mutations WHERE database = currentDatabase() AND NOT ($1) FORMAT Null;"
    done
}

write_config enough_space 0
write_config no_space 1

# The first partition has enough parts of the same size for the merge selector to pick them at once.
local_query enough_space "
    CREATE TABLE t (p UInt8, x UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
        SETTINGS storage_policy = 'hot_and_cold';
    SYSTEM STOP MERGES t;
    INSERT INTO t SELECT 1, 0 FROM numbers(10) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_threads = 1;
    INSERT INTO t VALUES (2, 0);
    ALTER TABLE t MOVE PARTITION 1 TO VOLUME 'cold';
    SELECT partition, disk_name, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY ALL ORDER BY ALL;
"

echo 'No space on the cold disk'
local_query no_space "
    ALTER TABLE t UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 0;
    $(wait_until "parts_to_do = 10 AND length(parts_postpone_reasons) = 10")
    SELECT p, sum(x), count() FROM t GROUP BY p ORDER BY p;
    SELECT is_done, parts_to_do, arrayDistinct(mapValues(parts_postpone_reasons)) FROM system.mutations WHERE database = currentDatabase();
"
local_query no_space "OPTIMIZE TABLE t PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 1" 2>&1 \
    | grep -o -m1 'Cannot OPTIMIZE table: Not enough space for merging parts from 1_1_1_0 to 1_10_10_0'

echo 'There is space again'
local_query enough_space "
    $(wait_until "is_done")
    SELECT p, sum(x), count() FROM t GROUP BY p ORDER BY p;
    SELECT is_done, parts_to_do, parts_postpone_reasons FROM system.mutations WHERE database = currentDatabase();
"

rm -rf "${WORK:?}"
