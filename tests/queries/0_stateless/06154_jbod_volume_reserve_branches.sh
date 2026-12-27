#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A volume of a storage policy that holds more than one disk is a JBOD volume, and it picks the disk
# of a new part. It refuses a part that is larger than its max_data_part_size so that the part goes
# to the next volume, it tries every disk of the volume once before it gives up, and it never
# reserves on a read-only disk. min_free_disk_ratio_to_perform_insert = 1 asks that the whole disk
# stay free after the reservation, which a disk that holds data cannot satisfy, so every disk of the
# volume refuses and the insert fails. Documented in
# docs/reference/settings/merge-tree-settings/min-free.mdx (min_free_disk_ratio_to_perform_insert:
# "an exception is thrown and the insert is not executed") and in
# docs/reference/engines/table-engines/mergetree-family/mergetree.mdx (storage policy
# configuration, max_data_part_size_bytes and load_balancing). A JBOD volume is built from the
# configuration only, so the policies here are given to clickhouse-local in its own configuration
# file.

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_jbod_reserve"
CONFIG="${WORK}/config.xml"
mkdir -p "${WORK}"

cat > "${CONFIG}" <<XML
<clickhouse>
    <storage_configuration>
        <disks>
            <jbod_a><type>local</type><path>${WORK}/a/</path></jbod_a>
            <jbod_b><type>local</type><path>${WORK}/b/</path></jbod_b>
            <jbod_c><type>local</type><path>${WORK}/c/</path></jbod_c>
            <jbod_read_only>
                <type>object_storage</type>
                <object_storage_type>local</object_storage_type>
                <metadata_type>local</metadata_type>
                <path>${WORK}/read_only/</path>
                <read_only>1</read_only>
            </jbod_read_only>
        </disks>
        <policies>
            <round_robin_policy>
                <volumes><jbod><disk>jbod_a</disk><disk>jbod_b</disk></jbod></volumes>
            </round_robin_policy>
            <least_used_policy>
                <volumes><jbod>
                    <disk>jbod_a</disk><disk>jbod_read_only</disk>
                    <load_balancing>least_used</load_balancing>
                </jbod></volumes>
            </least_used_policy>
            <limited_first_volume_policy>
                <volumes>
                    <small>
                        <disk>jbod_a</disk><disk>jbod_b</disk>
                        <max_data_part_size_bytes>1048576</max_data_part_size_bytes>
                    </small>
                    <big><disk>jbod_c</disk></big>
                </volumes>
            </limited_first_volume_policy>
        </policies>
    </storage_configuration>
</clickhouse>
XML

local_query()
{
    # --ignore-error: the first of the two refused inserts below would otherwise stop the client
    # before the second one runs.
    ${CLICKHOUSE_LOCAL} --config-file="${CONFIG}" --path="${WORK}/db" --ignore-error -q "$1" 2>&1
}

# Round robin: the volume reserves on the disk whose turn it is, jbod_a, which refuses; it then
# retries the one disk it has not tried yet, jbod_b, which refuses as well. No disk is left, so the
# volume reserves nothing and the insert is refused.
#
# Least used: the writable jbod_a has the most unreserved space and is tried first, and refuses. The
# read-only jbod_read_only is tried next, but a read-only disk only has its free space refreshed and
# is never reserved on. Both disks of the volume are used up, so that insert is refused as well.

local_query "
    CREATE TABLE round_robin (k UInt8) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'round_robin_policy', min_free_disk_ratio_to_perform_insert = 1;
    INSERT INTO round_robin VALUES (1);
    CREATE TABLE least_used (k UInt8) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'least_used_policy', min_free_disk_ratio_to_perform_insert = 1;
    INSERT INTO least_used VALUES (1);
" | grep -oF 'NOT_ENOUGH_SPACE'

# A part that fits into the 1 MiB limit of the first volume is reserved on that volume. A part of
# about 5 MB is over the limit, so the first volume reserves nothing and the part lands on the next
# volume. One block gives one part: max_block_size and max_threads decide how many blocks numbers()
# gives out and max_insert_threads how many are written at once, so all three are pinned to keep the
# single part of the second table well above the limit.

local_query "
    CREATE TABLE small_part (k UInt8, s String) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'limited_first_volume_policy';
    INSERT INTO small_part VALUES (1, 'x');
    SELECT DISTINCT disk_name FROM system.parts
        WHERE database = currentDatabase() AND table = 'small_part' AND active;
    CREATE TABLE big_part (k UInt32, s String) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'limited_first_volume_policy';
    INSERT INTO big_part SELECT number, randomString(200) FROM numbers(25000)
        SETTINGS max_block_size = 100000, max_threads = 1, max_insert_threads = 1;
    SELECT DISTINCT disk_name FROM system.parts
        WHERE database = currentDatabase() AND table = 'big_part' AND active;
"

rm -rf "${WORK:?}"
