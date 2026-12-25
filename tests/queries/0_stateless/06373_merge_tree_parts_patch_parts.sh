#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# A patch part of a lightweight update holds updates to the rows of other parts, not rows of its own.
# `mergeTreeParts` cannot apply it, so it must reject it instead of returning its rows as extra data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DISK_ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_patch_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --enable_lightweight_update 1 --mutations_sync 2 --query "
    DROP TABLE IF EXISTS mtp_patch SYNC;
    CREATE TABLE mtp_patch (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/data/'),
        enable_block_number_column = 1,
        enable_block_offset_column = 1,
        apply_patches_on_merge = 0,
        index_granularity_bytes = 10485760,
        min_rows_for_wide_part = 0,
        min_bytes_for_wide_part = 0;
    INSERT INTO mtp_patch SELECT number, number FROM numbers(3);
    UPDATE mtp_patch SET v = v + 10 WHERE id = 1;
    SELECT count(), sum(v) FROM mtp_patch;"

# Argument: the condition on the part name.
function read_parts()
{
    local description
    description=$(${CLICKHOUSE_CLIENT} --format TSVRaw --query "
        SELECT arrayStringConcat(groupArray(
            part_type || '(path = ''' || replaceOne(path, '${DISK_ROOT}/', '')
            || ''', marks_count = ' || toString(marks)
            || ', ranges = [(0, ' || toString(marks - 1) || ')]'
            || ', has_lightweight_delete = ' || toString(toUInt8(has_lightweight_delete)) || ')'), ', ')
        FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_patch' AND active AND $1")

    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(v) FROM mergeTreeParts(
            structure('id UInt64, v UInt64'),
            parts(${description}),
            disk(type = local, path = '${DISK_ROOT}/'),
            table_settings(index_granularity_bytes = 10485760))" 2>&1 | grep -o -E 'is a patch part of a lightweight update|^[0-9]+	[0-9]+$' | head -1
}

echo "--- the base part alone"
read_parts "NOT startsWith(name, 'patch-')"

echo "--- with the patch part"
read_parts "1"

${CLICKHOUSE_CLIENT} --query "DROP TABLE mtp_patch SYNC"
