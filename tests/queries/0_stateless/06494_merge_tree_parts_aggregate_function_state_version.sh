#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# The type of an aggregate function state is written to `columns.txt` of a part without a version when its version
# is 0. `mergeTreeParts` reads such a state with the version 0, as the table does, not with the current version of
# the function, whose format is different.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DISK_ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_state_version_${CLICKHOUSE_DATABASE}"
INDEX_GRANULARITY_BYTES=10485760

for part_type in compact wide
do
    if [ "$part_type" = wide ]; then MIN_BYTES_FOR_WIDE_PART=0; else MIN_BYTES_FOR_WIDE_PART=1000000000; fi

    ${CLICKHOUSE_CLIENT} --allow_suspicious_aggregate_function_version_0 1 --query "
        DROP TABLE IF EXISTS mtp_states SYNC;
        CREATE TABLE mtp_states (k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)), n Array(AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))))
        ENGINE = MergeTree ORDER BY k
        SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/${part_type}/'),
            index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
            min_bytes_for_wide_part = ${MIN_BYTES_FOR_WIDE_PART},
            min_rows_for_wide_part = 0;
        INSERT INTO mtp_states SELECT
            1,
            sumMapState([toUInt8(0), toUInt8(1), toUInt8(2)], [toUInt8(1), toUInt8(2), toUInt8(3)]),
            [sumMapState([toUInt8(5), toUInt8(6)], [toUInt8(7), toUInt8(8)])];"

    # `system.parts.path` is absolute, the table function wants it relative to the root of its own disk.
    PARTS=$(${CLICKHOUSE_CLIENT} --format TSVRaw --query "
        SELECT arrayStringConcat(groupArray(
            part_type || '(path = ''' || replaceOne(path, '${DISK_ROOT}/', '')
            || ''', marks_count = ' || toString(marks)
            || ', ranges = [(0, ' || toString(marks - 1) || ')], has_lightweight_delete = 0)'), ', ')
        FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_states' AND active")

    ${CLICKHOUSE_CLIENT} --query "SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_states' AND active"

    echo "-- the table"
    ${CLICKHOUSE_CLIENT} --query "SELECT k, finalizeAggregation(s), arrayMap(x -> finalizeAggregation(x), n) FROM mtp_states"

    echo "-- mergeTreeParts"
    ${CLICKHOUSE_CLIENT} --allow_suspicious_aggregate_function_version_0 1 --query "
        SELECT k, finalizeAggregation(s), arrayMap(x -> finalizeAggregation(x), n)
        FROM mergeTreeParts(
            structure('k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)), n Array(AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)))'),
            parts(${PARTS}),
            disk(type = local, path = '${DISK_ROOT}/'),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))"
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE mtp_states SYNC"
