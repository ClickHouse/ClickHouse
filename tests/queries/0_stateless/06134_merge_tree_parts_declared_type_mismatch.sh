#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# The granularity of a wide part read by `mergeTreeParts` is loaded from the stream of the first requested
# column. The stream file names follow the type stored in the part, so a query structure that declares
# another type for the column (`Nullable(String)` for a part that stores `String`) must not make it look
# for a stream the part does not have (`x.null`) and report the part as corrupted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_declared_type_${CLICKHOUSE_DATABASE}"
SOURCE_ROOT="${BASE_ROOT}/source"
READER_ROOT="${BASE_ROOT}/reader"
INDEX_GRANULARITY_BYTES=10485760

rm -rf "${BASE_ROOT}"
mkdir -p "${SOURCE_ROOT}" "${READER_ROOT}"

SOURCE_PART=$(${CLICKHOUSE_LOCAL} --path "${SOURCE_ROOT}" --query "
    CREATE TABLE mtp_declared_type (x String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 512, index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
    INSERT INTO mtp_declared_type SELECT toString(number) FROM numbers(1000);
    SELECT part_type, path, marks FROM system.parts
    WHERE database = currentDatabase() AND table = 'mtp_declared_type' AND active")

part_type=$(echo "${SOURCE_PART}" | cut -f1)
source_path=$(echo "${SOURCE_PART}" | cut -f2)
marks=$(echo "${SOURCE_PART}" | cut -f3)
echo "${part_type}"
cp -r "${source_path%/}" "${READER_ROOT}/all_1_1_0"

for structure in 'x String' 'x Nullable(String)'
do
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(length(x)), countIf(x IS NULL) FROM mergeTreeParts(
            structure('${structure}'),
            parts(${part_type}(path = 'all_1_1_0/', marks_count = ${marks}, ranges = [(0, $((marks - 1)))], has_lightweight_delete = 0)),
            disk(type = local, path = '${READER_ROOT}/'),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 | grep -o -m1 -E 'CORRUPTED_DATA|^[0-9	]+$'
done

rm -rf "${BASE_ROOT}"
