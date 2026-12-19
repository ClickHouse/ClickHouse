#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# `mergeTreeParts` builds its reader from the files of the part, so a part without `columns.txt`, or whose
# `columns.txt` lists no columns, or lists other columns than `columns_substreams.txt` describes, has to be
# reported as corrupted, the same way a table reports it when it loads the part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_malformed_${CLICKHOUSE_DATABASE}"
SOURCE_ROOT="${BASE_ROOT}/source"
READER_ROOT="${BASE_ROOT}/reader"
INDEX_GRANULARITY_BYTES=10485760

rm -rf "${BASE_ROOT}"
mkdir -p "${SOURCE_ROOT}" "${READER_ROOT}"

# The source parts are written by `clickhouse-local` into a directory of the test itself, and every
# malformed variant is a copy of them, so that the test does not touch any part of the server.
SOURCE_PARTS=$(${CLICKHOUSE_LOCAL} --path "${SOURCE_ROOT}" --query "
    CREATE TABLE mtp_malformed_compact (id Int64) ENGINE = MergeTree ORDER BY id
    SETTINGS index_granularity = 512, index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
    INSERT INTO mtp_malformed_compact SELECT number FROM numbers(1000);
    CREATE TABLE mtp_malformed_wide (id Int64) ENGINE = MergeTree ORDER BY id
    SETTINGS index_granularity = 512, index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
    INSERT INTO mtp_malformed_wide SELECT number FROM numbers(1000);
    SELECT replaceOne(table, 'mtp_malformed_', ''), part_type, path, marks FROM system.parts
    WHERE database = currentDatabase() AND table LIKE 'mtp_malformed_%' AND active ORDER BY table")

# Arguments: kind (compact or wide), variant directory, the query to run over the part.
function read_part()
{
    local part_type marks
    part_type=$(echo "${SOURCE_PARTS}" | awk -v kind="$1" '$1 == kind { print $2 }')
    marks=$(echo "${SOURCE_PARTS}" | awk -v kind="$1" '$1 == kind { print $4 }')

    ${CLICKHOUSE_CLIENT} --query "
        SELECT $3 FROM mergeTreeParts(
            structure('id Int64'),
            parts(${part_type}(path = '$2/all_1_1_0/', marks_count = ${marks}, ranges = [(0, $((marks - 1)))], has_lightweight_delete = 0)),
            disk(type = local, path = '${READER_ROOT}/'),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 | grep -o -m1 -E 'CORRUPTED_DATA|^[0-9]+$'
}

# Arguments: kind, variant directory. Prints the directory of the new copy of the part.
function copy_part()
{
    local source_path
    source_path=$(echo "${SOURCE_PARTS}" | awk -v kind="$1" '$1 == kind { print $3 }')
    mkdir -p "${READER_ROOT}/$2"
    cp -r "${source_path%/}" "${READER_ROOT}/$2/all_1_1_0"
    echo "${READER_ROOT}/$2/all_1_1_0"
}

echo "--- intact parts"
for kind in compact wide
do
    copy_part ${kind} "${kind}_intact" > /dev/null
    read_part ${kind} "${kind}_intact" "count()"
    read_part ${kind} "${kind}_intact" "sum(id)"
done

for kind in compact wide
do
    echo "--- ${kind}: columns.txt without columns"
    part=$(copy_part ${kind} "${kind}_no_columns")
    printf 'columns format version: 1\n0 columns:\n' > "${part}/columns.txt"
    read_part ${kind} "${kind}_no_columns" "count()"
    read_part ${kind} "${kind}_no_columns" "sum(id)"

    echo "--- ${kind}: columns.txt with other columns than columns_substreams.txt"
    part=$(copy_part ${kind} "${kind}_other_columns")
    printf 'columns format version: 1\n2 columns:\n`id` Int64\n`extra` Int64\n' > "${part}/columns.txt"
    read_part ${kind} "${kind}_other_columns" "count()"
    read_part ${kind} "${kind}_other_columns" "sum(id)"

    # Without the column list of the part there is nothing to check the description against
    # (e.g. `has_lightweight_delete`), so the part is rejected instead of trusting the query structure.
    echo "--- ${kind}: no columns.txt"
    part=$(copy_part ${kind} "${kind}_missing_columns")
    rm -f "${part}/columns.txt" "${part}/columns_substreams.txt" "${part}/serialization.json"
    read_part ${kind} "${kind}_missing_columns" "count()"
    read_part ${kind} "${kind}_missing_columns" "sum(id)"
done

rm -rf "${BASE_ROOT}"
