#!/usr/bin/env bash

# Reading a part with damaged shared data of a `JSON` column, or with a damaged null map of a `Nullable(Tuple)` column,
# fails with CORRUPTED_DATA or INCORRECT_DATA, not with a logical error (which aborts debug builds), a crash or wrong values.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

WIDE="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
COMPACT="min_bytes_for_wide_part = '1G', min_rows_for_wide_part = '1G'"

function create_table()
{
    local name=$1
    local max_dynamic_paths=$2
    local part_type=$3
    local shared_data_version=$4
    local buckets=$5

    echo "CREATE TABLE ${name} (k UInt64, j JSON(max_dynamic_paths = ${max_dynamic_paths}) CODEC(NONE)) ENGINE = MergeTree ORDER BY k
        SETTINGS ${part_type}, min_bytes_for_full_part_storage = 0, write_marks_for_substreams_in_compact_parts = 1,
            object_serialization_version = 'v3', object_shared_data_serialization_version = '${shared_data_version}',
            object_shared_data_serialization_version_for_small_parts = '${shared_data_version}',
            object_shared_data_buckets_for_wide_part = ${buckets}, object_shared_data_buckets_for_compact_part = ${buckets};"
}

TYPED_PATH_ENGINE="ENGINE = MergeTree ORDER BY k SETTINGS ${WIDE}, min_bytes_for_full_part_storage = 0,
    object_serialization_version = 'v3', object_typed_shared_data_serialization_version = 'v2'"

# With two buckets, `path_c` is in the first one, `path_a` and `path_b` are in the second one.
ROW='{"path_a" : 1, "path_b" : 2, "path_c" : 3}'

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
    $(create_table bucket_rows 0 "${WIDE}" map_with_buckets 2)
    $(create_table bucket_chunks 0 "${WIDE}" advanced 2)
    $(create_table path_indexes 0 "${WIDE}" advanced 1)
    $(create_table path_values 0 "${WIDE}" advanced 1)
    $(create_table compact_rows 0 "${COMPACT}" advanced 1)
    $(create_table compact_chunks 0 "${COMPACT}" advanced 2)
    $(create_table duplicate_path 1 "${COMPACT}" advanced 1)
    CREATE TABLE bucket_rows_other AS bucket_rows;
    CREATE TABLE bucket_chunks_other AS bucket_chunks;
    CREATE TABLE path_indexes_other AS path_indexes;
    CREATE TABLE path_values_other AS path_values;
    CREATE TABLE typed_path (k UInt64, j JSON(SHARED path_a Array(UInt64))) ${TYPED_PATH_ENGINE};
    CREATE TABLE typed_path_other (k UInt64, j JSON(SHARED path_a Nullable(UInt64))) ${TYPED_PATH_ENGINE};
    CREATE TABLE null_map (k UInt64, j Nullable(Tuple(a Nullable(UInt64)))) ENGINE = MergeTree ORDER BY k
        SETTINGS ${WIDE}, min_bytes_for_full_part_storage = 0;
    CREATE TABLE null_map_other AS null_map;

    INSERT INTO bucket_rows SELECT number, '${ROW}' FROM numbers(3);
    INSERT INTO bucket_rows_other SELECT number, '${ROW}' FROM numbers(1);
    INSERT INTO bucket_chunks SELECT number, '${ROW}' FROM numbers(3);
    INSERT INTO bucket_chunks_other SELECT number, '${ROW}' FROM numbers(1);
    INSERT INTO path_indexes SELECT number, '${ROW}' FROM numbers(3);
    INSERT INTO path_indexes_other SELECT number, '{\"path_a\" : 1}' FROM numbers(3);
    INSERT INTO path_values SELECT number, '${ROW}' FROM numbers(3);
    INSERT INTO path_values_other SELECT number, '${ROW}' FROM numbers(1);
    INSERT INTO compact_rows SELECT number, '${ROW}' FROM numbers(3);
    INSERT INTO compact_chunks SELECT number, '${ROW}' FROM numbers(3);
    INSERT INTO duplicate_path VALUES (1, '{\"path_a\" : 1}'), (2, '{\"path_b\" : 2, \"path_c\" : 3}'), (3, '{\"path_a\" : 4}');
    INSERT INTO typed_path SELECT number, '{\"path_a\" : [1]}' FROM numbers(3);
    INSERT INTO typed_path_other SELECT number, '{\"path_a\" : 1}' FROM numbers(3);
    INSERT INTO null_map SELECT number, tuple(number) FROM numbers(3);
    INSERT INTO null_map_other SELECT number, tuple(number) FROM numbers(1);

    INSERT INTO FUNCTION file('${WORKING_DIR}/files', TSVRaw)
        SELECT table, substream, path || (filename = '' ? 'data' : filename) || '.bin'
        FROM system.parts_columns ARRAY JOIN substreams AS substream, filenames AS filename
        WHERE database = currentDatabase() AND column = 'j' AND active;
" </dev/null

function get_file()
{
    awk -F '\t' -v table_name="$1" -v substream="$2" '$1 == table_name && $2 == substream { print $3 }' "${WORKING_DIR}/files"
}

# The part gets one stream of a part with other data.
function replace_stream()
{
    local file
    file=$(get_file "$1" "$2")
    cp --remove-destination "$(get_file "$1_other" "$2")" "${file}"
    rm "$(dirname "${file}")/checksums.txt"
}

# The number of bytes stays the same, and the blocks are read without a check of their checksums.
function patch_part()
{
    LC_ALL=C sed -i "$2" "$(get_file "$1" 'j.object_structure')"
}

replace_stream bucket_rows 'j.object_shared_data.1.size0'
replace_stream bucket_chunks 'j.object_shared_data.1.structure'
replace_stream path_indexes 'j.object_shared_data.0.structure'
replace_stream path_values 'j.object_shared_data.copy.values'
# The header names the substreams of each path, and an `Array` has other substreams than a `Nullable`.
replace_stream typed_path 'j.object_typed_shared_data.header'
replace_stream null_map 'j.null'

# A chunk starts with the number of rows, the number of paths and the length of the first path.
patch_part compact_rows 's/\x03\x03\x06path_a/\x04\x03\x06path_a/'
# One chunk of the second bucket becomes two: without paths, and with a shorter name of the second path.
patch_part compact_chunks 's/\x03\x02\x06path_a\x06path_b/\x01\x00\x02\x02\x06path_a\x04path/'
patch_part duplicate_path 's/path_[bc]/path_a/g'

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery --ignore-error --checksum_on_read 0 -q "
    SELECT j FROM bucket_rows;
    SELECT distinctJSONPaths(j) FROM bucket_rows;
    SELECT j FROM bucket_chunks;
    SELECT j FROM path_indexes;
    SELECT j FROM path_values;
    SELECT j FROM compact_rows;
    SELECT j.path_a FROM compact_rows;
    SELECT j FROM compact_chunks;
    SELECT j FROM duplicate_path;
    SELECT j.path_a FROM typed_path;
    SELECT j.a FROM null_map;
" </dev/null 2>&1 | sed -nE 's/^Code: [0-9]+\. DB::Exception: (.*): \(while reading column .*\(([A-Z_]+)\).*$/\2: \1/p'

rm -rf "${WORKING_DIR}"
