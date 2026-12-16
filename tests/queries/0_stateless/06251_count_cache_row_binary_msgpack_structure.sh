#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: MsgPack is not in the fast test build

# The cached row count of a file must not be reused by a read whose structure splits the same bytes into other rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}"_*' EXIT

# `count()` uses the cache only with `optimize_count_from_files` and `optimize_trivial_count_query`,
# which the runner turns off at random.
SETTINGS="use_cache_for_count_from_files = 1, optimize_count_from_files = 1, optimize_trivial_count_query = 1"
TYPES_NOT_USED=", input_format_with_types_use_header = 0"

# The file is aged with `touch -d`, because a cache entry is dropped when the file is not older than the entry.
make_file()
{
    printf "$2" > "$1"
    touch -d '2020-01-01' "$1"
}

# count_query <file> <format> <structure> <settings>
count_query()
{
    echo "SELECT count() FROM file('$1', '$2', '$3') SETTINGS $4"
}

# check <name> <format> <file content> <structure A> <settings A> <structure B> <settings B>:
# A, then B, then B without the cache, and on another file B, then A, each order in its own process.
check()
{
    local format=$2 a_first="${DATA_FILE}_$1_a_first" b_first="${DATA_FILE}_$1_b_first"
    make_file "${a_first}" "$3"
    make_file "${b_first}" "$3"
    echo "-- $1"
    ${CLICKHOUSE_LOCAL} -m --query "
    $(count_query "${a_first}" "${format}" "$4" "${SETTINGS}$5");
    $(count_query "${a_first}" "${format}" "$6" "${SETTINGS}$7");
    $(count_query "${a_first}" "${format}" "$6" "use_cache_for_count_from_files = 0$7");"
    ${CLICKHOUSE_LOCAL} -m --query "
    $(count_query "${b_first}" "${format}" "$6" "${SETTINGS}$7");
    $(count_query "${b_first}" "${format}" "$4" "${SETTINGS}$5");"
}

# hit <name> <format> <file content> <structure A> <structure B>: the count of B after A, and whether it came from the cache.
hit()
{
    local file="${DATA_FILE}_$1_hit"
    make_file "${file}" "$3"
    echo "-- $1, from the cache"
    ${CLICKHOUSE_LOCAL} -m --query "
    $(count_query "${file}" "$2" "$4" "${SETTINGS}") FORMAT Null;
    CREATE TEMPORARY TABLE hits AS SELECT sum(value) AS value FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits';
    $(count_query "${file}" "$2" "$5" "${SETTINGS}");
    SELECT (SELECT sum(value) FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits') - (SELECT value FROM hits) > 0;"
}

ROW_BINARY_WITH_NAMES='\x02\x01x\x01y\x02\x00\x02\x00'
ROW_BINARY_WITH_NAMES_AND_TYPES='\x02\x01x\x01y\x06String\x05UInt8\x02\x00\x02\x00'

# The types decide the size of a row.
check RowBinary RowBinary '\x01\x02\x03\x04' 'a UInt8' '' 'a UInt16' ''
check RowBinaryWithDefaults RowBinaryWithDefaults '\x00\x01\x02\x00\x01\x02' 'a UInt8' '' 'a UInt16' ''
# The names decide which type reads which value.
check RowBinaryWithNames RowBinaryWithNames "${ROW_BINARY_WITH_NAMES}" 'x String, y UInt8' '' 'y String, x UInt8' ''
check RowBinaryWithNamesAndTypes RowBinaryWithNamesAndTypes "${ROW_BINARY_WITH_NAMES_AND_TYPES}" \
    'x String, y UInt8' "${TYPES_NOT_USED}" 'y String, x UInt8' "${TYPES_NOT_USED}"
check RowBinaryWithNamesAndTypesAndDefaults RowBinaryWithNamesAndTypesAndDefaults \
    '\x02\x01x\x01y\x06String\x05UInt8\x00\x04\x00\x00\x00\x05\x00\x00' \
    'x String, y UInt8' "${TYPES_NOT_USED}" 'y String, x UInt8' "${TYPES_NOT_USED}"
# A row is as many values as there are columns.
check MsgPack MsgPack '\x01\x02\x03\x04' 'a UInt8' '' 'a UInt8, b UInt8' ''
# A header without columns is not checked against the read: the rows are read with the types of the read.
check RowBinaryWithNamesAndTypes_no_columns_in_header RowBinaryWithNamesAndTypes '\x00\x01\x02\x03\x04' 'a UInt8' '' 'a UInt16' ''

# The parts of the structure that do not split the rows differently keep the count in the cache.
hit RowBinary_other_names RowBinary '\x01\x02\x03\x04' 'a UInt8' 'b UInt8'
hit RowBinaryWithNames_same_structure RowBinaryWithNames "${ROW_BINARY_WITH_NAMES}" 'x String, y UInt8' 'x String, y UInt8'
hit MsgPack_other_types MsgPack '\x01\x02\x03\x04' 'a UInt8' 'b UInt16'

# Settings that change how the same structure splits the rows.
check with_names_use_header RowBinaryWithNames "${ROW_BINARY_WITH_NAMES}" \
    'y String, x UInt8' ', input_format_with_names_use_header = 1' \
    'y String, x UInt8' ', input_format_with_names_use_header = 0'
check column_name_matching_mode RowBinaryWithNamesAndTypes "${ROW_BINARY_WITH_NAMES_AND_TYPES}" \
    'X UInt8, y String' "${TYPES_NOT_USED}, input_format_skip_unknown_fields = 1, input_format_column_name_matching_mode = 'match_case'" \
    'X UInt8, y String' "${TYPES_NOT_USED}, input_format_skip_unknown_fields = 1, input_format_column_name_matching_mode = 'auto'"

# Types that differ only in a parameter.
check QBit RowBinary '\x01\x00\x01\x00\x01\x01\x01\x00\x01\x00' 'q QBit(Int8, 1)' '' 'q QBit(Float32, 1)' ''
# `aggregate_function_input_format` decides which type an `AggregateFunction` column is read with.
check aggregate_function_input_format RowBinary '\x01\x02\x01\x02' \
    'a AggregateFunction(sum, UInt8)' ", aggregate_function_input_format = 'value'" \
    'a AggregateFunction(sum, UInt8)' ", aggregate_function_input_format = 'array'"
