#!/usr/bin/env bash

# The cached schema and row count of a `RowBinary` file must not be reused by a read with another value of a setting
# that changes how the same bytes are read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}"_*' EXIT

# `count()` uses the cache only with `optimize_count_from_files` and `optimize_trivial_count_query`,
# which the runner turns off at random.
CACHE="use_cache_for_count_from_files = 1, schema_inference_use_cache_for_file = 1, optimize_count_from_files = 1, optimize_trivial_count_query = 1"
NO_CACHE="use_cache_for_count_from_files = 0, schema_inference_use_cache_for_file = 0, optimize_count_from_files = 1, optimize_trivial_count_query = 1"

settings()
{
    echo "input_format_binary_decode_types_in_binary_format = $1, input_format_binary_read_json_as_string = $2, input_format_with_types_use_header = $3"
}

# make_files <name> <header> [<file with the rows>]: one copy per read order. A cache entry is dropped when the file
# is not older than the entry, so the files are aged with `touch -d`.
make_files()
{
    for order in a_first b_first; do
        local file="${DATA_FILE}_$1_${order}"
        printf "$2" > "${file}"
        if [ -n "${3:-}" ]; then cat "$3" >> "${file}"; fi
        touch -d '2020-01-01' "${file}"
    done
}

# Prints the counts, the code of each failed read, the format names and the cache entries.
run()
{
    ${CLICKHOUSE_LOCAL} --ignore-error -m --query "$1" 2>&1 | sed -nE 's/^(Code: [0-9]+)\..*/\1/p; /^(RowBinary|entries|[0-9]+$)/p'
}

# check <name> <settings A> <settings B> <structure> <format>...: one process reads each file with A, with B, and with B
# without the cache; another process reads the other copy with B, with A, and with A without the cache.
check()
{
    local name=$1 a=$2 b=$3 structure=$4
    shift 4
    for order in a_first b_first; do
        local first=$a second=$b queries=""
        if [ "${order}" = b_first ]; then first=$b; second=$a; fi
        echo "-- ${name}, ${order}"
        for format in "$@"; do
            local file="${DATA_FILE}_${name}_${format}_${order}"
            queries+="
            SELECT '${format}';
            SELECT count() FROM file('${file}', '${format}'${structure}) SETTINGS ${CACHE}, ${first};
            SELECT count() FROM file('${file}', '${format}'${structure}) SETTINGS ${CACHE}, ${second};
            SELECT count() FROM file('${file}', '${format}'${structure}) SETTINGS ${NO_CACHE}, ${second};
            SELECT 'entries', arraySort(groupArray((ifNull(schema, ''), number_of_rows)))
                FROM system.schema_inference_cache WHERE endsWith(source, '$(basename "${file}")');"
        done
        run "${queries}"
    done
}

# With type names `\x05` is the length of `UInt8`, which leaves 11 bytes of data; in the binary type encoding it is
# `UInt128`, which leaves 16 bytes for one row. With defaults every byte is a "use default" marker.
for format in RowBinaryWithNamesAndTypes RowBinaryWithNamesAndTypesAndDefaults; do
    make_files "decode_types_${format}" '\x01\x01x\x05UInt8\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b'
done
check decode_types "$(settings 0 0 1)" "$(settings 1 0 1)" "" RowBinaryWithNamesAndTypes RowBinaryWithNamesAndTypesAndDefaults

# A `JSON` value is a binary object, or a string with `input_format_binary_read_json_as_string = 1`.
${CLICKHOUSE_LOCAL} --query "SELECT '{\"a\":42}'::JSON FROM numbers(4) FORMAT RowBinary" > "${DATA_FILE}_rows"
${CLICKHOUSE_LOCAL} --query "SELECT 0::UInt8, '{\"a\":42}'::JSON FROM numbers(4) FORMAT RowBinary" > "${DATA_FILE}_rows_with_defaults"
printf '\x02{}' > "${DATA_FILE}_string_rows"
printf '\x00\x02{}' > "${DATA_FILE}_string_rows_with_defaults"
for encoding in binary string; do
    rows="${DATA_FILE}_rows"
    if [ "${encoding}" = string ]; then rows="${DATA_FILE}_string_rows"; fi
    make_files "json_${encoding}_RowBinary" '' "${rows}"
    make_files "json_${encoding}_RowBinaryWithNames" '\x01\x01j' "${rows}"
    make_files "json_${encoding}_RowBinaryWithNamesAndTypes" '\x01\x01j\x04JSON' "${rows}"
    make_files "json_${encoding}_RowBinaryWithDefaults" '' "${rows}_with_defaults"
    make_files "json_${encoding}_RowBinaryWithNamesAndTypesAndDefaults" '\x01\x01j\x04JSON' "${rows}_with_defaults"
    check "json_${encoding}" "$(settings 0 0 1)" "$(settings 0 1 1)" ", 'j JSON'" \
        RowBinary RowBinaryWithNames RowBinaryWithNamesAndTypes RowBinaryWithDefaults RowBinaryWithNamesAndTypesAndDefaults
done

# The header says `UInt8`, the read asks for `UInt16`: only `input_format_with_types_use_header = 1` rejects it.
for format in RowBinaryWithNamesAndTypes RowBinaryWithNamesAndTypesAndDefaults; do
    make_files "with_types_use_header_${format}" '\x01\x01x\x05UInt8\x01\x02\x03\x04'
done
check with_types_use_header "$(settings 0 0 0)" "$(settings 0 0 1)" ", 'x UInt16'" \
    RowBinaryWithNamesAndTypes RowBinaryWithNamesAndTypesAndDefaults

echo "-- the count is read from the cache"
make_files hits '\x01\x01x\x05UInt8\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b'
make_files hits_json '' "${DATA_FILE}_rows"
run "
SELECT count() FROM file('${DATA_FILE}_hits_a_first', 'RowBinaryWithNamesAndTypes') SETTINGS ${CACHE}, $(settings 0 0 1) FORMAT Null;
CREATE TEMPORARY TABLE hits AS SELECT sum(value) AS value FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits';
SELECT count() FROM file('${DATA_FILE}_hits_a_first', 'RowBinaryWithNamesAndTypes') SETTINGS ${CACHE}, $(settings 0 0 1) FORMAT Null;
SELECT (SELECT sum(value) FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits') - (SELECT value FROM hits) > 0;
SELECT count() FROM file('${DATA_FILE}_hits_json_a_first', 'RowBinary', 'j JSON') SETTINGS ${CACHE}, $(settings 0 0 1) FORMAT Null;
CREATE TEMPORARY TABLE hits_json AS SELECT sum(value) AS value FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits';
SELECT count() FROM file('${DATA_FILE}_hits_json_a_first', 'RowBinary', 'j JSON') SETTINGS ${CACHE}, $(settings 0 0 1) FORMAT Null;
SELECT (SELECT sum(value) FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits') - (SELECT value FROM hits_json) > 0;"
