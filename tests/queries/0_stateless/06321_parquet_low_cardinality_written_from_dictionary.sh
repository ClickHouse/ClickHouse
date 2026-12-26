#!/usr/bin/env bash
# Tags: no-fasttest

# A `LowCardinality` column is written to Parquet from its dictionary, without making the full column.
# The file must be the same, byte for byte, as the file of the full column: the same pages, dictionary, statistics,
# page index and bloom filter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}" && mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

# All the files are written by one process, and compared afterwards.
names=()
queries=""

# compare <name> <type> <expression> <source> [<settings of the query>]
# Writes the expression as the type with every `LC(T)` replaced by `T`, and by `LowCardinality(T)`.
function compare()
{
    local name="$1"
    local type="$2"
    local expression="$3"
    local source="$4"
    local settings="${5:+, $5}"

    local full_type
    local low_cardinality_type
    full_type=$(sed -E 's/LC\(([^()]*(\([^()]*\))?[^()]*)\)/\1/g' <<< "$type")
    low_cardinality_type="${type//LC(/LowCardinality(}"

    local number=${#names[@]}
    names+=("$name")
    queries+="
        SELECT CAST(${expression} AS ${full_type}) AS x FROM ${source}
        INTO OUTFILE '${WORK_DIR}/${number}.full.parquet' TRUNCATE FORMAT Parquet
        SETTINGS allow_suspicious_low_cardinality_types = 1${settings};
        SELECT CAST(${expression} AS ${low_cardinality_type}) AS x FROM ${source}
        INTO OUTFILE '${WORK_DIR}/${number}.low_cardinality.parquet' TRUNCATE FORMAT Parquet
        SETTINGS allow_suspicious_low_cardinality_types = 1${settings};"
}

strings="concat('value_', toString(number % 100))"

compare "strings" "LC(String)" "$strings" "numbers(100000)"
compare "strings, one value" "LC(String)" "'value'" "numbers(100000)"
compare "strings, all distinct" "LC(String)" "toString(number)" "numbers(100000)"
compare "strings, empty and long" "LC(String)" "if(number % 3 = 0, '', repeat('x', number % 300))" "numbers(100000)"
compare "strings, small blocks" "LC(String)" "$strings" "numbers(100000)" "max_block_size = 1000"
compare "strings, small pages" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_data_page_size = 1000"
compare "strings, small batches" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_batch_size = 7, output_format_parquet_data_page_size = 100"
compare "strings, rows limit of a page" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_data_page_row_limit = 333"
compare "strings, small row groups" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_row_group_size = 3000"
compare "strings, data page v2" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_use_data_page_v2 = 1"
compare "strings, no bloom filter and page index" "LC(String)" "$strings" "numbers(100000)" \
    "output_format_parquet_write_bloom_filter = 0, output_format_parquet_write_page_index = 0"
compare "strings, dictionary too big" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_max_dictionary_size = 500"
compare "strings, dictionary too big later" "LC(String)" "toString(intDiv(number, 10))" "numbers(100000)" "output_format_parquet_max_dictionary_size = 20000"
compare "strings, no dictionary" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_max_dictionary_size = 0"
compare "strings, no parallel encoding" "LC(String)" "$strings" "numbers(100000)" "output_format_parquet_parallel_encoding = 0"

# The dictionary of the column has entries that the column does not use, and can be bigger than the column.
compare "strings, a half of the dictionary" "LC(String)" "x" "(SELECT toLowCardinality(${strings}) AS x, number FROM numbers(100000)) WHERE number % 100 < 50"
compare "strings, a small part of the column" "LC(String)" "x" "(SELECT toLowCardinality(toString(number)) AS x, number FROM numbers(100000)) WHERE number % 1000 = 0"

compare "nullable strings" "LC(Nullable(String))" "if(number % 3 = 0, NULL, ${strings})" "numbers(100000)"
compare "array of strings" "Array(LC(String))" "arrayMap(x -> toString(x % 10), range(number % 5))" "numbers(100000)"
compare "array of strings, small pages" "Array(LC(String))" "arrayMap(x -> toString(x % 10), range(number % 5))" "numbers(100000)" \
    "output_format_parquet_data_page_size = 1000"
compare "array of nullable strings" "Array(LC(Nullable(String)))" "arrayMap(x -> if(x % 3 = 0, NULL, toString(x % 10)), range(number % 5))" "numbers(100000)"
compare "map of strings" "Map(LC(String), LC(String))" "map(toString(number % 10), toString(number % 7), 'key', 'value')" "numbers(100000)"
compare "tuple of strings" "Tuple(a LC(String), b Array(LC(String)))" "(toString(number % 10), [toString(number % 7)])" "numbers(100000)"

compare "UInt8" "LC(UInt8)" "number % 7" "numbers(100000)"
compare "Int16" "LC(Int16)" "number % 1000 - 500" "numbers(100000)"
compare "Int64" "LC(Int64)" "number % 1000 - 500" "numbers(100000)"
compare "UInt64" "LC(UInt64)" "number % 1000 * 1000000000000" "numbers(100000)"
compare "Float32" "LC(Float32)" "(number % 13) / 4" "numbers(100000)"
compare "Float64" "LC(Float64)" "if(number % 17 = 0, nan, if(number % 19 = 0, -0., (number % 13) / 4))" "numbers(100000)"
compare "Float64, ALP" "LC(Float64)" "(number % 1300) / 100" "numbers(100000)" "output_format_parquet_use_alp_encoding = 1"
compare "Date" "LC(Date)" "toDate('2026-01-01') + number % 30" "numbers(100000)"
compare "Date32" "LC(Date32)" "toDate32('1926-01-01') + number % 30" "numbers(100000)"
compare "DateTime" "LC(DateTime('UTC'))" "toDateTime('2026-01-01 00:00:00', 'UTC') + number % 300" "numbers(100000)"
compare "FixedString" "LC(FixedString(4))" "toString(number % 50)" "numbers(100000)"
compare "FixedString as string" "LC(FixedString(4))" "toString(number % 50)" "numbers(100000)" "output_format_parquet_fixed_string_as_fixed_byte_array = 0"
compare "UUID" "LC(UUID)" "toUUID(concat('00000000-0000-0000-0000-0000000000', leftPad(toString(number % 90), 2, '0')))" "numbers(100000)"
compare "IPv4" "LC(IPv4)" "toIPv4(concat('127.0.0.', toString(number % 200)))" "numbers(100000)"
compare "IPv6" "LC(IPv6)" "toIPv6(concat('::', toString(number % 200)))" "numbers(100000)"
compare "UInt128" "LC(UInt128)" "number % 77" "numbers(100000)"
compare "Int256" "LC(Int256)" "number % 77 - 30" "numbers(100000)"
compare "Int256 as bytes" "LC(Int256)" "number % 77 - 30" "numbers(100000)" "output_format_parquet_wide_integer_as_decimal = 0"
compare "Bool" "LC(Bool)" "number % 3 = 0" "numbers(100000)"

# A file to check that the values are read back as they were written.
queries+="
    SELECT
        number AS n,
        toLowCardinality(${strings}) AS s,
        CAST(if(number % 3 = 0, NULL, toString(number % 10)) AS LowCardinality(Nullable(String))) AS ns,
        CAST(arrayMap(x -> toString(x % 10), range(number % 5)) AS Array(LowCardinality(String))) AS a
    FROM numbers(100000)
    INTO OUTFILE '${WORK_DIR}/values.parquet' TRUNCATE FORMAT Parquet;"

$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<< "$queries"

for number in "${!names[@]}"
do
    if [ -s "${WORK_DIR}/${number}.full.parquet" ] && cmp -s "${WORK_DIR}/${number}.full.parquet" "${WORK_DIR}/${number}.low_cardinality.parquet"
    then
        echo "${names[$number]}: the same"
    else
        echo "${names[$number]}: DIFFERENT"
    fi
done

$CLICKHOUSE_LOCAL --input-format Parquet --structure 'n UInt64, s String, ns Nullable(String), a Array(String)' --query "
    SELECT count(), uniqExact(s), min(s), max(s), countIf(ns IS NULL), uniqExact(ns), sum(length(a)), uniqExact(a),
        countIf(s != concat('value_', toString(n % 100))),
        countIf(ns IS NOT NULL AND ns != toString(n % 10)),
        countIf(a != arrayMap(x -> toString(x % 10), range(n % 5))),
        countIf(s = 'value_42')
    FROM table" < "${WORK_DIR}/values.parquet"
