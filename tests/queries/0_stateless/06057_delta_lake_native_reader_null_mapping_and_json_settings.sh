#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The native reader of the transaction log of Delta Lake (`allow_experimental_delta_lake_native_metadata_reader`):
# - does not skip a data file with only NULL values of a column by a condition with a function that maps NULL
#   to a value (`ifNull`, `coalesce`);
# - reads the log regardless of the settings of the JSON format in the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_null_mapping"
rm -rf "$BASE"
mkdir -p "$BASE"
cp -r "$CUR_DIR/data_delta_lake/kernel_data/mixed-nulls" "$BASE/mixed-nulls"
cp -r "$CUR_DIR/data_delta_lake/kernel_golden/basic-decimal-table/delta" "$BASE/basic-decimal-table"

for native in 0 1
do
    echo "native reader: $native"
    for condition in "1" "ifNull(n, '') != 'absent'" "coalesce(n, 'x') = 'x'" "ifNull(n, '') = ''" "n IS NULL" "ifNull(toInt64OrNull(n), 0) + 1 = 1"
    do
        echo -n "$condition: "
        $CLICKHOUSE_CLIENT --allow_experimental_delta_lake_native_metadata_reader "$native" --delta_lake_enable_engine_predicate 1 \
            --query "SELECT count() FROM deltaLakeLocal('$BASE/mixed-nulls') WHERE $condition"
    done
    for setting in input_format_json_map_as_array_of_tuples input_format_force_null_for_omitted_fields
    do
        $CLICKHOUSE_CLIENT --allow_experimental_delta_lake_native_metadata_reader "$native" --"$setting" 1 \
            --query "SELECT '$setting', count() FROM deltaLakeLocal('$BASE/basic-decimal-table')"
    done
done

rm -rf "$BASE"
