#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

# Only the `basic` oracle sorts unique keys and looks up the first value for each key.
q() { $CLICKHOUSE_CLIENT --send_logs_level=error --query "$1"; }
for table in truth candidate; do
    normalize=0
    [[ $table == truth ]] || normalize=1
    q "CREATE TABLE $table (id UInt64, m Map(String, Int64)) ENGINE=MergeTree ORDER BY id
       SETTINGS min_rows_for_wide_part=0, min_bytes_for_wide_part=0, replace_long_file_name_to_hash=1, serialization_info_version='with_types',
       map_normalize_keys=$normalize"
    q "INSERT INTO $table VALUES (1, {'b':1,'a':2}), (2, {'z':3,'b':4,'z':5,'a':6}), (3, {})"
done
dir=$(mktemp -d "$CLICKHOUSE_TMP/order-oracle.XXXXXXXX")
trap 'rm -f "$dir/truth.bin" "$dir/candidate.bin"; rmdir "$dir"' EXIT
q "WITH arraySort(arrayDistinct(mapKeys(m))) AS keys,
        mapFromArrays(keys, arrayMap(k -> m[k], keys)) AS expected
   SELECT id,expected,mapKeys(expected),mapValues(expected),m['z'] FROM truth ORDER BY id FORMAT RowBinary" > "$dir/truth.bin"
q "SELECT id,m,mapKeys(m),mapValues(m),m['z'] FROM candidate ORDER BY id FORMAT RowBinary" > "$dir/candidate.bin"
cmp "$dir/truth.bin" "$dir/candidate.bin"
q "DROP TABLE IF EXISTS truth, candidate"
