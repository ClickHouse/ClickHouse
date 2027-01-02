#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_cast_settings.nc

# A character variable read into a `JSON` column is parsed with the settings of the reader.
$CLICKHOUSE_LOCAL -q "SELECT '{\"a.b\":1}' AS j INTO OUTFILE '$FILE' TRUNCATE FORMAT NetCDF"

for escape in 0 1
do
    $CLICKHOUSE_LOCAL -q "SELECT toJSONString(j) FROM file('$FILE', NetCDF, 'j JSON') SETTINGS json_type_escape_dots_in_keys = $escape"
done

$CLICKHOUSE_LOCAL -q "SELECT '{\"a\":1,\"a\":2}' AS j INTO OUTFILE '$FILE' TRUNCATE FORMAT NetCDF"

$CLICKHOUSE_LOCAL -q "SELECT toJSONString(j) FROM file('$FILE', NetCDF, 'j JSON') SETTINGS type_json_skip_duplicated_paths = 1"
$CLICKHOUSE_LOCAL -q "SELECT toJSONString(j) FROM file('$FILE', NetCDF, 'j JSON') SETTINGS type_json_skip_duplicated_paths = 0" 2>&1 | grep -o -m1 'INCORRECT_DATA'

rm -f "$FILE"
