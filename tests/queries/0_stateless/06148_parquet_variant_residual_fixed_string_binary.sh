#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.

# With `output_format_parquet_string_as_string = 0`, a residual `FixedString` value of a `Parquet` `VARIANT`
# is written as the `binary` primitive, like a `String` one: it may hold bytes that are not valid UTF-8.
# With `output_format_parquet_string_as_string = 1`, a value that is not valid UTF-8 is still written as `binary`,
# because `VARIANT` strings must be UTF-8.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

for string_as_string in 0 1; do
    $CLICKHOUSE_LOCAL -q "
        SET allow_experimental_dynamic_type = 1;
        SET output_format_parquet_use_custom_encoder = 1;
        SELECT arrayJoin([CAST(toInt64(1) AS Dynamic), CAST(toInt64(2) AS Dynamic), CAST(toFixedString(unhex('FF'), 1) AS Dynamic), CAST(unhex('FE') AS Dynamic)]) AS d
        FORMAT Parquet
        SETTINGS output_format_parquet_string_as_string = $string_as_string" > "$WORK_DIR/$string_as_string.parquet"

    echo "-- output_format_parquet_string_as_string = $string_as_string"
    # The header byte of the residual `value`: 0x3c is the `binary` primitive, 0x05 a one-byte short string.
    python3 - "$WORK_DIR/$string_as_string.parquet" <<'PY'
import sys
import pyarrow.parquet as pq

for row in pq.read_table(sys.argv[1]).to_pylist():
    value = row["d"]["value"]
    if value is not None:
        print(value.hex())
PY

    $CLICKHOUSE_LOCAL -q "
        SELECT dynamicType(d), hex(toString(d))
        FROM file('$WORK_DIR/$string_as_string.parquet', Parquet, 'd Dynamic')
        ORDER BY 2"
done
