#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

OBJECT_FILE="${CLICKHOUSE_TMP}/04132_parquet_variant_writer_contracts_object.parquet"
JSON_FILE="${CLICKHOUSE_TMP}/04132_parquet_variant_writer_contracts_json.parquet"
UNSUPPORTED_FILE="${CLICKHOUSE_TMP}/04132_parquet_variant_writer_contracts_unsupported.parquet"

rm -f "$OBJECT_FILE" "$JSON_FILE" "$UNSUPPORTED_FILE"

$CLICKHOUSE_LOCAL -q "
    SET use_variant_as_common_type = 1;
    SET output_format_parquet_use_custom_encoder = 1;
    SET input_format_parquet_use_native_reader_v3 = 1;

    CREATE TABLE src (d Dynamic) ENGINE = Memory;
    INSERT INTO src
    SELECT CAST(
        CAST((number, toDateTime64('2024-01-02 03:04:05.123456', 6, 'UTC')), 'Tuple(a UInt64, ts DateTime64(6, \\'UTC\\'))'),
        'Dynamic')
    FROM numbers(1);

    SELECT *
    FROM src
    INTO OUTFILE '$OBJECT_FILE'
    FORMAT Parquet;"

python3 - <<PY
import pyarrow.parquet as pq

row = pq.read_table("$OBJECT_FILE").to_pylist()[0]["d"]
print(f"object_root_value_is_null={row['value'] is None}")
print(f"object_a_value_is_null={row['typed_value']['a']['value'] is None}")
print(f"object_a_typed_value={row['typed_value']['a']['typed_value']}")
print(f"object_ts_value_is_null={row['typed_value']['ts']['value'] is None}")
print(f"object_ts_typed_value={row['typed_value']['ts']['typed_value'].isoformat()}")
PY

json_out=$($CLICKHOUSE_LOCAL -q "
    SET output_format_parquet_use_custom_encoder = 1;
    SET input_format_parquet_use_native_reader_v3 = 1;

    CREATE TABLE src (j JSON(max_dynamic_paths=1)) ENGINE = Memory;
    INSERT INTO src SELECT CAST('{\"a\":18446744073709551615}', 'JSON(max_dynamic_paths=1)');

    SELECT *
    FROM src
    INTO OUTFILE '$JSON_FILE'
    FORMAT Parquet
    SETTINGS output_format_parquet_json_as_variant = 1;" 2>&1) && json_status=0 || json_status=$?

# The widest variant integer is `INT64`: a `UInt64` above its range is rejected, not written as another type.
if [[ $json_status -ne 0 ]] && grep -q 'the widest variant integer is a signed 64-bit integer' <<< "$json_out"; then
    echo "json_uint64_out_of_range_rejected=1"
else
    echo "json_uint64_out_of_range_rejected=0"
    echo "$json_out"
fi

unsupported_out=$($CLICKHOUSE_LOCAL -q "
    SET allow_experimental_dynamic_type = 1;
    SET engine_file_truncate_on_insert = 1;
    SET output_format_parquet_use_custom_encoder = 1;
    SET input_format_parquet_use_native_reader_v3 = 1;

    SELECT CAST([CAST(toDecimal256(1, 0), 'Dynamic')], 'Dynamic') AS d
    INTO OUTFILE '$UNSUPPORTED_FILE'
    FORMAT Parquet;" 2>&1) && unsupported_status=0 || unsupported_status=$?

if [[ $unsupported_status -ne 0 ]] && grep -q 'NOT_IMPLEMENTED' <<< "$unsupported_out" && [[ ! -s "$UNSUPPORTED_FILE" ]]; then
    echo "unsupported_nested_scalar_rejected=1"
else
    echo "unsupported_nested_scalar_rejected=0"
    echo "$unsupported_out"
    exit 1
fi
