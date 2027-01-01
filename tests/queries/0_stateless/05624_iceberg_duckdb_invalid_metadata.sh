#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg (Avro) is not in fast test

# Invalid metadata that has to be refused with an error.
# The tables and the expected results come from the DuckDB Iceberg extension tests,
# see `data_iceberg/duckdb/README.md`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table locations are relative (`data/persistent/<table>`), so the queries run from the directory containing `data`.
cd "$CUR_DIR/data_iceberg/duckdb" || exit 1

DECIMALS='data/persistent/invalid_decimal_type'
INVALID_SPEC='data/persistent/manifest_list_invalid_spec_id'

$CLICKHOUSE_LOCAL -q "
SELECT * FROM icebergLocal('data/persistent/format_version_4'); -- { serverError NOT_IMPLEMENTED }
SELECT * FROM icebergLocal('data/persistent/missing_schema_id'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM icebergLocal('data/persistent/invalid_format_version'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }
SELECT * FROM icebergLocal('data/persistent/missing_location'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }
SELECT * FROM icebergLocal('data/persistent/missing_last_updated_ms'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }
SELECT * FROM icebergLocal('data/persistent/missing_spec_id'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }

-- A v1 table whose manifest list references a v2 manifest of the table partition_float.
SELECT * FROM icebergLocal('data/persistent/manifest_newer_than_table'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }

SELECT * FROM icebergLocal('$DECIMALS', SETTINGS iceberg_metadata_file_path = 'metadata/decimal_missing_scale.metadata.json'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM icebergLocal('$DECIMALS', SETTINGS iceberg_metadata_file_path = 'metadata/decimal_not_numeric.metadata.json'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM icebergLocal('$DECIMALS', SETTINGS iceberg_metadata_file_path = 'metadata/decimal_too_wide.metadata.json'); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM icebergLocal('$DECIMALS', SETTINGS iceberg_metadata_file_path = 'metadata/decimal_zero_precision.metadata.json'); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM icebergLocal('$DECIMALS', SETTINGS iceberg_metadata_file_path = 'metadata/decimal_scale_exceeds_precision.metadata.json'); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- The manifest list references a partition spec id (999 or -1) absent from the table metadata.
SELECT * FROM icebergLocal('$INVALID_SPEC', SETTINGS iceberg_metadata_file_path = 'metadata/spec_id_999.metadata.json'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }
SELECT * FROM icebergLocal('$INVALID_SPEC', SETTINGS iceberg_metadata_file_path = 'metadata/spec_id_negative.metadata.json'); -- { serverError ICEBERG_SPECIFICATION_VIOLATION }
" 2>&1
