#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.
# A `String` value that is not valid UTF-8 is written into a `Parquet` `VARIANT` as a binary, not as a string:
# `VARIANT` strings must be UTF-8, and external readers reject them otherwise.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

MIXED="${CLICKHOUSE_TEST_UNIQUE_NAME}_mixed.parquet"
ALL="${CLICKHOUSE_TEST_UNIQUE_NAME}_all.parquet"

$CLICKHOUSE_LOCAL -q "
SET output_format_parquet_use_custom_encoder = 1, output_format_parquet_string_as_string = 1;
INSERT INTO FUNCTION file('${CLICKHOUSE_TMP}/${MIXED}', Parquet)
    SELECT CAST(unhex('FF') AS Dynamic) AS v UNION ALL SELECT CAST(1 AS Dynamic) UNION ALL SELECT CAST(2 AS Dynamic);
INSERT INTO FUNCTION file('${CLICKHOUSE_TMP}/${ALL}', Parquet) SELECT CAST(unhex('FF') AS Dynamic) AS v FROM numbers(3);

SELECT 'residual';
SELECT hex(toString(v)), dynamicType(v) FROM file('${CLICKHOUSE_TMP}/${MIXED}', Parquet) ORDER BY toString(v);
-- A binary primitive with a 4-byte length, and no short string \`05FF\`.
SELECT position(line, unhex('3C01000000FF')) > 0, position(line, unhex('05FF')) > 0 FROM file('${CLICKHOUSE_TMP}/${MIXED}', RawBLOB, 'line String');

SELECT 'not shredded';
SELECT hex(toString(v)), dynamicType(v) FROM file('${CLICKHOUSE_TMP}/${ALL}', Parquet);
SELECT arrayMap(c -> c.path, columns) FROM file('${CLICKHOUSE_TMP}/${ALL}', ParquetMetadata);
SELECT position(line, unhex('3C01000000FF')) > 0, position(line, unhex('05FF')) > 0 FROM file('${CLICKHOUSE_TMP}/${ALL}', RawBLOB, 'line String');
"

rm -f "${CLICKHOUSE_TMP}/${MIXED}" "${CLICKHOUSE_TMP}/${ALL}"
