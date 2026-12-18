#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.
# Values that the plain `Parquet` `VARIANT` encoder writes must also be written when they are shredded or
# go to the residual `value`: non-finite floats, maps with `FixedString` and `LowCardinality` keys, and an
# object member named `null`. A declared `String` path that is not valid UTF-8 stays in the residual as a binary.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_LOCAL -q "
SET output_format_parquet_use_custom_encoder = 1, input_format_parquet_use_native_reader_v3 = 1;

SELECT 'non-finite';
INSERT INTO FUNCTION file('${PREFIX}_nan.parquet', Parquet)
    SELECT CAST(toFloat64('nan') AS Dynamic) AS v
    UNION ALL SELECT CAST('a' AS Dynamic)
    UNION ALL SELECT CAST('b' AS Dynamic)
    UNION ALL SELECT CAST(toFloat64('-inf') AS Dynamic)
    UNION ALL SELECT CAST(toFloat32('inf') AS Dynamic);
SELECT v, dynamicType(v) FROM file('${PREFIX}_nan.parquet', Parquet, 'v Dynamic') ORDER BY toString(v);

SELECT 'map keys';
INSERT INTO FUNCTION file('${PREFIX}_fixed_key.parquet', Parquet) SELECT CAST(map(toFixedString('a', 1), toInt64(1)) AS Dynamic) AS v;
SELECT v FROM file('${PREFIX}_fixed_key.parquet', Parquet, 'v Dynamic');
INSERT INTO FUNCTION file('${PREFIX}_lc_key.parquet', Parquet) SELECT CAST(map(toLowCardinality('k'), toInt64(2)) AS Dynamic) AS v;
SELECT v FROM file('${PREFIX}_lc_key.parquet', Parquet, 'v Dynamic');

SELECT 'member named null';
INSERT INTO FUNCTION file('${PREFIX}_null_member.parquet', Parquet) SELECT CAST(CAST('{\"null\":1}' AS JSON) AS Dynamic) AS v;
SELECT v FROM file('${PREFIX}_null_member.parquet', Parquet, 'v Dynamic');
INSERT INTO FUNCTION file('${PREFIX}_null_member_json.parquet', Parquet)
    SELECT CAST('{\"null\":1,\"x\":2}' AS JSON) AS j FROM numbers(2)
    SETTINGS output_format_parquet_json_as_variant = 1;
SELECT j FROM file('${PREFIX}_null_member_json.parquet', Parquet, 'j JSON');
-- \`x\` is shredded, \`null\` is not.
SELECT arrayMap(c -> c.path, columns) FROM file('${PREFIX}_null_member_json.parquet', ParquetMetadata);
"

$CLICKHOUSE_LOCAL -q "
SET output_format_parquet_use_custom_encoder = 1, input_format_parquet_use_native_reader_v3 = 1;
SET output_format_parquet_json_as_variant = 1, output_format_parquet_string_as_string = 1;

SELECT 'declared path not valid UTF-8';
INSERT INTO FUNCTION file('${PREFIX}_declared_utf8.parquet', Parquet)
    SELECT CAST(concat('{\"a\":\"', unhex('FF'), '\"}') AS JSON(max_dynamic_paths = 0, a String)) AS j;
SELECT hex(j.a) FROM file('${PREFIX}_declared_utf8.parquet', Parquet, 'j JSON(a String)');
-- A binary primitive in the residual of \`a\`, and no short string \`05FF\` in \`typed_value\`.
SELECT position(line, unhex('3C01000000FF')) > 0, position(line, unhex('05FF')) > 0 FROM file('${PREFIX}_declared_utf8.parquet', RawBLOB, 'line String');

INSERT INTO FUNCTION file('${PREFIX}_declared_valid.parquet', Parquet)
    SELECT CAST('{\"a\":\"ok\"}' AS JSON(max_dynamic_paths = 0, a String)) AS j;
SELECT j.a FROM file('${PREFIX}_declared_valid.parquet', Parquet, 'j JSON(a String)');
"

rm -f "${PREFIX}"_*.parquet
