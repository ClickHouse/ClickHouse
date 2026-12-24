#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.
# With `output_format_parquet_enum_as_byte_array = 0` an enum member of a `Variant` is written as its integer value,
# and must be read back into the enum member.
# A declared `JSON` path of a column with a `DEFAULT` that is missing from the file gets the value of the default.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_LOCAL -q "
SET output_format_parquet_use_custom_encoder = 1, input_format_parquet_use_native_reader_v3 = 1;
SET output_format_parquet_enum_as_byte_array = 0;

SELECT 'enum';
INSERT INTO FUNCTION file('${PREFIX}_enum8.parquet', Parquet)
SELECT CAST(CAST(1 AS Enum8('a' = 1)) AS Variant(Enum8('a' = 1), Array(UInt8))) AS v
UNION ALL SELECT CAST([1, 2]::Array(UInt8) AS Variant(Enum8('a' = 1), Array(UInt8)));
SELECT v, variantType(v) FROM file('${PREFIX}_enum8.parquet', Parquet, 'v Variant(Enum8(\'a\' = 1), Array(UInt8))') ORDER BY toString(v);

INSERT INTO FUNCTION file('${PREFIX}_enum16.parquet', Parquet)
SELECT CAST(CAST(x AS Enum16('a' = 1, 'b' = 300)) AS Variant(Enum16('a' = 1, 'b' = 300), Array(UInt8))) AS v FROM values('x String', 'a', 'b');
SELECT v, variantType(v) FROM file('${PREFIX}_enum16.parquet', Parquet, 'v Variant(Enum16(\'a\' = 1, \'b\' = 300), Array(UInt8))') ORDER BY toString(v);
"

$CLICKHOUSE_LOCAL -q "
SET input_format_parquet_use_native_reader_v3 = 1;

SELECT 'default';
INSERT INTO FUNCTION file('${PREFIX}_json_default.parquet', Parquet) SELECT toUInt64(1) AS id;
CREATE TABLE json_default (id UInt64, j JSON(a Int64) DEFAULT '{\"a\":42}') ENGINE = File(Parquet, '${PREFIX}_json_default.parquet');
SELECT j.a FROM json_default;
SELECT materialize(j).a FROM json_default;
SELECT id FROM json_default WHERE j.a = 42;
"

rm -f "${PREFIX}"_*.parquet
