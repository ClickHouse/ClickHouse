#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.
# A directly projected nested `JSON` path must also find the values stored in the residual `value` of an
# intermediate shredded field: e.g. `a.b` when `a` is shredded as an integer and `{"b":3}` stays in its residual.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_LOCAL -q "
SET output_format_parquet_use_custom_encoder = 1, output_format_parquet_json_as_variant = 1, input_format_parquet_use_native_reader_v3 = 1;

INSERT INTO FUNCTION file('${PREFIX}_scalar.parquet', Parquet)
    SELECT CAST(s AS JSON) AS j FROM values('s String', ('{\"a\":1}'), ('{\"a\":2}'), ('{\"a\":{\"b\":3}}'));
SELECT 'scalar';
SELECT j.\`a.b\` FROM file('${PREFIX}_scalar.parquet', Parquet, 'j JSON(\`a.b\` Nullable(Int64))');
SELECT materialize(j).\`a.b\` FROM file('${PREFIX}_scalar.parquet', Parquet, 'j JSON(\`a.b\` Nullable(Int64))');

INSERT INTO FUNCTION file('${PREFIX}_deep.parquet', Parquet)
    SELECT CAST(s AS JSON) AS j FROM values('s String', ('{\"x\":{\"a\":1}}'), ('{\"x\":{\"a\":2}}'), ('{\"x\":{\"a\":{\"b\":{\"c\":5}}}}'));
SELECT 'deep';
SELECT j.\`x.a.b.c\` FROM file('${PREFIX}_deep.parquet', Parquet, 'j JSON(\`x.a.b.c\` Nullable(Int64))');

INSERT INTO FUNCTION file('${PREFIX}_array.parquet', Parquet)
    SELECT CAST(s AS JSON) AS j FROM values('s String', ('{\"a\":[1,2]}'), ('{\"a\":[3]}'), ('{\"a\":{\"b\":4}}'));
SELECT 'array';
SELECT j.\`a.b\` FROM file('${PREFIX}_array.parquet', Parquet, 'j JSON(\`a.b\` Nullable(Int64))');

INSERT INTO FUNCTION file('${PREFIX}_object.parquet', Parquet)
    SELECT CAST(s AS JSON) AS j FROM values('s String', ('{\"a\":{\"c\":1}}'), ('{\"a\":{\"c\":2}}'), ('{\"a\":{\"c\":3,\"b\":7}}'), ('{\"a\":\"str\"}'));
SELECT 'object';
SELECT j.\`a.b\`, j.\`a.c\` FROM file('${PREFIX}_object.parquet', Parquet, 'j JSON(\`a.b\` Nullable(Int64), \`a.c\` Nullable(Int64))');
"

rm -f "${PREFIX}"_*.parquet
