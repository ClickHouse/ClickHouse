#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.
# The flattened paths of a reconstructed shredded object skip their intermediate objects (`a.b.c` skips `a.b`):
# `SKIP` of an intermediate path and a declared intermediate path must still apply, as in `JSON` parsing.
# A declared path with an empty key (`a.`) is shredded under the key `a`, not as the literal key `a.`.
# With case-insensitive column matching, only the column name is case-insensitive, not the keys of the object.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_LOCAL -q "
SET output_format_parquet_use_custom_encoder = 1, output_format_parquet_json_as_variant = 1, input_format_parquet_use_native_reader_v3 = 1;

INSERT INTO FUNCTION file('${PREFIX}_nested.parquet', Parquet) SELECT '{\"a\":{\"b\":{\"c\":1},\"d\":2}}'::JSON AS j;

SELECT 'skip';
SELECT j FROM file('${PREFIX}_nested.parquet', Parquet, 'j JSON(SKIP \`a.b\`)');
SELECT '{\"a\":{\"b\":{\"c\":1},\"d\":2}}'::JSON(SKIP \`a.b\`);
SELECT j FROM file('${PREFIX}_nested.parquet', Parquet, 'j JSON(SKIP REGEXP \'^a\\\\.b\$\')');

SELECT 'declared';
SELECT materialize(j).\`a.b\`.c, j FROM file('${PREFIX}_nested.parquet', Parquet, 'j JSON(\`a.b\` Tuple(c Int64))');
SELECT CAST('{\"a\":{\"b\":{\"c\":1},\"d\":2}}' AS JSON(\`a.b\` Tuple(c Int64))).\`a.b\`.c;
SELECT j FROM file('${PREFIX}_nested.parquet', Parquet, 'j JSON(\`a.b\` String)');
SELECT CAST('{\"a\":{\"b\":{\"c\":1},\"d\":2}}' AS JSON(\`a.b\` String));

SELECT 'empty key';
INSERT INTO FUNCTION file('${PREFIX}_empty.parquet', Parquet)
    SELECT CAST('{\"a\":{\"\":7},\"x\":1}' AS JSON(max_dynamic_paths=0, \`a.\` Int64, x Int64)) AS j;
SELECT j.\`a.\`, materialize(j).\`a.\`, j FROM file('${PREFIX}_empty.parquet', Parquet, 'j JSON(max_dynamic_paths=0, \`a.\` Int64, x Int64)');

SELECT 'case';
INSERT INTO FUNCTION file('${PREFIX}_residual.parquet', Parquet)
    SELECT CAST(s AS JSON) AS j FROM values('s String', ('{\"a\":1}'), ('{\"a\":2}'), ('{\"a\":{\"b\":3}}'));
SET input_format_parquet_case_insensitive_column_matching = 1;
SELECT J.\`a.b\` FROM file('${PREFIX}_residual.parquet', Parquet, 'J JSON(\`a.b\` Nullable(Int64))');
SELECT j.\`A.b\` FROM file('${PREFIX}_residual.parquet', Parquet, 'j JSON(\`A.b\` Nullable(Int64))');
"

rm -f "${PREFIX}"_*.parquet
