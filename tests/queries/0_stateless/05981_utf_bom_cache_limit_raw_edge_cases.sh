#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_LOCAL="$CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1"
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --input_format_detect_utf_bom 1"

set -eo pipefail

TMP_TSV="${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv"
TMP_NOEXT="${CLICKHOUSE_TEST_UNIQUE_NAME}_noext"
TMP_BUDGET_DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}_budget"
mkdir -p "${TMP_BUDGET_DIR}"
trap 'rm -rf "${TMP_TSV}" "${TMP_NOEXT}" "${TMP_BUDGET_DIR}"' EXIT

python3 -c '
import os, sys
with open(sys.argv[1], "wb") as f:
    f.write(b"\xff\xfe" + "1\n2\n".encode("utf-16-le"))
os.utime(sys.argv[1], (1767225600, 1767225600))
' "${TMP_TSV}"

${CLICKHOUSE_LOCAL} -m -q "
SET input_format_tsv_detect_header = 0, use_cache_for_count_from_files = 1, schema_inference_use_cache_for_file = 1, schema_inference_make_columns_nullable = 1;
SELECT count() FROM file('${TMP_TSV}', TSV, 'x String') SETTINGS input_format_detect_utf_bom = 0;
SELECT count() FROM file('${TMP_TSV}', TSV, 'x String') SETTINGS input_format_detect_utf_bom = 1;
DESC file('${TMP_TSV}', TSV) SETTINGS input_format_detect_utf_bom = 0, input_format_tsv_detect_header = 0;
DESC file('${TMP_TSV}', TSV) SETTINGS input_format_detect_utf_bom = 1, input_format_tsv_detect_header = 0;
DESC file('${TMP_TSV}', TSV) SETTINGS input_format_utf_replace_invalid_sequences = 0, input_format_tsv_detect_header = 0 FORMAT Null;
SELECT count() >= 1 FROM system.schema_inference_cache WHERE additional_format_info LIKE '%detect_utf_bom=true%';
SELECT count() >= 1 FROM system.schema_inference_cache WHERE additional_format_info LIKE '%utf_replace_invalid_sequences=false%';
" | cut -f1,2

${CLICKHOUSE_CLIENT} -m <<'SQL' | cut -f1,2
DESC format('CSV', '1\nhello\n') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 2, input_format_csv_detect_header = 0, schema_inference_make_columns_nullable = 1;
DESC format('TSV', '1\nhello\n') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 2, input_format_tsv_detect_header = 0, schema_inference_make_columns_nullable = 1;
DESC format('CSV', '1\nhello\n') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 2, input_format_csv_detect_header = 0, input_format_detect_utf_bom = 0, schema_inference_make_columns_nullable = 1;
DESC format('CSV', '\xFF\xFE\x31\0\x0A\0h\0e\0l\0l\0o\0\x0A\0') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 6, input_format_csv_detect_header = 0, schema_inference_make_columns_nullable = 1;
SELECT hex(x) FROM format('Raw', 'x String', '\xFF\xFE\x41\0\x0A\0') SETTINGS input_format_tsv_detect_header = 0;
SELECT hex(x) FROM format('RawWithNames', '\xFF\xFE\x78\0\x0A\0\x41\0\x0A\0');
SELECT hex(x) FROM format('RawWithNamesAndTypes', '\xFF\xFE\x78\0\x0A\0\x53\0\x74\0\x72\0\x69\0\x6E\0\x67\0\x0A\0\x41\0\x0A\0');
SELECT hex(x) FROM format('RawBLOB', 'x String', '\xFF\xFE\x41\0\x0A\0');
SELECT hex(x) FROM format('TSV', 'x String', '\0') SETTINGS input_format_tsv_detect_header = 0;
SQL

printf '{"x":null}\n' > "${TMP_BUDGET_DIR}/01_a.jsonl"
printf '{"x":1}\n' > "${TMP_BUDGET_DIR}/02_b.jsonl"

for limit in 10 11; do
    if ${CLICKHOUSE_LOCAL} -q "
        DESC file('${TMP_BUDGET_DIR}/{01_a,02_b}.jsonl', JSONEachRow)
        SETTINGS input_format_max_bytes_to_read_for_schema_inference = ${limit},
                 input_format_json_infer_incomplete_types_as_strings = 0,
                 schema_inference_use_cache_for_file = 0,
                 schema_inference_mode = 'default',
                 schema_inference_make_columns_nullable = 1
    " >/dev/null 2>&1; then
        echo "unexpected_success_${limit}"
    else
        echo "failed_as_expected_${limit}"
    fi
done

${CLICKHOUSE_LOCAL} -q "
    DESC file('${TMP_BUDGET_DIR}/{01_a,02_b}.jsonl', JSONEachRow)
    SETTINGS input_format_max_bytes_to_read_for_schema_inference = 20,
             input_format_json_infer_incomplete_types_as_strings = 0,
             schema_inference_use_cache_for_file = 0,
             schema_inference_mode = 'default',
             schema_inference_make_columns_nullable = 1
" | cut -f1,2

python3 -c '
import sys
with open(sys.argv[1], "wb") as f:
    f.write(b"\xfe\xff" + "1,2\n3,4\n".encode("utf-16-be"))
' "${TMP_NOEXT}"

${CLICKHOUSE_CLIENT} -m <<'SQL' | cut -f1,2
DESC format(unhex('FFFE31002C0032000A0033002C0034000A00')) SETTINGS schema_inference_make_columns_nullable = 1;
DESC format(unhex('0000FEFF0000003100000009000000320000000A0000003300000009000000340000000A')) SETTINGS schema_inference_make_columns_nullable = 1;
SQL

${CLICKHOUSE_LOCAL} -q "DESC file('${TMP_NOEXT}') SETTINGS schema_inference_use_cache_for_file = 0, schema_inference_make_columns_nullable = 1" | cut -f1,2

if ${CLICKHOUSE_CLIENT} -q "DESC format(unhex('FFFE310000003200'))" >/dev/null 2>&1; then
    echo "unexpected_nul_success"
else
    echo "nul_rejected_as_expected"
fi
