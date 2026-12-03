#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_TSV="${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv"
trap 'rm -f "${TMP_TSV}"' EXIT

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
SELECT name, type FROM (DESC file('${TMP_TSV}', TSV) SETTINGS input_format_detect_utf_bom = 0, input_format_tsv_detect_header = 0);
SELECT name, type FROM (DESC file('${TMP_TSV}', TSV) SETTINGS input_format_detect_utf_bom = 1, input_format_tsv_detect_header = 0);
DESC file('${TMP_TSV}', TSV) SETTINGS input_format_utf_replace_invalid_sequences = 0, input_format_tsv_detect_header = 0 FORMAT Null;
SELECT count() >= 1 FROM system.schema_inference_cache WHERE additional_format_info LIKE '%detect_utf_bom=false%';
SELECT count() >= 1 FROM system.schema_inference_cache WHERE additional_format_info LIKE '%utf_replace_invalid_sequences=false%';
"

${CLICKHOUSE_CLIENT} -m <<'SQL'
SELECT name, type FROM (DESC format('CSV', '1\nhello\n') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 2, input_format_csv_detect_header = 0, schema_inference_make_columns_nullable = 1);
SELECT name, type FROM (DESC format('TSV', '1\nhello\n') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 2, input_format_tsv_detect_header = 0, schema_inference_make_columns_nullable = 1);
SELECT name, type FROM (DESC format('CSV', '1\nhello\n') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 2, input_format_csv_detect_header = 0, input_format_detect_utf_bom = 0, schema_inference_make_columns_nullable = 1);
SELECT name, type FROM (DESC format('CSV', '\xFF\xFE\x31\0\x0A\0h\0e\0l\0l\0o\0\x0A\0') SETTINGS input_format_max_bytes_to_read_for_schema_inference = 6, input_format_csv_detect_header = 0, schema_inference_make_columns_nullable = 1);
SELECT hex(x) FROM format('Raw', 'x String', '\xFF\xFE\x41\0\x0A\0') SETTINGS input_format_tsv_detect_header = 0;
SELECT hex(x) FROM format('RawWithNames', '\xFF\xFE\x78\0\x0A\0\x41\0\x0A\0');
SELECT hex(x) FROM format('RawWithNamesAndTypes', '\xFF\xFE\x78\0\x0A\0\x53\0\x74\0\x72\0\x69\0\x6E\0\x67\0\x0A\0\x41\0\x0A\0');
SELECT hex(x) FROM format('RawBLOB', 'x String', '\xFF\xFE\x41\0\x0A\0');
SELECT hex(x) FROM format('TSV', 'x String', '\0') SETTINGS input_format_tsv_detect_header = 0;
SQL
