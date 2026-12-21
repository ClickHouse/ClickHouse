#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


set -e

# `clickhouse-local --file` feeds `input()` from the file, not from stdin.
# `COMPRESSION 'auto'` must detect the method from the name of that file.
# The stdin is not empty on purpose: the client rejects an `INSERT` with no stdin data before it reaches `input()`.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv.gz"
OUT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out.csv"

printf 'id,text\n1,a\n2,b\n' | gzip > "${DATA_FILE}"

for method in auto AUTO gzip
do
    rm -f "${OUT_FILE}"
    echo "COMPRESSION '${method}'"
    echo x | ${CLICKHOUSE_LOCAL} --file "${DATA_FILE}" --query "
INSERT INTO FUNCTION file('${OUT_FILE}', CSV, 'id UInt32, text String')
COMPRESSION '${method}'
SELECT * FROM input('id UInt32, text String') FORMAT CSVWithNames"
    cat "${OUT_FILE}"
done

rm -f "${DATA_FILE}" "${OUT_FILE}"
