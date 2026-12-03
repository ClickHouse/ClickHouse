#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# `COMPRESSION ''` means "detect the method", like for `FROM INFILE`. It must act as `COMPRESSION 'auto'`.
# With a file name that ends in `.gz`, the client decompresses stdin.
# Without such a file name, it reads stdin as it is.

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE="test_insert_compression_empty_string"

printf '1,A\n2,B\n' > "${PREFIX}.csv"
gzip -k -f "${PREFIX}.csv"
cp "${PREFIX}.csv" "${PREFIX}.data"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id UInt32, text String) ENGINE = Memory"

echo "client, stdin from a .gz file"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} COMPRESSION '' FORMAT CSV" < "${PREFIX}.csv.gz"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY id"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE}"

echo "client, stdin from a plain file"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} COMPRESSION '' FORMAT CSV" < "${PREFIX}.csv"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY id"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE}"

echo "client, stdin is a pipe"
cat "${PREFIX}.csv" | ${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} COMPRESSION '' FORMAT CSV"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY id"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE}"

echo "client, input, stdin from a .gz file"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} COMPRESSION '' SELECT * FROM input('id UInt32, text String') FORMAT CSV" < "${PREFIX}.csv.gz"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY id"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE}"

echo "client, stdin from a plain file with an unknown extension"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} COMPRESSION '' FORMAT CSV" < "${PREFIX}.data"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY id"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE}"

echo "http, plain inline data"
printf '3,C\n' | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=INSERT%20INTO%20${TABLE}%20COMPRESSION%20%27%27%20FORMAT%20CSV" --data-binary @-
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY id"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"

# `clickhouse-local` keeps no table after the query, so it writes the rows to a file.
OUT_FILE="${PREFIX}.out.csv"

echo "local, input, stdin from a .gz file"
rm -f "${OUT_FILE}"
${CLICKHOUSE_LOCAL} --query "
INSERT INTO FUNCTION file('${OUT_FILE}', CSV, 'id UInt32, text String')
COMPRESSION ''
SELECT * FROM input('id UInt32, text String') FORMAT CSV" < "${PREFIX}.csv.gz"
cat "${OUT_FILE}"

echo "local, input, --file with a .gz name"
rm -f "${OUT_FILE}"
echo x | ${CLICKHOUSE_LOCAL} --file "${PREFIX}.csv.gz" --query "
INSERT INTO FUNCTION file('${OUT_FILE}', CSV, 'id UInt32, text String')
COMPRESSION ''
SELECT * FROM input('id UInt32, text String') FORMAT CSV"
cat "${OUT_FILE}"

rm -f "${PREFIX}.csv" "${PREFIX}.csv.gz" "${PREFIX}.data" "${OUT_FILE}"
