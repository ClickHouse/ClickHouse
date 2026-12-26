#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# `clickhouse-local --file` is the data source of `input`, so an empty stdin must not make the INSERT fail.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv"
printf '1\n2\n' > "${DATA_FILE}"

OUT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_out.csv"

echo "input, FORMAT CSV"
${CLICKHOUSE_LOCAL} --file "${DATA_FILE}" --query "INSERT INTO FUNCTION file('${OUT_FILE}', CSV, 'x UInt8') SELECT * FROM input('x UInt8') FORMAT CSV" < /dev/null
cat "${OUT_FILE}"

echo "input, --input-format CSV"
${CLICKHOUSE_LOCAL} --file "${DATA_FILE}" --input-format CSV --query "
    CREATE TABLE t (x UInt8) ENGINE = Memory;
    INSERT INTO t SELECT * FROM input('x UInt8');
    SELECT * FROM t ORDER BY x
" < /dev/null

echo "input, --file -"
${CLICKHOUSE_LOCAL} --file - --structure 'x UInt8' --input-format CSV --query "
    CREATE TABLE t (x UInt8) ENGINE = Memory;
    INSERT INTO t SELECT * FROM input('x UInt8')
" < /dev/null 2>&1 | grep -q 'NO_DATA_TO_INSERT' && echo 'NO_DATA_TO_INSERT'

echo "no input"
${CLICKHOUSE_LOCAL} --file "${DATA_FILE}" --query "
    CREATE TABLE t (x UInt8) ENGINE = Memory;
    INSERT INTO t FORMAT CSV
" < /dev/null 2>&1 | grep -q 'NO_DATA_TO_INSERT' && echo 'NO_DATA_TO_INSERT'

rm -f "${DATA_FILE}" "${OUT_FILE}"
