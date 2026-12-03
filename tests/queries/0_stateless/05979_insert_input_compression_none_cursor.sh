#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# `COMPRESSION 'none'` and `COMPRESSION 'auto'` on stdin without a file name do not decompress.
# They must read stdin like an `INSERT` without the clause.
# Two `INSERT ... input()` statements read two datasets from one stdin.
# The `Values` reader stops at `;`, so the second statement must start after the first dataset.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.values"
TABLE="test_input_compression_none_cursor"

printf '(1);(2);' > "${DATA_FILE}"

INSERTS="INSERT INTO ${TABLE} CLAUSE SELECT * FROM input('x UInt8') SETTINGS input_format = 'Values';
INSERT INTO ${TABLE} CLAUSE SELECT * FROM input('x UInt8') SETTINGS input_format = 'Values';"

for clause in "" "COMPRESSION 'none'" "COMPRESSION 'auto'"
do
    queries="${INSERTS//CLAUSE/${clause}}"

    echo "local, ${clause:-no clause}"
    ${CLICKHOUSE_LOCAL} --query "
CREATE TABLE ${TABLE} (x UInt8) ENGINE = Memory;
${queries}
SELECT arraySort(groupArray(x)) FROM ${TABLE}
" < "${DATA_FILE}"

    echo "client, ${clause:-no clause}"
    ${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (x UInt8) ENGINE = Memory"
    ${CLICKHOUSE_CLIENT} --multiquery --query "${queries}" < "${DATA_FILE}"
    ${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(x)) FROM ${TABLE}"
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
done

rm -f "${DATA_FILE}"
