#!/usr/bin/env bash

# In clickhouse-local, a table name written as a path to a file (it contains `.` or `/`) that does not
# exist is reported as a missing file with its resolved path, not as an unknown table identifier.
# https://github.com/ClickHouse/ClickHouse/issues/126441

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${DIR}"
cd "${DIR}" || exit 1
DIR_ABS=$(pwd -P)

printf '1\n2\n' > data.csv

echo '--- an existing file is read'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM 'data.csv' ORDER BY 1"

echo '--- a missing file with an extension'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM 'missing.json'" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM 'missing.json'" 2>&1 | grep -cF "File does not exist: ${DIR_ABS}/missing.json"

echo '--- a missing file in a subdirectory, in back quotes, and in a JOIN'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM 'sub/missing.csv'" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM \`missing.csv\`" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM 'data.csv' AS a JOIN 'missing.csv' AS b ON a.c1 = b.c1" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'

echo '--- a name that is not written as a path is still an unknown table'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM missing_table" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM 'missing'" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'

# With table namespaces, all the parts after the database are the name of the table,
# so the name of the file can be written with or without quotes.
echo '--- with table namespaces, both spellings of a qualified name'
DATABASE=$(${CLICKHOUSE_LOCAL} -q "SELECT currentDatabase()")
${CLICKHOUSE_LOCAL} -q "SELECT * FROM ${DATABASE}.ns.missing SETTINGS enable_table_namespaces = 1" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM ${DATABASE}.\`ns.missing\` SETTINGS enable_table_namespaces = 1" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM ${DATABASE}.ns.missing SETTINGS enable_table_namespaces = 1" 2>&1 | grep -cF "File does not exist: ${DIR_ABS}/ns.missing"
${CLICKHOUSE_LOCAL} -q "SELECT * FROM ${DATABASE}.\`ns.missing\` SETTINGS enable_table_namespaces = 1" 2>&1 | grep -cF "File does not exist: ${DIR_ABS}/ns.missing"

# The right argument of `IN` can be a table: written as a name, it is reported as the subquery over it is.
echo '--- the right argument of IN, as a name and as a subquery'
${CLICKHOUSE_LOCAL} -q "SELECT 1 IN \`data.csv\`, 3 IN \`data.csv\`"
${CLICKHOUSE_LOCAL} -q "SELECT 1 IN \`missing.csv\`" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE' -e 'UNKNOWN_IDENTIFIER'
${CLICKHOUSE_LOCAL} -q "SELECT 1 IN (SELECT * FROM 'missing.csv')" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE' -e 'UNKNOWN_IDENTIFIER'
${CLICKHOUSE_LOCAL} -q "SELECT 1 IN \`missing.csv\`" 2>&1 | grep -cF "File does not exist: ${DIR_ABS}/missing.csv"

echo '--- the right argument of IN that is not written as a path, and the left argument, are unknown identifiers'
${CLICKHOUSE_LOCAL} -q "SELECT 1 IN missing_table" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE' -e 'UNKNOWN_IDENTIFIER'
${CLICKHOUSE_LOCAL} -q "SELECT \`missing.csv\` IN (1, 2)" 2>&1 | grep -oF -e 'FILE_DOESNT_EXIST' -e 'UNKNOWN_TABLE' -e 'UNKNOWN_IDENTIFIER'

cd "${CUR_DIR}" || exit 1
rm -rf "${DIR}"
