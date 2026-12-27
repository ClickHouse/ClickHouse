#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the S3 storage of the test environment.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

S3DB="s3db_${CLICKHOUSE_DATABASE}"
PREFIX="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
ATTACKER="attacker_${CLICKHOUSE_TEST_UNIQUE_NAME}"
READER="reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"
COLUMN_READER="column_reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"
DESCRIBER="describer_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "
DROP DATABASE IF EXISTS ${S3DB};
DROP USER IF EXISTS ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
INSERT INTO FUNCTION s3('${PREFIX}/secret.Values', 'test', 'testtest', 'CSV', 's String') SELECT 'CANARY_SECRET' SETTINGS s3_truncate_on_insert = 1;
INSERT INTO FUNCTION s3('${PREFIX}/ok.csv', 'test', 'testtest', 'CSV', 's String') SELECT 'CANARY_OK' SETTINGS s3_truncate_on_insert = 1;
CREATE DATABASE ${S3DB} ENGINE = S3('${PREFIX}/', 'test', 'testtest');
CREATE USER ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER} IDENTIFIED WITH no_password;
GRANT READ, WRITE ON S3 TO ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
GRANT CREATE TEMPORARY TABLE ON *.* TO ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
GRANT SELECT ON ${S3DB}.* TO ${READER};
GRANT SELECT(c1) ON ${S3DB}.\`ok.csv\` TO ${COLUMN_READER};
GRANT SHOW COLUMNS ON ${S3DB}.* TO ${DESCRIBER};
"

# Prints the error of a query of the user without a grant, and how many lines of the output quote the secret object.
probe() {
    local OUT
    OUT=$(${CLICKHOUSE_CLIENT} --user "${ATTACKER}" -q "$2" 2>&1)
    echo "$1: $(echo "${OUT}" | grep -o -m1 -e 'ACCESS_DENIED' -e 'CANNOT_EXTRACT_TABLE_STRUCTURE' -e 'UNKNOWN_TABLE'), secret: $(echo "${OUT}" | grep -c 'CANARY_SECRET')"
}

echo '--- without a grant on the table: denied before any request, whatever the object holds'
probe 'content not in the format of the name' "SELECT * FROM ${S3DB}.\`secret.Values\`"
probe 'content in the format of the name' "SELECT * FROM ${S3DB}.\`ok.csv\`"
probe 'missing object' "SELECT * FROM ${S3DB}.\`missing.csv\`"
probe 'glob' "SELECT * FROM ${S3DB}.\`*\`"
probe 'INSERT' "INSERT INTO ${S3DB}.\`secret.Values\` VALUES ('x')"
probe 'TRUNCATE' "TRUNCATE TABLE ${S3DB}.\`secret.Values\`"
probe 'DESCRIBE' "DESCRIBE TABLE ${S3DB}.\`secret.Values\`"

echo '--- a grant on the table, also on a single column or for DESCRIBE only, still resolves it'
${CLICKHOUSE_CLIENT} --user "${READER}" -q "SELECT * FROM ${S3DB}.\`ok.csv\`"
${CLICKHOUSE_CLIENT} --user "${COLUMN_READER}" -q "SELECT c1 FROM ${S3DB}.\`ok.csv\`"
${CLICKHOUSE_CLIENT} --user "${DESCRIBER}" -q "DESCRIBE TABLE ${S3DB}.\`ok.csv\`" | cut -f1

echo '--- requests to the storage: none for the user without a grant, some for the reader'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "
SELECT
    sumIf(ProfileEvents['S3HeadObject'] + ProfileEvents['S3GetObject'] + ProfileEvents['S3ListObjects'], user = '${ATTACKER}'),
    sumIf(ProfileEvents['S3HeadObject'] + ProfileEvents['S3GetObject'] + ProfileEvents['S3ListObjects'], user = '${READER}') > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND user IN ('${ATTACKER}', '${READER}')"

${CLICKHOUSE_CLIENT} -q "
DROP DATABASE ${S3DB};
DROP USER ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
"
