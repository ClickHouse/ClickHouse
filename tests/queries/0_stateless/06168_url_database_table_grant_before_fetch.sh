#!/usr/bin/env bash

# A table of a URL database is resolved by fetching the URL with the credentials of the database, so the
# fetch requires a grant on the table: the SELECT check of the analyzer runs only on the resolved table, and
# an error of the schema inference quotes the fetched data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WEB="web_${CLICKHOUSE_DATABASE}"
PROVIDER="provider_${CLICKHOUSE_TEST_UNIQUE_NAME}"
ATTACKER="attacker_${CLICKHOUSE_TEST_UNIQUE_NAME}"
READER="reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"
COLUMN_READER="column_reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"
DESCRIBER="describer_${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The name of a table that asks the provider for the protected row in the given format, tagged for query_log.
table_name() { echo "?query=SELECT%20secret%20AS%20$1%20FROM%20${CLICKHOUSE_DATABASE}.secrets%20FORMAT%20$2&database=${CLICKHOUSE_DATABASE}"; }

${CLICKHOUSE_CLIENT} -q "
DROP DATABASE IF EXISTS ${WEB};
DROP USER IF EXISTS ${PROVIDER}, ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
CREATE TABLE secrets (secret String) ENGINE = Memory;
INSERT INTO secrets VALUES ('CANARY_ROW');
CREATE USER ${PROVIDER} IDENTIFIED WITH plaintext_password BY 'provider_pw';
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.secrets TO ${PROVIDER};
CREATE DATABASE ${WEB} ENGINE = URL('http://${PROVIDER}:provider_pw@${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/x.Values');
CREATE USER ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER} IDENTIFIED WITH no_password;
GRANT READ ON URL TO ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
GRANT SELECT ON ${WEB}.* TO ${READER};
GRANT SELECT(c1) ON ${WEB}.\`$(table_name column_reader Values)\` TO ${COLUMN_READER};
GRANT SHOW COLUMNS ON ${WEB}.* TO ${DESCRIBER};
"

echo '--- without a grant on the table: denied before the fetch, whatever the URL returns'
for FORMAT in Values CSV JSONEachRow; do
    OUT=$(${CLICKHOUSE_CLIENT} --user "${ATTACKER}" -q "SELECT * FROM ${WEB}.\`$(table_name attacker ${FORMAT})\`" 2>&1)
    echo "${FORMAT}: $(echo "${OUT}" | grep -o -m1 -e 'ACCESS_DENIED' -e 'CANNOT_EXTRACT_TABLE_STRUCTURE'), canary: $(echo "${OUT}" | grep -c 'CANARY_ROW')"
done
OUT=$(${CLICKHOUSE_CLIENT} --user "${ATTACKER}" -q "DESCRIBE TABLE ${WEB}.\`$(table_name attacker CSV)\`" 2>&1)
echo "DESCRIBE: $(echo "${OUT}" | grep -o -m1 -e 'ACCESS_DENIED' -e 'CANNOT_EXTRACT_TABLE_STRUCTURE'), canary: $(echo "${OUT}" | grep -c 'CANARY_ROW')"

echo '--- a grant on the table, also on a single column or for DESCRIBE only, still resolves it'
${CLICKHOUSE_CLIENT} --user "${READER}" -q "SELECT * FROM ${WEB}.\`$(table_name reader Values)\`"
${CLICKHOUSE_CLIENT} --user "${COLUMN_READER}" -q "SELECT c1 FROM ${WEB}.\`$(table_name column_reader Values)\`"
${CLICKHOUSE_CLIENT} --user "${DESCRIBER}" -q "DESCRIBE TABLE ${WEB}.\`$(table_name describer Values)\`" | cut -f1

echo '--- the provider got no request for the user without a grant, and got one for the reader'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "
SELECT countIf(query LIKE '%AS attacker %'), countIf(query LIKE '%AS reader %') > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND user = '${PROVIDER}' AND query LIKE '%${CLICKHOUSE_DATABASE}.secrets%'"

${CLICKHOUSE_CLIENT} -q "
DROP DATABASE ${WEB};
DROP USER ${PROVIDER}, ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER};
"
