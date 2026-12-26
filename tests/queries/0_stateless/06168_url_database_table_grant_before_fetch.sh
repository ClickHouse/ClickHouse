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

# The TO table of a materialized view is resolved by the identity of the INSERT check on it: the definer of
# a SQL SECURITY DEFINER view, and nobody for NONE and for a view without SQL SECURITY.
FILES="files_${CLICKHOUSE_DATABASE}"
DEFINER="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
NO_GRANT_DEFINER="no_grant_definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
INSERTER="inserter_${CLICKHOUSE_TEST_UNIQUE_NAME}"
FILE_INSERTER="file_inserter_${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
for M in definer none empty; do
    printf 'seed\n' > "${CLICKHOUSE_USER_FILES_UNIQUE}/${M}.csv"
    chmod 666 "${CLICKHOUSE_USER_FILES_UNIQUE}/${M}.csv"
done
target() { echo "${FILES}.\`${CLICKHOUSE_USER_FILES_UNIQUE}/$1.csv\`"; }

${CLICKHOUSE_CLIENT} -q "
DROP DATABASE IF EXISTS ${FILES};
DROP USER IF EXISTS ${DEFINER}, ${NO_GRANT_DEFINER}, ${INSERTER}, ${FILE_INSERTER};
CREATE DATABASE ${FILES} ENGINE = URL('file://');
CREATE USER ${DEFINER}, ${NO_GRANT_DEFINER}, ${INSERTER}, ${FILE_INSERTER} IDENTIFIED WITH no_password;
GRANT READ, WRITE ON FILE TO ${DEFINER}, ${FILE_INSERTER};
GRANT READ, WRITE ON URL TO ${NO_GRANT_DEFINER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${DEFINER}, ${NO_GRANT_DEFINER};
GRANT SELECT, INSERT ON ${FILES}.* TO ${DEFINER};
"
for M in definer none empty no_grant; do
    ${CLICKHOUSE_CLIENT} -q "CREATE TABLE src_${M} (x UInt8) ENGINE = MergeTree ORDER BY x"
    ${CLICKHOUSE_CLIENT} -q "GRANT INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.src_${M} TO ${INSERTER}, ${FILE_INSERTER}"
done
${CLICKHOUSE_CLIENT} -q "
CREATE MATERIALIZED VIEW mv_definer TO $(target definer) DEFINER = ${DEFINER} SQL SECURITY DEFINER AS SELECT toString(x) AS c1 FROM src_definer;
CREATE MATERIALIZED VIEW mv_none TO $(target none) SQL SECURITY NONE AS SELECT toString(x) AS c1 FROM src_none;
CREATE MATERIALIZED VIEW mv_empty TO $(target empty) AS SELECT toString(x) AS c1 FROM src_empty;
CREATE MATERIALIZED VIEW mv_no_grant TO ${WEB}.\`$(table_name mv_no_grant Values)\` DEFINER = ${NO_GRANT_DEFINER} SQL SECURITY DEFINER AS SELECT toString(x) AS c1 FROM src_no_grant;
"

echo '--- the user inserting into the source of a materialized view needs no grant on its TO table'
${CLICKHOUSE_CLIENT} --user "${INSERTER}" -q "INSERT INTO src_definer VALUES (7)"
${CLICKHOUSE_CLIENT} --user "${INSERTER}" -q "INSERT INTO src_none VALUES (7)"
# Without SQL SECURITY the view writes with the context of the inserting user, so the write still needs the write source grant.
${CLICKHOUSE_CLIENT} --user "${FILE_INSERTER}" -q "INSERT INTO src_empty VALUES (7)"
for M in definer none empty; do
    echo "${M}: $(tr '\n' ' ' < "${CLICKHOUSE_USER_FILES_UNIQUE}/${M}.csv")"
done

echo '--- a definer without a grant on the TO table is refused before any request'
# The requests are counted on the INSERT itself, not on the provider: a concurrent query that reads the
# metadata of the view (e.g. `system.completions` in another test) resolves its TO table too. A synchronous
# INSERT pushes to the view in its own query, an asynchronous one in a flush.
OUT=$(${CLICKHOUSE_CLIENT} --user "${INSERTER}" --query_id "${CLICKHOUSE_DATABASE}_no_grant" --async_insert 0 -q "INSERT INTO src_no_grant VALUES (7)" 2>&1)
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
REQUESTS=$(${CLICKHOUSE_CLIENT} -q "
SELECT ProfileEvents['ReadWriteBufferFromHTTPRequestsSent'] FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${CLICKHOUSE_DATABASE}_no_grant' AND type != 'QueryStart'")
echo "denied as the definer: $(echo "${OUT}" | grep -q "${NO_GRANT_DEFINER}: Not enough privileges" && echo yes || echo no), requests: ${REQUESTS}"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE mv_definer SYNC;
DROP TABLE mv_none SYNC;
DROP TABLE mv_empty SYNC;
DROP TABLE mv_no_grant SYNC;
DROP DATABASE ${FILES};
DROP DATABASE ${WEB};
DROP TABLE src_definer, src_none, src_empty, src_no_grant, secrets;
DROP USER ${PROVIDER}, ${ATTACKER}, ${READER}, ${COLUMN_READER}, ${DESCRIBER}, ${DEFINER}, ${NO_GRANT_DEFINER}, ${INSERTER}, ${FILE_INSERTER};
"
rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
