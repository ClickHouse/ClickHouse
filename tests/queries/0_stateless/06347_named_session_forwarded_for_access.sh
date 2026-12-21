#!/usr/bin/env bash

# A named HTTP session (the `session_id` parameter, docs/en/interfaces/http.md) keeps one server-side
# context for all requests that carry the same identifier, so a temporary table created by one request
# is still there for the next one. Every request replaces the client address information of that
# context, including the address of the proxy in `X-Forwarded-For`, and the access rights of the
# session are recalculated for the addresses of the current request. Reusing the session from behind
# another proxy therefore keeps the temporary tables of the session, and it keeps the grants of the
# user exactly as they were: the recalculation neither narrows nor widens them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06347_${CLICKHOUSE_DATABASE}"
session="session_06347_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} IDENTIFIED WITH no_password DEFAULT ROLE NONE;
    CREATE TABLE src_06347 (n UInt8) ENGINE = Memory;
    CREATE TABLE hidden_06347 (n UInt8) ENGINE = Memory;
    INSERT INTO src_06347 VALUES (10), (20), (30);
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.src_06347, CREATE TEMPORARY TABLE ON *.*, TABLE ENGINE ON Memory TO ${user};
"

url="${CLICKHOUSE_URL}&user=${user}&session_id=${session}"

echo '-- the session is created by a request forwarded by 1.2.3.4'
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 1.2.3.4' "${url}&session_timeout=60" \
    --data-binary "CREATE TEMPORARY TABLE kept AS SELECT n FROM ${CLICKHOUSE_DATABASE}.src_06347"
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 1.2.3.4' "${url}" \
    --data-binary "SELECT count() FROM kept"

echo '-- the same session, now forwarded by 5.6.7.8: the temporary table is still there'
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 5.6.7.8' "${url}" \
    --data-binary "SELECT count() FROM kept"
echo '-- the granted permanent table is still readable'
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 5.6.7.8' "${url}" \
    --data-binary "SELECT sum(n) FROM ${CLICKHOUSE_DATABASE}.src_06347"
echo '-- the table without a grant is still denied'
${CLICKHOUSE_CURL} -sS -H 'X-Forwarded-For: 5.6.7.8' "${url}" \
    --data-binary "SELECT count() FROM ${CLICKHOUSE_DATABASE}.hidden_06347" | grep -o -m1 'ACCESS_DENIED'

echo '-- the same session without any forwarded address'
${CLICKHOUSE_CURL} -sS "${url}" \
    --data-binary "SELECT count() FROM kept"
echo '-- the granted permanent table is still readable'
${CLICKHOUSE_CURL} -sS "${url}" \
    --data-binary "SELECT sum(n) FROM ${CLICKHOUSE_DATABASE}.src_06347"
echo '-- the table without a grant is still denied'
${CLICKHOUSE_CURL} -sS "${url}" \
    --data-binary "SELECT count() FROM ${CLICKHOUSE_DATABASE}.hidden_06347" | grep -o -m1 'ACCESS_DENIED'

${CLICKHOUSE_CLIENT} --query "
    DROP USER ${user};
    DROP TABLE hidden_06347;
    DROP TABLE src_06347;
"
