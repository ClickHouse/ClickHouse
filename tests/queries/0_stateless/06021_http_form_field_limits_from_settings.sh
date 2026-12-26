#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Fields of a multipart/form-data body are parsed after authentication, so the http_max_field_*
# limits of the query (URL, user profile) apply to them, not only the server defaults.

python3 -c "print(\"SELECT length('\" + 'a' * 2000 + \"')\")" > "$CLICKHOUSE_TMP/small_query.sql"
python3 -c "print(\"SELECT length('\" + 'a' * 200000 + \"')\")" > "$CLICKHOUSE_TMP/big_query.sql"

too_long() { grep -c 'Field value too long'; }

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -F "query=<$CLICKHOUSE_TMP/small_query.sql" -F 'param_p=1'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_field_value_size=1000" -F "query=<$CLICKHOUSE_TMP/small_query.sql" -F 'param_p=1' | too_long

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -F "query=<$CLICKHOUSE_TMP/big_query.sql" -F 'param_p=1' | too_long
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_field_value_size=1000000" -F "query=<$CLICKHOUSE_TMP/big_query.sql" -F 'param_p=1'

# The limits of the query are for the body only. The URL was checked against the server limits before
# authentication and is parsed again together with the body, where it must not meet the tighter limits.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_fields=1&query=SELECT+1" -F 'param_p=x'
long_value=$(python3 -c "print('a' * 2000)")
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_field_value_size=1000&param_long=${long_value}&query=SELECT+length(%7Blong:String%7D)" -F 'param_p=x'

# `http_max_fields` counts parts, not the headers within a part. Zero allows any number of parts.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_fields=0" -F 'query=SELECT {p:String}' -F 'param_p=unlimited'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_fields=1" -F 'query=SELECT 42;type=text/plain'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_max_fields=1" -F 'query=SELECT 42' -F 'param_p=x' | grep -c 'Too many form fields'

# The same for a predefined handler. Handlers are global, so its name and URL carry the test database.
BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
HANDLER="h_form_limits_${CLICKHOUSE_DATABASE}"
HANDLER_URL="/h_form_limits_${CLICKHOUSE_DATABASE}"

cleanup() { $CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$HANDLER\`"; }
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$HANDLER\` URL '${HANDLER_URL}' METHODS (POST) AS SELECT length({s:String}) FORMAT TSV"

python3 -c "print('a' * 200000, end='')" > "$CLICKHOUSE_TMP/big_value.txt"

${CLICKHOUSE_CURL} -sS "${BASE}${HANDLER_URL}" -F "s=<$CLICKHOUSE_TMP/big_value.txt" | too_long
${CLICKHOUSE_CURL} -sS "${BASE}${HANDLER_URL}?http_max_field_value_size=1000000" -F "s=<$CLICKHOUSE_TMP/big_value.txt"
${CLICKHOUSE_CURL} -sS "${BASE}${HANDLER_URL}?http_max_fields=1&http_max_field_value_size=1000" -F 's=abc'
${CLICKHOUSE_CURL} -sS "${BASE}${HANDLER_URL}?http_max_fields=0" -F 's=abcd'
