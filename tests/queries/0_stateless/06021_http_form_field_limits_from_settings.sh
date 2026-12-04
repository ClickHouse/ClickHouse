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
