#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires mysql client

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The MySQL wire protocol translates `KILL QUERY <connection_id>` into ClickHouse SQL of its own and runs it
# without the session's `query_rules`. Any other `KILL QUERY` (`KILL QUERY WHERE ...`) is not translated:
# it is the SQL the client submitted, so an active rule must apply to it, as over the other interfaces.

RULE="rule_kill_query_where_${CLICKHOUSE_DATABASE}"
RULE_TRANSLATED="rule_kill_query_translated_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP RULE IF EXISTS ${RULE};
DROP RULE IF EXISTS ${RULE_TRANSLATED};
CREATE RULE ${RULE} AS (KILL QUERY WHERE 0 TEST) REJECT WITH 'blocked_kill_query_where';
CREATE RULE ${RULE_TRANSLATED} AS (KILL QUERY WHERE query_id LIKE 'mysql:123456789:%') REJECT WITH 'blocked_kill_query_translated';
"

echo "native:"
${CLICKHOUSE_CLIENT} -q "SET query_rules = '${RULE}'; KILL QUERY WHERE 0 TEST;" 2>&1 \
    | grep -o -m1 'blocked_kill_query_where'

echo "mysql:"
${MYSQL_CLIENT} --execute "SET query_rules = '${RULE}'; KILL QUERY WHERE 0 TEST;" 2>&1 \
    | grep -o -m1 'blocked_kill_query_where'

# The translation of `KILL QUERY <connection_id>` is not rewritten or rejected by a rule matching the translated SQL:
# it runs, and finds no query to kill.
echo "mysql connection id:"
${MYSQL_CLIENT} --execute "SET query_rules = '${RULE_TRANSLATED}'; KILL QUERY 123456789;" 2>&1 \
    | grep -o -m1 'blocked_kill_query_translated\|NOTHING_TO_KILL'

${CLICKHOUSE_CLIENT} -q "
DROP RULE ${RULE};
DROP RULE ${RULE_TRANSLATED};
"
