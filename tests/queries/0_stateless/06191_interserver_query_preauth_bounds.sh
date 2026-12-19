#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the interserver secret requires SSL

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT_NAME="06191_interserver_query_preauth_bounds_${CLICKHOUSE_DATABASE}"

python3 "$CUR_DIR"/06191_interserver_query_preauth_bounds.python "$CLIENT_NAME"

# The bad hash is checked before the unparsable setting value is parsed, so it is an authentication failure.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS session_log"
$CLICKHOUSE_CLIENT -q "
    SELECT 'authentication failures', count() FROM system.session_log
    WHERE event_date >= yesterday() AND client_name = '$CLIENT_NAME' AND type = 'LoginFailure'
        AND failure_reason LIKE '%Interserver authentication failed%'"

$CLICKHOUSE_CLIENT -q "SELECT 'server alive'"
