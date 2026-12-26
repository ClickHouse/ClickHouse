#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -H 'User-Agent: get-client-info-test' -H 'Referer: http://referer.test/' \
    -d "SELECT getClientInfo('interface'), getClientInfo('http_method'), getClientInfo('http_user_agent'), getClientInfo('http_referer'), getClientInfo('client_name')"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=SELECT+getClientInfo('http_method')"
