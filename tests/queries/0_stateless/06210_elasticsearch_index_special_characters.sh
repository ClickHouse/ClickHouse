#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ES="http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('${ES}', 'logs?pretty')" 2>&1 | grep -o '/logs%3Fpretty/_pit'
${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_elasticsearch 1 -q "SELECT * FROM elasticsearch('${ES}', 'logs#1')" 2>&1 | grep -o '/logs%231/_pit'
