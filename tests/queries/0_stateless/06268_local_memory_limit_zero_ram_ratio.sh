#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `max_server_memory_usage_to_ram_ratio = 0` keeps an explicit `max_server_memory_usage`.
CONFIG="<clickhouse><max_server_memory_usage>100M</max_server_memory_usage><max_server_memory_usage_to_ram_ratio>0</max_server_memory_usage_to_ram_ratio></clickhouse>"

${CLICKHOUSE_LOCAL} --config-file <(echo "$CONFIG") --query "SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'"
${CLICKHOUSE_LOCAL} --config-file <(echo "$CONFIG") --query "SELECT number FROM numbers(10000000) GROUP BY number HAVING count() > 1 SETTINGS max_bytes_ratio_before_external_group_by = 0" 2>&1 | grep -o -P 'maximum: [\d\.]+ MiB'
