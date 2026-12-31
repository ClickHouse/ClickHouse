#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `max_server_memory_usage_to_ram_ratio = 0` keeps an explicit `max_server_memory_usage`.
${CLICKHOUSE_LOCAL} --config-file <(echo "<clickhouse><max_server_memory_usage>1000G</max_server_memory_usage><max_server_memory_usage_to_ram_ratio>0</max_server_memory_usage_to_ram_ratio></clickhouse>") --query "SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'"
