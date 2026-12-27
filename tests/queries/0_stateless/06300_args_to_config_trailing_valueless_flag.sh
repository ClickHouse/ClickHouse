#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A command line flag without a value sets its key to 1, also when it is the last argument.
${CLICKHOUSE_LOCAL} --query "SELECT getServerSetting('shutdown_wait_unfinished_queries')" -- --shutdown_wait_unfinished_queries
${CLICKHOUSE_LOCAL} --query "SELECT getServerSetting('shutdown_wait_unfinished_queries'), getServerSetting('max_connections')" -- --max_connections=666 --shutdown_wait_unfinished_queries
${CLICKHOUSE_LOCAL} --query "SELECT getServerSetting('shutdown_wait_unfinished_queries'), getServerSetting('max_connections')" -- --shutdown_wait_unfinished_queries --max_connections=666
