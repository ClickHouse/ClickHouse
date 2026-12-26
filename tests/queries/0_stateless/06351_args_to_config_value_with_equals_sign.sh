#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# https://github.com/ClickHouse/ClickHouse/issues/143712
# A command line value given as a separate argument keeps its key when the value contains '='.
${CLICKHOUSE_LOCAL} --query "SELECT getServerSetting('interserver_http_host')" -- --interserver_http_host 'a=b'
${CLICKHOUSE_LOCAL} --query "SELECT getServerSetting('interserver_http_host'), getServerSetting('max_connections')" -- --interserver_http_host 'a=b' --max_connections 666
${CLICKHOUSE_LOCAL} --query "SELECT getServerSetting('interserver_http_host')" -- --interserver_http_host=a=b
