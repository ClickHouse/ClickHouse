#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --receive_timeout=300.5 --query "SELECT getSetting('receive_timeout')"
$CLICKHOUSE_CLIENT --receive_timeout=9999999999 --query "SELECT getSetting('receive_timeout')"

$CLICKHOUSE_LOCAL \
    --connect_timeout=1.5 \
    --send_timeout=2.5 \
    --receive_timeout=300.5 \
    --tcp_keep_alive_timeout=3.5 \
    --query "SELECT getSetting('connect_timeout'), getSetting('send_timeout'), getSetting('receive_timeout'), getSetting('tcp_keep_alive_timeout')"

$CLICKHOUSE_LOCAL --receive_timeout=9999999999 --query "SELECT getSetting('receive_timeout')"
