#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A zero receive_timeout disables the timeout, so the client must wait for the result
$CLICKHOUSE_CLIENT --receive_timeout=0 --interactive_delay=10000000 --query="SELECT sleep(1)"
echo $?
