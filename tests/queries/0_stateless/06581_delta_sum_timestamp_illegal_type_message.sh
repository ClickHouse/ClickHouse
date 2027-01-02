#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The message must show both types, because either argument can be the unsupported one.
$CLICKHOUSE_CLIENT -q "SELECT deltaSumTimestamp(1::UInt64, 2::UInt16)" 2>&1 | grep -o -m1 "Illegal types UInt64 and UInt16 of arguments for aggregate function deltaSumTimestamp"
$CLICKHOUSE_CLIENT -q "SELECT deltaSumTimestamp(1::UInt128, 2::UInt32)" 2>&1 | grep -o -m1 "Illegal types UInt128 and UInt32 of arguments for aggregate function deltaSumTimestamp"

$CLICKHOUSE_CLIENT -q "SELECT deltaSumTimestamp(1::UInt64, 2::UInt32)"
