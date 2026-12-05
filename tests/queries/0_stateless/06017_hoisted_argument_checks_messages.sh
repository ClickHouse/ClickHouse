#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# These functions check all the values of a column before converting them, but the error must still name the first
# invalid value, not the smallest or the largest one.

$CLICKHOUSE_CLIENT -q "SELECT fromDaysSinceYearZero(739136 - toInt64(number) * 400000) FROM numbers(4)" 2>&1 \
    | grep -o 'Expected a non-negative integer, got: -[0-9]*' | head -n 1

$CLICKHOUSE_CLIENT -q "SELECT accurateCast(toInt64(number) * 1500000000, 'Int32') FROM numbers(4)" 2>&1 \
    | grep -o "Value '[0-9]*' in column Int64 cannot be safely converted into type Int32" | head -n 1

$CLICKHOUSE_CLIENT -q "SELECT accurateCast(4294967296 - toInt64(number) * 4294967296, 'UInt32') FROM numbers(3)" 2>&1 \
    | grep -o "Value '-\?[0-9]*' in column Int64 cannot be safely converted into type UInt32" | head -n 1
