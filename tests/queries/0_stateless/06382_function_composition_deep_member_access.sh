#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A long member access in the left operand of the function composition operator `|` expands into a deep
# `tupleElement` chain, which must not overflow the stack while the arguments of the left operand are renamed.
$CLICKHOUSE_CLIENT -q "SELECT 'SELECT arrayMap(((a, b) -> a' || repeat('.x', 50000) || ') | (x -> 1), [1], [1])'" \
    | $CLICKHOUSE_CLIENT 2>&1 | grep -q -F "TOO_DEEP_RECURSION" && echo "OK" || echo "FAIL"

# The same chain in the body of a fused lambda that is itself an operand of another composition.
$CLICKHOUSE_CLIENT -q "SELECT 'SELECT arrayMap(((a -> a' || repeat('.x', 50000) || ') | (y -> y)) | (z -> 1), [1])'" \
    | $CLICKHOUSE_CLIENT 2>&1 | grep -q -F "TOO_DEEP_RECURSION" && echo "OK" || echo "FAIL"
