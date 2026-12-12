#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

# Inspect the type and payload directly: a legacy reader would normalize both zeros to 00.
for revision in 54499 54500 0; do
    $CLICKHOUSE_CURL -sS --fail "${CLICKHOUSE_URL}&client_protocol_version=${revision}" \
        --data-binary "SELECT groupConcatState(',')('') AS s FORMAT Native" \
        | python3 -c '
import sys
block = sys.stdin.buffer.read()
name, end, payload = block.partition(b"String)")
assert end and b"AggregateFunction(" in name
if sys.argv[1] != "0":
    assert payload[0] == 0  # No custom serialization.
    payload = payload[1:]
print(int(b"AggregateFunction(1," in name), payload.hex())
' "$revision"
done

# A default Native dump must preserve both empty values when read back.
$CLICKHOUSE_CURL -sS --fail "$CLICKHOUSE_URL" \
    --data-binary "SELECT groupConcatState(',')('') AS s FROM numbers(2) GROUP BY number FORMAT Native" \
    | $CLICKHOUSE_LOCAL --query "SELECT groupConcatMerge(',')(s) FROM file('stdin', Native)"
