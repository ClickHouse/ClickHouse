#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.values"
ERR_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"

# An expression in `Values` input is formatted, which needs a secret arguments finder.
for row in "(1, toDate('2020-01-01'))" "(1, (SELECT number FROM numbers(10) LIMIT 1))"; do
    echo "$row" > "$DATA_FILE"
    $CLICKHOUSE_OBFUSCATOR --seed 1234567890 --structure 'n UInt8, x UInt64' --input-format Values \
        --output-format TSV --silent 1 < "$DATA_FILE" > /dev/null 2> "$ERR_FILE"
    rc=$?
    echo "aborted: $([ "$rc" -eq 134 ] && echo yes || echo no), failed: $([ "$rc" -ne 0 ] && echo yes || echo no), finder error: $(grep -c 'secret arguments finder' "$ERR_FILE")"
done

rm -f "$DATA_FILE" "$ERR_FILE"
