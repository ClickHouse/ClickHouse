#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.values"
ERR_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"

# An expression in `Values` input is formatted, which needs a secret arguments finder, and the secrets in it stay hidden.
for row in "(1, toDate('2020-01-01'))" "(1, (SELECT number FROM numbers(10) LIMIT 1))" \
    "(1, (x, x) -> encrypt('aes-128-ecb','secret_data','KEY_CANARY_00001'))" \
    "(1, (x, x) -> remote('127.0.0.1', default.t, 'user', 'PASSWORD_CANARY'))" \
    "(1, (x,x) -> toString(encrypt('aes-128-ecb','secret_data','KEY_CANARY_00001') OVER ()))" \
    "(1, (x, x) -> toString(remote('127.0.0.1', default.t, 'user', 'PASSWORD_CANARY') OVER ()))"; do
    echo "$row" > "$DATA_FILE"
    $CLICKHOUSE_OBFUSCATOR --seed 1234567890 --structure 'n UInt8, x UInt64' --input-format Values \
        --output-format TSV --silent 1 < "$DATA_FILE" > /dev/null 2> "$ERR_FILE"
    rc=$?
    echo "aborted: $([ "$rc" -eq 134 ] && echo yes || echo no), failed: $([ "$rc" -ne 0 ] && echo yes || echo no), finder error: $(grep -c 'secret arguments finder' "$ERR_FILE"), secrets shown: $(grep -c -E 'secret_data|KEY_CANARY_00001|PASSWORD_CANARY' "$ERR_FILE"), hidden: $(grep -c -F '[HIDDEN]' "$ERR_FILE")"
done

rm -f "$DATA_FILE" "$ERR_FILE"
