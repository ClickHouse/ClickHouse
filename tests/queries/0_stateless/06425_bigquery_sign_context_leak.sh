#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A key that `rsaSHA256Sign` cannot sign with must not leak the digest context. A leak reports only at process exit,
# so the query runs in a short-lived `clickhouse-local` and the leak reports in its own sanitizer log are counted. The
# count is 0 on a build without a leak sanitizer, so one reference matches every build.
key='{"client_email":"a@example.com","private_key":"-----BEGIN PUBLIC KEY-----\\nMCowBQYDK2VwAyEA8WJvjTiH0TUkAIBCourClFGr9XU2OZ+PKT/neDoJeyw=\\n-----END PUBLIC KEY-----\\n"}'
log="${CLICKHOUSE_TMP}/06425_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -f "$log"*

o="log_path=$log"
ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}$o" MSAN_OPTIONS="${MSAN_OPTIONS:+$MSAN_OPTIONS:}$o" \
TSAN_OPTIONS="${TSAN_OPTIONS:+$TSAN_OPTIONS:}$o" UBSAN_OPTIONS="${UBSAN_OPTIONS:+$UBSAN_OPTIONS:}$o" \
    $CLICKHOUSE_LOCAL --query "SELECT * FROM bigquery('project', 'dataset', 'table', service_account_key = '$key')" 2>&1 \
    | grep -o -E 'OPENSSL_ERROR' | uniq

cat "$log"* 2>/dev/null | grep -c 'detected memory leaks' || true
rm -f "$log"*
