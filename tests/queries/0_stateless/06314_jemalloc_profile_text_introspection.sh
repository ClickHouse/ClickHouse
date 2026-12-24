#!/usr/bin/env bash
# Tags: no-tsan, no-asan, no-msan, no-ubsan, no-fasttest, no-debug, no-llvm-coverage
# NOTE: jemalloc profiling (needed by the profile tables) is unavailable in these builds

# The `symbolized` and `collapsed` formats of `system.jemalloc_profile_text` give symbol names,
# so besides `SYSTEM JEMALLOC` they also need `INTROSPECTION` and `allow_introspection_functions`,
# like `addressToSymbol`. The `raw` format needs only `SYSTEM JEMALLOC`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_06314_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${USER}"
$CLICKHOUSE_CLIENT --query "CREATE USER ${USER} IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT --query "GRANT SYSTEM JEMALLOC ON *.* TO ${USER}"

echo "raw without INTROSPECTION"
$CLICKHOUSE_CLIENT --user="${USER}" --jemalloc_profile_text_output_format=raw --query "SELECT 'raw', count() >= 0 FROM system.jemalloc_profile_text"

echo "symbolized and collapsed without INTROSPECTION"
for format in symbolized collapsed; do
    $CLICKHOUSE_CLIENT --user="${USER}" --jemalloc_profile_text_output_format=$format --allow_introspection_functions=1 --query "SELECT count() FROM system.jemalloc_profile_text" 2>&1 | grep -m1 -o 'ACCESS_DENIED'
done

echo "symbolized and collapsed with INTROSPECTION"
$CLICKHOUSE_CLIENT --query "GRANT INTROSPECTION ON *.* TO ${USER}"
for format in symbolized collapsed; do
    $CLICKHOUSE_CLIENT --user="${USER}" --jemalloc_profile_text_output_format=$format --allow_introspection_functions=0 --query "SELECT count() FROM system.jemalloc_profile_text" 2>&1 | grep -m1 -o 'FUNCTION_NOT_ALLOWED'
    $CLICKHOUSE_CLIENT --user="${USER}" --jemalloc_profile_text_output_format=$format --allow_introspection_functions=1 --jemalloc_profile_text_symbolize_with_inline=0 --query "SELECT '${format}', count() >= 0 FROM system.jemalloc_profile_text"
done

$CLICKHOUSE_CLIENT --query "DROP USER ${USER}"
