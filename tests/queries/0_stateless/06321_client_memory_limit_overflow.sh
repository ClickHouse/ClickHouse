#!/usr/bin/env bash

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

for limit in 0 1G 9223372036854775807 9223372036854775808 18446744073709551615; do
    $CLICKHOUSE_CLIENT --max_memory_usage_in_client="$limit" --query "SELECT 1"
done
