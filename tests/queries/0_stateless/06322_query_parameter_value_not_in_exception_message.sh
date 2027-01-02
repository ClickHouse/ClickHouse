#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A value that cannot be parsed is not shown in the error, nor in `system.errors`: only the parameter name and type are.
for type in 'FixedString(4)' 'UInt64' 'IPv4' 'Tuple(UInt8)' 'Variant(QBit(Float32, 4), UInt64)'; do
    $CLICKHOUSE_CLIENT --param_p=SecretValue06322 --query "SELECT {p:$type}" 2>&1 | grep -oF -e 'SecretValue06322' -e "Cannot parse query parameter {p:$type}" | uniq
done
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.errors WHERE last_error_message LIKE '%SecretValue06322%'"
