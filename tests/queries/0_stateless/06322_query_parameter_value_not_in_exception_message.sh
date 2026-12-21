#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A value that cannot be parsed is not shown in the error: only the parameter name and type are.
for type in 'FixedString(4)' 'UInt64' 'IPv4' 'Tuple(UInt8)'; do
    $CLICKHOUSE_CLIENT --param_p=SecretValue123 --query "SELECT {p:$type}" 2>&1 | grep -oF -e 'SecretValue123' -e "Cannot parse query parameter {p:$type}" | uniq
done
