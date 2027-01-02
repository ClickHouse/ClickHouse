#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

file=$(mktemp "$CLICKHOUSE_TMP/npy_stdin.XXXXXX")
trap 'rm -f "$file"' EXIT

${CLICKHOUSE_LOCAL} -q "SELECT toInt32(toInt64(number) - 1) FROM numbers(3) FORMAT Npy" > "$file"

read_npy()
{
    ${CLICKHOUSE_LOCAL} --input-format Npy --structure 'x Int32' -q "SELECT x FROM table ORDER BY x"
}

# Force stdin to be a pipe for the first read.
# shellcheck disable=SC2002
cat "$file" | read_npy
read_npy < "$file"

truncate -s -1 "$file"
if error=$(read_npy < "$file" 2>&1); then
    echo "Unexpected success reading truncated input"
    exit 1
fi
grep -Fq 'Npy shape claims 12 bytes of data, but only 11 bytes are available after the header' <<< "$error"
