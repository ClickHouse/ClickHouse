#!/usr/bin/env bash
set -e

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

dir=$(mktemp -d "$CLICKHOUSE_TMP/obfuscator-XXXXXX")
trap 'rm -f "$dir/model" "$dir/train.tsv" "$dir/data.tsv"; rmdir "$dir"' EXIT

printf '[]\n' > "$dir/train.tsv"
printf "['abcdef','xyz']\n" > "$dir/data.tsv"

args=(--seed s --structure 'a Array(String)' --input-format TSV --output-format TSV --silent 1)
$CLICKHOUSE_OBFUSCATOR "${args[@]}" --save "$dir/model" --limit 0 < "$dir/train.tsv"
$CLICKHOUSE_OBFUSCATOR "${args[@]}" --load "$dir/model" < "$dir/data.tsv"
