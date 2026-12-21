#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Several segments per processing unit: read_bytes must still be equal to the file size.
value=$(printf 'a%.0s' {1..100})
{ echo x; yes "$value" | head -n 1000; } > ${CLICKHOUSE_TMP}/06312.csv
yes "{\"x\":\"$value\"}" | head -n 1000 > ${CLICKHOUSE_TMP}/06312.jsonl

settings="input_format_parallel_parsing = 1, max_parsing_threads = 2, min_chunk_bytes_for_parallel_parsing = 10000"
$CLICKHOUSE_LOCAL -q "SELECT sum(length(x)) FROM file('${CLICKHOUSE_TMP}/06312.csv', CSVWithNames, 'x String') SETTINGS $settings FORMAT JSON" | grep -o '"bytes_read": [0-9]*'
$CLICKHOUSE_LOCAL -q "SELECT sum(length(x)) FROM file('${CLICKHOUSE_TMP}/06312.jsonl', JSONEachRow, 'x String') SETTINGS $settings FORMAT JSON" | grep -o '"bytes_read": [0-9]*'

rm ${CLICKHOUSE_TMP}/06312.csv ${CLICKHOUSE_TMP}/06312.jsonl
