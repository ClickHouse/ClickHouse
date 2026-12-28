#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# How a `Bool` is parsed depends on whether it can cross the end of the read buffer, but the result must not.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "$DATA_FILE".tsv "$DATA_FILE".csv' EXIT

for a in true false True FALSE t f T F yes no Y n on off enable disable enabled disabled 1 0
do
    for b in true false t f disabled enabled 1 0
    do
        echo -e "$a\t$b"
    done
done > "$DATA_FILE".tsv
tr '\t' ',' < "$DATA_FILE".tsv > "$DATA_FILE".csv

for format in tsv csv
do
    for size in 1 2 3 5 7 8 9 10 11 16 17 100 1048576
    do
        echo "SELECT '$format', count(), sum(a), sum(b), sum(a != (sa IN ('true', 'True', 't', 'T', 'yes', 'Y', 'on', 'enable', 'enabled', '1')))
            FROM (SELECT rowNumberInAllBlocks() AS n, a, b FROM file('$DATA_FILE.$format', auto, 'a Bool, b Bool')) AS x
            JOIN (SELECT rowNumberInAllBlocks() AS n, sa FROM file('$DATA_FILE.$format', auto, 'sa String, sb String')) AS y USING (n)
            SETTINGS max_read_buffer_size = $size, input_format_parallel_parsing = 0, max_threads = 1;"
    done
done | $CLICKHOUSE_LOCAL | uniq -c | awk '{$1=$1; print}'

echo -e "maybe\ttrue" | $CLICKHOUSE_LOCAL --input-format TSV --structure 'a Bool, b Bool' -q 'SELECT * FROM table' 2>&1 | grep -o -m1 CANNOT_PARSE_BOOL
