#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A streamed capture that ends inside a row must not be sampled as if the row was complete,
# whichever spelling of `TabSeparatedRaw` is used: `Raw` is an alias as well.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

DATA_FILE="$CLICKHOUSE_TMP/06016_data_$CLICKHOUSE_DATABASE.tsv"

for n in 1.5 1; do
    { printf '%s\t' "$n"; head -c 2097152 /dev/zero | tr '\0' 'a'; printf '\t1\n'; } > "$DATA_FILE"
    for format in Raw TSVRaw TabSeparatedRaw; do
        echo "-- $format, n = $n"
        $CLICKHOUSE_LOCAL --input_format_parallel_parsing 0 --input_format_tsv_detect_header 0 --query "
            CREATE TABLE t (n UInt8, s String, k UInt8) ENGINE = Memory;
            INSERT INTO t FORMAT $format" < "$DATA_FILE" 2>&1 | { if [ "$n" = 1 ]; then cat; echo "inserted"; else check; fi; }
    done
done

echo "-- A genuine mismatch is still explained"
printf 'text\thello\n' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing 0 --query "
    CREATE TABLE t (a UInt8, b UInt8) ENGINE = Memory;
    INSERT INTO t FORMAT Raw" 2>&1 | check

rm -f "$DATA_FILE"
