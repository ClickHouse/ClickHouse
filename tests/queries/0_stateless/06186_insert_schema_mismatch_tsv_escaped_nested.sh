#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `INSERT` must not blame a valid escaped `TSV` nested
# field when only a sibling value fails to parse: the sampled `String` is already unescaped, while the
# nested deserializer parses the original escaped bytes.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

tsv_insert() {
    $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_tsv_detect_header=0 \
        --input_format_tsv_use_best_effort_in_schema_inference=0 \
        --query "CREATE TABLE t ($1, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT TSV" 2>&1 | check
}

echo "-- a valid escaped Array / Map field is not blamed"
printf "['\\\\\\\\']\t1.5\n" | tsv_insert "a Array(String)"
printf "['a\\\\'b']\t1.5\n" | tsv_insert "a Array(String)"
printf "{'\\\\\\\\':1}\t1.5\n" | tsv_insert "a Map(String, UInt8)"
echo "-- a value that is not an array is still explained"
printf "1\t1.5\n" | tsv_insert "a Array(String)"
echo "-- the same rows with a valid number are parsed"
printf "['\\\\\\\\']\t1\n['a\\\\'b']\t2\n" | $CLICKHOUSE_LOCAL --input_format_tsv_detect_header=0 \
    --input-format TSV --structure "a Array(String), n UInt8" --query "SELECT a, length(a[1]), n FROM table"
