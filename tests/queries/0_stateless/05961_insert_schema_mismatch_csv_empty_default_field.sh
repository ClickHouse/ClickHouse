#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `CSV` parser fills an empty field with the default value (`input_format_csv_empty_as_default`),
# while replaying the sample under the inferred type turns it into an empty string
# (`input_format_csv_missing_nullable_as_empty_string`, `schema_inference_make_columns_nullable` = 0).
# Such an empty field must not be blamed for a structure mismatch when only a sibling column fails.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

run() {
    printf '%s' "$1" | $CLICKHOUSE_LOCAL --input_format_csv_detect_header=0 "${@:2}" \
        --query "CREATE TABLE t (a UInt8, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check
}

echo "-- an empty field, the sibling column fails"
run $',1.5\n' --input_format_csv_missing_nullable_as_empty_string=1
run $',1.5\n' --schema_inference_make_columns_nullable=0
run $',1.5\n'

echo "-- the successful control"
printf ',1\n' | $CLICKHOUSE_LOCAL --input_format_csv_detect_header=0 --input_format_csv_missing_nullable_as_empty_string=1 \
    --structure 'a UInt8, n UInt8' --input-format CSV --query "SELECT * FROM table"

echo "-- a non-numeric text is still explained"
run $'x,1.5\n' --input_format_csv_missing_nullable_as_empty_string=1
