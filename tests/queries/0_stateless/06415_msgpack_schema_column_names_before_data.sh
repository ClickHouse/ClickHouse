#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `MsgPack` schema inference compares the number of names in `column_names_for_schema_inference` with
# `input_format_msgpack_number_of_columns` before it reads data, so the data after the header is not read.

for names in 'a,b' 'a'; do
    $CLICKHOUSE_LOCAL -q "DESC format(MsgPack, unhex('c6ffffffff')) SETTINGS input_format_msgpack_number_of_columns = 1, column_names_for_schema_inference = '$names' FORMAT TSV" 2>&1 \
        | grep -o -m1 -E 'differs with the number of types [0-9]+|Unexpected eof|Unexpected end of file'
done
