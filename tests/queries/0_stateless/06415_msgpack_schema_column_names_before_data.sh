#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `MsgPack` schema inference checks the names in `column_names_for_schema_inference` (their number against
# `input_format_msgpack_number_of_columns`, and duplicates) before it reads data, so the data after the header is not read.

for names in 'a,b' 'a' 'x, x'; do
    columns=1
    [ "$names" = 'x, x' ] && columns=2
    $CLICKHOUSE_LOCAL -q "DESC format(MsgPack, unhex('c6ffffffff')) SETTINGS input_format_msgpack_number_of_columns = $columns, column_names_for_schema_inference = '$names' FORMAT TSV" 2>&1 \
        | grep -o -m1 -E 'differs with the number of types [0-9]+|Duplicate column name|Unexpected eof|Unexpected end of file'
done
