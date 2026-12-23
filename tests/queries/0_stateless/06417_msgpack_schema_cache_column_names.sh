#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema cache of the `MsgPack` format depends on `column_names_for_schema_inference`.

DATA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.msgpack"
printf '\x01\x02' > "$DATA"
# The cache is not used for a file modified in the current second.
touch -d '2020-01-01' "$DATA"

$CLICKHOUSE_LOCAL -m -q "
SET input_format_msgpack_number_of_columns = 2, schema_inference_use_cache_for_file = 1;
DESC file('$DATA', MsgPack) SETTINGS column_names_for_schema_inference = 'a,b';
DESC file('$DATA', MsgPack) SETTINGS column_names_for_schema_inference = 'x,y';
DESC file('$DATA', MsgPack);
"
