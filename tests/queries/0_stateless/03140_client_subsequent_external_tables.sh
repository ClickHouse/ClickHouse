#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INPUT_FILE=$CUR_DIR/$CLICKHOUSE_DATABASE.tsv
echo "foo" > "$INPUT_FILE"

$CLICKHOUSE_CLIENT --external --file="$INPUT_FILE" --name=t --structure='x String' -m -q "
select * from t;
select * from t;
"

# Send many blocks before the client starts reading profile events. A response per block
# can fill both sockets and stall the upload.
$CLICKHOUSE_LOCAL -q "SELECT number AS x FROM numbers(2000000) SETTINGS max_block_size=1000, max_threads=1 FORMAT Native" > "$INPUT_FILE"
$CLICKHOUSE_CLIENT --input_format_parallel_parsing=0 --send_profile_events=1 \
    --external --file="$INPUT_FILE" --name=t --structure='x UInt64' --format=Native \
    -q "SELECT count(), sum(x) FROM t"

rm "${INPUT_FILE:?}"
