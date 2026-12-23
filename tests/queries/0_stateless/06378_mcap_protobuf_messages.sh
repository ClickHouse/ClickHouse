#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

echo "=== Protobuf messages as text ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/protobuf.mcap', MCAP, 'message String') FORMAT TSVRaw"

echo "=== the fields as paths of the JSON type ==="
$CLICKHOUSE_LOCAL -q "
    SELECT sequence, schema_name, message.frame_id, message.big, message.color, message.origin.x, message.numbers, message.labels.k0, message.note, message.text, message.code
    FROM file('$DATA_DIR/protobuf.mcap', MCAP) ORDER BY sequence FORMAT TSV"

echo "=== the limit of the size of an array is also the limit of a bytes field ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 5000 -q "
    SELECT sequence, length(base64Decode(message.data::String)) FROM file('$DATA_DIR/protobuf.mcap', MCAP) ORDER BY sequence FORMAT TSV"
