#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

# The message has the key `k` of the map `numbers` and the key 1 of the map `parts` two times.
echo "=== a key of a map has the value of its last entry, as text ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/protobuf_repeated_map_key.mcap', MCAP, 'message String, sequence UInt32') WHERE sequence = 0 FORMAT TSVRaw"

echo "=== and as the JSON type ==="
$CLICKHOUSE_LOCAL -q "
    SELECT message, message.numbers.k, message.parts.\`1\`.a, message.parts.\`1\`.b
    FROM file('$DATA_DIR/protobuf_repeated_map_key.mcap', MCAP) WHERE sequence = 0 FORMAT TSVRaw"

echo "=== the limit of the size of an array counts the entries ==="
$CLICKHOUSE_LOCAL -q "
    SELECT message, message_omitted_paths FROM file('$DATA_DIR/protobuf_repeated_map_key.mcap', MCAP, 'message String, message_omitted_paths Array(String), sequence UInt32') WHERE sequence = 1 FORMAT TSVRaw"
