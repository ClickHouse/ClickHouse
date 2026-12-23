#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

echo "=== the extensions of a proto2 schema as text ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP, 'message String') FORMAT TSVRaw"

echo "=== the extensions as paths of the JSON type ==="
$CLICKHOUSE_LOCAL -q "
    SELECT sequence, message.name, message.\`[ext.number]\`, message.\`[ext.tags]\`, message.\`[ext.detail]\`.a, message.part.\`[ext.ratio]\`
    FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP) ORDER BY sequence FORMAT TSV"

echo "=== the limit of the size of an array is also the limit of a repeated extension ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 1 -q "
    SELECT message FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP, 'message String, sequence UInt32') WHERE sequence = 1 FORMAT TSVRaw"

echo "=== a chain of message types from the type of an extension that is too long ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/protobuf_extension_chain.mcap', MCAP) FORMAT Null" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
