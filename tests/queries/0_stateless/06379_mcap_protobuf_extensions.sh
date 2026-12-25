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

echo "=== the extensions as columns with types ==="
$CLICKHOUSE_LOCAL --print_pretty_type_names 0 --input_format_mcap_topic /extensions -q "
    SELECT toTypeName(message) FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP) LIMIT 1 FORMAT TSVRaw;
    SELECT message FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP) ORDER BY sequence;
    SELECT message.\`[ext.number]\`, message.\`[ext.tags]\`, message.\`[ext.detail]\`.a, message.\`[ext.parts]\`.\`[ext.ratio]\`, message.part.\`[ext.ratio]\`
    FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP) ORDER BY sequence;
    SELECT message FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP, 'sequence UInt32, message Tuple(\`[ext.number]\` String, name String, \`[ext.none]\` Int32, \`[ext.parts]\` Array(Tuple(a Int64)))') ORDER BY sequence;
    SELECT \`message.[ext.number]\` FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP, 'sequence UInt32, \`message.[ext.number]\` Int32') ORDER BY sequence"

echo "=== the limit of the size of an array is also the limit of a repeated extension ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 1 -q "
    SELECT message FROM file('$DATA_DIR/protobuf_extensions.mcap', MCAP, 'message String, sequence UInt32') WHERE sequence = 1 FORMAT TSVRaw"

echo "=== a chain of message types from the type of an extension that is too long ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/protobuf_extension_chain.mcap', MCAP) FORMAT Null" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
