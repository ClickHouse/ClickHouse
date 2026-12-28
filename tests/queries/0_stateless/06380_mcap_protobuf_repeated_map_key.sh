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

echo "=== and as the columns of a topic ==="
$CLICKHOUSE_LOCAL -q "
    SELECT message.numbers, message.numbers['k'], message.parts, message.parts[1].b
    FROM file('$DATA_DIR/protobuf_repeated_map_key.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/repeated' FORMAT TSVRaw"

echo "=== 5000 entries of one key are one entry ==="
$CLICKHOUSE_LOCAL -q "
    SELECT message, message_omitted_paths FROM file('$DATA_DIR/protobuf_repeated_map_key.mcap', MCAP, 'message String, message_omitted_paths Array(String), sequence UInt32') WHERE sequence = 1 FORMAT TSVRaw"

echo "=== 5000 keys are too many for the type JSON ==="
$CLICKHOUSE_LOCAL -q "
    SELECT message, message_omitted_paths FROM format(MCAP, 'message String, message_omitted_paths Array(String)', concat(
        unhex('894d434150300d0a010d000000000000000000000005000000726570726f038800000000000000010003000000702e4d0800000070726f746f6275666f0000000a6d0a076d2e70726f746f12017022570a014d12220a076e756d6265727318012003280b32112e702e4d2e4e756d62657273456e7472791a2e0a0c4e756d62657273456e747279120b0a036b6579180120012809120d0a0576616c75651802200128053a023801620670726f746f33041a0000000000000001000100020000002f780800000070726f746f62756600000000'),
        unhex('0566c300000000000001000000000000000000000000000000000000000000'),
        arrayStringConcat(arrayMap(i -> concat(unhex('0a080a04'), leftPad(toString(i), 4, '0'), unhex('1001')), range(5000))),
        unhex('0f0400000000000000000000000214000000000000000000000000000000000000000000000000000000894d434150300d0a'))) FORMAT TSVRaw"
