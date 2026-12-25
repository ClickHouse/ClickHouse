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

echo "=== a message of proto2 without its required field ==="
# The schema is: message M { required int32 id = 1; optional string name = 2; }
$CLICKHOUSE_LOCAL -q "
    WITH
        s -> concat(reinterpretAsFixedString(toUInt32(length(s))), s) AS mcapString,
        (op, s) -> concat(char(op), reinterpretAsFixedString(toUInt64(length(s))), s) AS mcapRecord,
        unhex('0a330a07722e70726f746f120172221d0a014d120a0a026964180120022805120c0a046e616d65180220012809620670726f746f32') AS schema,
        unhex('894d434150300d0a') AS magic
    SELECT message FROM format(MCAP, 'message String', concat(
        magic,
        mcapRecord(1, repeat(char(0), 8)),
        mcapRecord(3, concat(unhex('0100'), mcapString('r.M'), mcapString('protobuf'), mcapString(schema))),
        mcapRecord(4, concat(unhex('01000100'), mcapString('/x'), mcapString('protobuf'), mcapString(''))),
        mcapRecord(5, concat(unhex('0100'), repeat(char(0), 20), unhex('120178'))),
        mcapRecord(15, repeat(char(0), 4)),
        mcapRecord(2, repeat(char(0), 20)),
        magic)) FORMAT TSVRaw"

echo "=== a chain of message types of a schema that is too long ==="
# The schema has 30000 message types, and each of them is the type of a field of the previous one.
$CLICKHOUSE_LOCAL -q "
    WITH
        s -> concat(reinterpretAsFixedString(toUInt32(length(s))), s) AS mcapString,
        (op, s) -> concat(char(op), reinterpretAsFixedString(toUInt64(length(s))), s) AS mcapRecord,
        concat(
            unhex('0afecb3a0a07642e70726f746f120170620670726f746f33'),
            arrayStringConcat(arrayMap(i -> concat(
                unhex('221e0a06'), 'M', leftPad(toString(i), 5, '0'),
                unhex('12140a017818012001280b3209'), '.p.M', leftPad(toString(i + 1), 5, '0')),
                range(29999))),
            unhex('22080a06'), 'M29999') AS schema,
        unhex('894d434150300d0a') AS magic
    SELECT message FROM format(MCAP, 'message String', concat(
        magic,
        mcapRecord(1, repeat(char(0), 8)),
        mcapRecord(3, concat(unhex('0100'), mcapString('p.M00000'), mcapString('protobuf'), mcapString(schema))),
        mcapRecord(4, concat(unhex('01000100'), mcapString('/x'), mcapString('protobuf'), mcapString(''))),
        mcapRecord(5, concat(unhex('0100'), repeat(char(0), 20))),
        mcapRecord(15, repeat(char(0), 4)),
        mcapRecord(2, repeat(char(0), 20)),
        magic)) FORMAT Null" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'

echo "=== a chain of message types through maps that is too long ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/protobuf_maps.mcap', MCAP) FORMAT Null" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
