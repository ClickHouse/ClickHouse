#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Arrow formats are not built in the fast test

# Schema inference of the native Arrow IPC reader on invalid input, and on a file
# read without seeks.
#
# Expected behaviour: docs/reference/formats/Arrow/Arrow.mdx and
# docs/reference/formats/Arrow/ArrowStream.mdx, which implement the Apache Arrow
# IPC format. Its "Encapsulated message format" frames every message as the
# continuation marker 0xFFFFFFFF, a 4-byte little-endian metadata length and the
# metadata; a zero metadata length is the end-of-stream marker. A stream must
# start with its schema message, while a file keeps the schema and the record
# batch blocks in a footer, which needs random access; with
# input_format_allow_seeks = 0 the reader buffers the file in memory instead and
# checks the leading "ARROW1" magic first.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

D="${CLICKHOUSE_TMP}"

# Only the names of the error codes; the message texts are not part of the contract.
codes() { grep -oE 'INCORRECT_DATA|MEMORY_LIMIT_EXCEEDED|CANNOT_EXTRACT_TABLE_STRUCTURE'; }

$CLICKHOUSE_LOCAL -q "SELECT number::Int32 AS x, toString(number) AS s FROM numbers(3) FORMAT ArrowStream" > "$D/ok.arrows"
$CLICKHOUSE_LOCAL -q "SELECT number::Int32 AS x, toString(number) AS s FROM numbers(3) FORMAT Arrow" > "$D/ok.arrow"
# Three record batches of seven rows each.
$CLICKHOUSE_LOCAL -q "SELECT number::Int32 AS x FROM numbers(21)
    SETTINGS max_block_size = 7, max_threads = 1, output_format_parallel_formatting = 0 FORMAT Arrow" > "$D/three.arrow"

echo '-- the fixtures are valid'
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(x), groupArray(s) FROM file('$D/ok.arrows', ArrowStream)"
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(x) FROM file('$D/three.arrow', Arrow)"

echo '-- a stream that holds only the end-of-stream marker has no schema message'
printf '\xff\xff\xff\xff\x00\x00\x00\x00' > "$D/eos.arrows"
$CLICKHOUSE_LOCAL -q "DESC file('$D/eos.arrows', ArrowStream)" 2>&1 | codes

echo '-- a stream whose first message is not the schema'
# Drop the leading schema message: eight bytes of framing plus its metadata length.
$CLICKHOUSE_LOCAL -q "SELECT substring(raw_blob, 9 + reinterpretAsUInt32(substring(raw_blob, 5, 4)))
    FROM file('$D/ok.arrows', RawBLOB) FORMAT RawBLOB" > "$D/noschema.arrows"
$CLICKHOUSE_LOCAL -q "DESC file('$D/noschema.arrows', ArrowStream)" 2>&1 | codes

echo '-- the same file schema and data with seeks allowed and with seeks disabled'
for allow_seeks in 1 0
do
    $CLICKHOUSE_LOCAL --input_format_allow_seeks "$allow_seeks" -q "DESC file('$D/ok.arrow', Arrow)" | cut -f1,2
    $CLICKHOUSE_LOCAL --input_format_allow_seeks "$allow_seeks" \
        -q "SELECT count(), sum(x), groupArray(s) FROM file('$D/ok.arrow', Arrow)"
done

echo '-- the magic is checked before the rest of the input is buffered'
# Standard input is not seekable, so both reads take the buffering branch, and both
# inputs are endless. With the wrong magic the reader must give up after the six
# magic bytes, so the memory cap below is never approached. With the right magic it
# does buffer the remainder, and then the very same endless input exhausts the cap.
# The two error code names therefore tell "rejected before reading on" apart from
# "rejected only after the whole input was buffered".
{ printf 'PAR1 and not an Arrow file'; yes 2>/dev/null; } \
    | $CLICKHOUSE_LOCAL --max_memory_usage 100Mi --input-format Arrow -q "DESC table" 2>&1 | codes
{ printf 'ARROW1'; yes 2>/dev/null; } \
    | $CLICKHOUSE_LOCAL --max_memory_usage 100Mi --input-format Arrow -q "DESC table" 2>&1 | codes

echo '-- a file whose record batch declares a negative row count'
# The row count 3 of the single record batch is an 8-byte little-endian field of
# its metadata; turn every such field into -1.
$CLICKHOUSE_LOCAL -q "SELECT replaceAll(raw_blob, unhex('0300000000000000'), unhex('FFFFFFFFFFFFFFFF'))
    FROM file('$D/ok.arrow', RawBLOB) FORMAT RawBLOB" > "$D/negative.arrow"
$CLICKHOUSE_LOCAL -q "DESC file('$D/negative.arrow', Arrow)" 2>&1 | codes

echo '-- a file whose record batch row counts do not fit into the total'
# Turn each of the three row counts of 7 into 2^63-1, so that the third one makes
# the sum of the row counts of the file wrap around.
$CLICKHOUSE_LOCAL -q "SELECT replaceAll(raw_blob, unhex('0700000000000000'), unhex('FFFFFFFFFFFFFF7F'))
    FROM file('$D/three.arrow', RawBLOB) FORMAT RawBLOB" > "$D/overflow.arrow"
$CLICKHOUSE_LOCAL -q "DESC file('$D/overflow.arrow', Arrow)" 2>&1 | codes
