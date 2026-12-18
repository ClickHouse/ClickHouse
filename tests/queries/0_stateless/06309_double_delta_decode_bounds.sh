#!/usr/bin/env bash
# Bounds checks of the DoubleDelta decoder, src/Compression/CompressionCodecDoubleDelta.cpp,
# decompressDataForType. Expected behaviour: docs/reference/statements/create/table/codec.mdx,
# section "DoubleDelta" - the codec stores an item count and then the deltas of deltas of exactly
# that many values, so a block whose stream disagrees with its own item count or with the
# decompressed size in the block header is corrupt and must be rejected with CANNOT_DECOMPRESS,
# never decoded into fewer or more values than the header promises.
# Every rejected frame is paired with the same stream under the decompressed size that the stream
# really fills: the pair decodes and the query runs, so each rejection is pinned to the byte at
# which the output buffer ends and cannot come from a frame that is malformed in some other way.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A native compressed block, as the HTTP interface reads it with decompress=1:
#   <16 checksum bytes, not checked here><0x94 = DoubleDelta><LE32 compressed size, header included>
#   <LE32 decompressed size><width><unused><decompressed size % width raw bytes><double-delta stream>
# The stream is <LE32 items_count><first value><first delta><bit packed deltas of deltas>.
HDR='checksumchecksum\x94'
W='\x08\x00'                            # width 8 -> the UInt64 decoder, plus the unused header byte
S='\x20\x20\x20\x20\x20\x20\x20\x20'    # a value of eight spaces
V='\x00\x00\x00\x00\x00\x00\x00\x00'    # eight zero bytes: a delta of zero, or stream padding

# The decompressed body is appended to the query of the URL, and a delta of zero repeats the first
# value, so a frame that decodes turns into 'SELECT 1' plus spaces and the server answers 1.
post() {
    echo -ne "$1" |
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=SELECT%201&decompress=1&http_native_compression_disable_checksumming_on_decompress=1" \
            --data-binary @- 2>&1 |
        grep -m1 -oE 'CANNOT_DECOMPRESS|CORRUPTED_DATA|CHECKSUM_DOESNT_MATCH|SYNTAX_ERROR|^1$'
}

# A three byte stream cannot hold the four byte items_count.
echo "truncated items_count: $(post "$HDR\x0e\x00\x00\x00\x08\x00\x00\x00$W\x00\x00\x00")"
# items_count 0, while the block header promises eight decompressed bytes.
echo "zero items: $(post "$HDR\x17\x00\x00\x00\x08\x00\x00\x00$W\x00\x00\x00\x00$V")"

# items_count 1, decompressed size 4: all four bytes are raw skip bytes, no room for the value.
echo "first value past the end: $(post "$HDR\x1b\x00\x00\x00\x04\x00\x00\x00$W\x20\x20\x20\x20\x01\x00\x00\x00$S")"
# The same value under decompressed size 8, which is what one value fills.
echo "first value fits: $(post "$HDR\x17\x00\x00\x00\x08\x00\x00\x00$W\x01\x00\x00\x00$S")"
# items_count 1, while the block header promises two values.
echo "one item: $(post "$HDR\x1f\x00\x00\x00\x10\x00\x00\x00$W\x01\x00\x00\x00$S$V")"

# items_count 2, room for one value only.
echo "second value past the end: $(post "$HDR\x1f\x00\x00\x00\x08\x00\x00\x00$W\x02\x00\x00\x00$S$V")"
# The same stream under decompressed size 16.
echo "second value fits: $(post "$HDR\x1f\x00\x00\x00\x10\x00\x00\x00$W\x02\x00\x00\x00$S$V")"

# items_count 3, room for two values, 16 stream bytes left: the word loop decodes the third.
echo "word loop past the end: $(post "$HDR\x2f\x00\x00\x00\x10\x00\x00\x00$W\x03\x00\x00\x00$S$V$V$V")"
# The same stream under decompressed size 24.
echo "word loop fits: $(post "$HDR\x2f\x00\x00\x00\x18\x00\x00\x00$W\x03\x00\x00\x00$S$V$V$V")"

# The same with 4 stream bytes left, so the trailing bit reader decodes the third.
echo "bit reader past the end: $(post "$HDR\x23\x00\x00\x00\x10\x00\x00\x00$W\x03\x00\x00\x00$S$V\x00\x00\x00\x00")"
# The same stream under decompressed size 24.
echo "bit reader fits: $(post "$HDR\x23\x00\x00\x00\x18\x00\x00\x00$W\x03\x00\x00\x00$S$V\x00\x00\x00\x00")"

# Control: a well formed block of the same codec over the same route decodes to the query text.
echo -n 'SELECT 1' | ${CLICKHOUSE_COMPRESSOR} --codec 'DoubleDelta(1)' |
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&decompress=1" --data-binary @-
