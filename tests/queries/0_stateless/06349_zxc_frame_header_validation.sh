#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The HTTP `decompress=1` input path takes the codec of every frame from its method byte, so a
# `0x9f` (ZXC) frame can arrive from an untrusted client; the outer frame is specified in
# docs/resources/develop-contribute/native-protocol/format.mdx, sections "Method byte values" and
# "Per-column codec frames": 16 bytes of checksum (not verified here), the method byte, the
# compressed size including the 9 bytes of that header, then the uncompressed size, little endian.
#
# The body is a zxc format version 9 frame. Its 16-byte file header is
#   [4 bytes: magic 0x9CB02EF5][1 byte: version 9][1 byte: block-size code][1 byte: flags]
#   [7 bytes: dictionary id and reserved][2 bytes: checksum of the other 14, little endian],
# the block size is `1 << code` and the code has to be between 12 (4 KB) and 21 (2 MB). After the
# file header come the data blocks, each `[1 byte: type][2 zero bytes][4 bytes: compressed size]
# [1 byte: checksum of those 7]`, then the EOF block (type 255) and the footer. The rejections
# below are the ones the zxc conformance vectors `bad_block_size_field.zxc` and
# `bad_block_header_checksum.zxc` of contrib/zxc fix, seen through the server: every one of them
# has to be reported as CANNOT_DECOMPRESS rather than misread.
#
# The four file headers differ in the block-size code alone and are re-signed, so each frame below
# breaks exactly one rule: the two valid codes decode the very same block bytes that the two
# invalid ones carry, which is what makes each rejection the named rule's doing and nothing else.

# ZXC is a gated codec, so its frames are accepted from a client only with
# `allow_experimental_codecs_in_received_data`.
URL="${CLICKHOUSE_URL}&decompress=1&http_native_compression_disable_checksumming_on_decompress=1&allow_experimental_codecs_in_received_data=1"
CHECKSUM='\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00'

# `0x9f` (ZXC), a body of 61 bytes (compressed size 70 = 61 + 9), 26 uncompressed bytes.
ZXC='\x9f\x46\x00\x00\x00\x1a\x00\x00\x00'
# The same frame header with the uncompressed size one byte too large.
ZXC_SIZE_PLUS_1='\x9f\x46\x00\x00\x00\x1b\x00\x00\x00'

# zxc file headers: block-size code 11 (2 KB), 12 (4 KB), 21 (2 MB) and 22 (4 MB).
HDR_2K='\xf5\x2e\xb0\x9c\x09\x0b\x00\x00\x00\x00\x00\x00\x00\x00\xde\x16'
HDR_4K='\xf5\x2e\xb0\x9c\x09\x0c\x00\x00\x00\x00\x00\x00\x00\x00\x4c\x22'
HDR_2M='\xf5\x2e\xb0\x9c\x09\x15\x00\x00\x00\x00\x00\x00\x00\x00\x71\x5b'
HDR_4M='\xf5\x2e\xb0\x9c\x09\x16\x00\x00\x00\x00\x00\x00\x00\x00\x2f\xee'

# One stored block holding the 26-byte query, the EOF block and the footer: 61 bytes of frame that
# decode to 26. `\x08` is the block header's checksum byte.
BLOCKS='\x00\x00\x00\x1a\x00\x00\x00\x08SELECT \x27zxc_frame_decoded\x27\xff\x00\x00\x00\x00\x00\x00\x83\x1a\x3d\x00'
# The same blocks with that checksum byte flipped.
BLOCKS_BAD_CHECKSUM='\x00\x00\x00\x1a\x00\x00\x00\xf7SELECT \x27zxc_frame_decoded\x27\xff\x00\x00\x00\x00\x00\x00\x83\x1a\x3d\x00'

# Print the error code name of a rejected frame next to the rule its body breaks.
rejected() {
    echo "$1 $(echo -ne "$2" | ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @- 2>&1 | grep -oF 'CANNOT_DECOMPRESS')"
}

# Print what an accepted frame decoded to: the result of the query inside it.
decoded() {
    echo "$1 $(echo -ne "$2" | ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @-)"
}

# A body of 8 bytes: shorter than the 16-byte file header, so nothing about the frame is readable.
rejected 'body_shorter_than_the_file_header' "$CHECKSUM"'\x9f\x11\x00\x00\x00\x1a\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff'

# Block-size code 11 is one below the smallest the format defines, and code 22 one above the
# largest. Both headers are correctly signed and carry the same blocks as the two frames that
# decode below, so the block-size code is the only thing wrong with them.
rejected 'block_size_code_below_the_minimum' "$CHECKSUM$ZXC$HDR_2K$BLOCKS"
rejected 'block_size_code_above_the_maximum' "$CHECKSUM$ZXC$HDR_4M$BLOCKS"

# The block header's checksum byte does not match the 7 bytes it covers.
rejected 'block_header_checksum_does_not_match' "$CHECKSUM$ZXC$HDR_4K$BLOCKS_BAD_CHECKSUM"

# A frame that decodes cleanly to 26 bytes, announced as 27 by the enclosing frame header: the
# codec has to notice that its output is not the size the frame promised.
rejected 'decoded_size_is_not_the_announced_size' "$CHECKSUM$ZXC_SIZE_PLUS_1$HDR_4K$BLOCKS"

# The smallest and the largest block size the format defines. Both frames keep every rule, so both
# have to decode to the query and run it. A context for blocks above 512 KB is not pooled, so the
# second frame also takes the path that builds one for the frame's own block size.
decoded 'block_size_code_minimum' "$CHECKSUM$ZXC$HDR_4K$BLOCKS"
decoded 'block_size_code_maximum' "$CHECKSUM$ZXC$HDR_2M$BLOCKS"
