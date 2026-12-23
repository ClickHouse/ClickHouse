#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the PCO codec is implemented in Rust, which is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The HTTP `decompress=1` input path takes the codec of every frame from its method byte, so a
# `0xa0` (PCO) frame can arrive from an untrusted client. The frame and the PCO body are specified
# in docs/resources/develop-contribute/native-protocol/format.mdx, sections "Compressed block
# framing" and "Per-column codec frames": 16 bytes of checksum (not verified here), the method
# byte, the compressed size including the 9 bytes of the header, the uncompressed size, then
# `[1 byte: W, high bit 0x80 = stored][1 byte: B = uncompressed_size mod W][B raw bytes][payload]`,
# where the payload is the raw uncompressed bytes when the stored flag is set and a standalone
# `.pco` stream otherwise. The numbers are little endian.
#
# Each body below breaks exactly one rule of that specification and has to be rejected with
# CANNOT_DECOMPRESS rather than misread; the last one keeps every rule and has to decode.
#
# The width body and the leading-byte-count body are stored frames (flag 0x80) that satisfy every
# other rule, so the rule named in their label is the only thing that rejects them: drop that one
# check and the body is copied out verbatim and the query inside it runs, which this test sees as
# a missing CANNOT_DECOMPRESS.

# PCO is a gated codec, so its frames are accepted from a client only with `allow_experimental_codecs_in_received_data`.
URL="${CLICKHOUSE_URL}&decompress=1&http_native_compression_disable_checksumming_on_decompress=1&allow_experimental_codecs_in_received_data=1"
CHECKSUM='\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00'

# Print the error code name of a rejected frame next to the rule its body breaks.
rejected() {
    echo "$1 $(echo -ne "$2" | ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @- 2>&1 | grep -oF 'CANNOT_DECOMPRESS')"
}

# A body of one byte: shorter than the two header bytes W and B.
rejected 'body_shorter_than_the_header' "$CHECKSUM"'\xa0\x0a\x00\x00\x00\x08\x00\x00\x00\x08'

# W = 3 is not one of the four element widths 1, 2, 4 and 8. The 21 payload bytes are a valid
# stored block and 21 mod 3 = 0 agrees with B = 0, so the width rule is the only thing that
# rejects this frame. The control below sends the very same 21 payload bytes with the header's two
# bytes changed to the legal W = 8 and its implied B = 21 mod 8 = 5, and that frame decodes: the
# rejection above therefore comes from the width rule alone.
rejected 'element_width_not_1_2_4_or_8' "$CHECKSUM"'\xa0\x20\x00\x00\x00\x15\x00\x00\x00\x83\x00SELECT \x27pco_width_ok\x27'
echo -ne "$CHECKSUM"'\xa0\x20\x00\x00\x00\x15\x00\x00\x00\x88\x05SELECT \x27pco_width_ok\x27' |
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @-

# B = 0 while W = 8 and the uncompressed size 26 imply B = 26 mod 8 = 2. The 26 payload bytes are a
# valid stored block of exactly 2 + 26 body bytes, so the leading-byte-count rule is the only thing
# that rejects this frame. The control below sends the identical body with B corrected to 2, and
# that frame decodes: the rejection above therefore comes from the leading-byte-count rule alone.
rejected 'leading_bytes_not_size_mod_width' "$CHECKSUM"'\xa0\x25\x00\x00\x00\x1a\x00\x00\x00\x88\x00SELECT \x27pco_skip_count_ok\x27'
echo -ne "$CHECKSUM"'\xa0\x25\x00\x00\x00\x1a\x00\x00\x00\x88\x02SELECT \x27pco_skip_count_ok\x27' |
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @-

# B = 3 is the 3 mod 8 that the uncompressed size implies, but the body holds 4 bytes, so only 2 of
# the 3 announced raw leading bytes are there.
rejected 'announced_leading_bytes_missing' "$CHECKSUM"'\xa0\x0d\x00\x00\x00\x03\x00\x00\x00\x08\x03\x41\x41'

# The stored flag is set, so the payload has to be the 16 raw uncompressed bytes, not 5 bytes.
rejected 'stored_payload_not_the_whole_block' "$CHECKSUM"'\xa0\x10\x00\x00\x00\x10\x00\x00\x00\x88\x00\x41\x41\x41\x41\x41'

# The stored flag is clear, so the payload has to be a `.pco` stream; eight 0xff bytes are not one.
rejected 'payload_is_not_a_pco_stream' "$CHECKSUM"'\xa0\x13\x00\x00\x00\x10\x00\x00\x00\x08\x00\xff\xff\xff\xff\xff\xff\xff\xff'

# A body that keeps every rule: the stored form of the 33-byte query below, with W = 8, so
# B = 33 mod 8 = 1 raw leading byte and a 32-byte raw payload. It decodes to that query.
echo -ne "$CHECKSUM"'\xa0\x2c\x00\x00\x00\x21\x00\x00\x00\x88\x01SELECT \x27pco_stored_block_decoded\x27' |
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @-
