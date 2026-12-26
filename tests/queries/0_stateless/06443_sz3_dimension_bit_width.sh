#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the SZ3 library.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An SZ3 block stores its dimensions packed with a common bit width of up to 64. A dimension that needs 32 bits or more
# has to be read back exactly. Both blocks below are consistent (one dimension, equal to the element count), so they have
# to pass the parser of the SZ3 configuration and be rejected by the later comparison with the uncompressed size (8 bytes,
# one `Float64`). The error message shows the element count that was read.

URL="${CLICKHOUSE_URL}&decompress=1&http_native_compression_disable_checksumming_on_decompress=1&allow_experimental_codecs_in_received_data=1"

# The checksum, not verified here.
CHECKSUM='\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00'
# The float width, then the SZ3 header: the magic number, the data version, the payload size.
SZ3_HEADER='\x08\x10\xf3\x42\xf3\x00\x02\x03\x03\x00\x00\x00\x00\x00\x00\x00\x00'
# The algorithm, the error bound mode, the error bound.
SZ3_CONFIG_TAIL='\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00'

function send()
{
    echo -ne "$1" | ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @- 2>&1 | grep -oF "$2"
}

# The dimension 2^31 in 32 bits.
send "$CHECKSUM"'\x9d\x33\x00\x00\x00\x08\x00\x00\x00'"$SZ3_HEADER"'\x19\x01\x20\x00\x00\x00\x80\x00\x00\x00\x80\x00\x00\x00\x00'"$SZ3_CONFIG_TAIL" \
    'SZ3 element count 2147483648 does not match the expected 1'

# The dimension 2^32 in 33 bits.
send "$CHECKSUM"'\x9d\x34\x00\x00\x00\x08\x00\x00\x00'"$SZ3_HEADER"'\x1a\x01\x21\x00\x00\x00\x00\x01\x00\x00\x00\x00\x01\x00\x00\x00'"$SZ3_CONFIG_TAIL" \
    'SZ3 element count 4294967296 does not match the expected 1'
