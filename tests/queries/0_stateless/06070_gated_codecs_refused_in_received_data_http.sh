#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A compressed block received with `decompress=1` selects its decoder by its method byte. The experimental and beta codecs
# (the ones gated by an `enable_<codec>_codec` setting) are refused before anything is decoded, unless
# `allow_experimental_codecs_in_received_data` is enabled.
#
# The layout of a block is: 16 bytes of the checksum (not verified here), 1 byte of the method, 4 bytes of the compressed
# size including the 9 bytes of the header, 4 bytes of the uncompressed size, then the payload. The numbers are little endian.

URL="${CLICKHOUSE_URL}&decompress=1&http_native_compression_disable_checksumming_on_decompress=1"
CHECKSUM='\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00'
REFUSED='not accepted in compressed data received from a client or another server'

# Prints whether the body was refused by the gate. A codec that is not compiled into this build is not known by its
# method byte at all, which also refuses the block before anything is decoded.
check() {
    local result
    result=$(echo -ne "$2" | ${CLICKHOUSE_CURL} -sS "$URL$3" --data-binary @- 2>&1)
    if grep -qF -e "$REFUSED" -e 'Unknown codec family code' <<< "$result"; then
        echo "$1 refused"
    else
        echo "$1 accepted"
    fi
}

# 16 bytes of payload, 16 bytes declared uncompressed.
for codec in 'SZ3 \x9d' 'Quantized \x9e' 'ZXC \x9f' 'PCO \xa0' 'GDeflate \xa1' 'Wallaby \xa2' 'MinLZ \xa3'
do
    read -r name method <<< "$codec"
    check "$name" "$CHECKSUM$method"'\x19\x00\x00\x00\x10\x00\x00\x00payloadpayloadxx'
done

# These codecs are implemented in the repository, so they are known in every build: the refusal comes from the gate.
echo -ne "$CHECKSUM"'\xa3\x19\x00\x00\x00\x10\x00\x00\x00payloadpayloadxx' |
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @- 2>&1 | grep -oF -m1 "Codec MinLZ (method byte 0xa3) is $REFUSED"
echo -ne "$CHECKSUM"'\x9e\x19\x00\x00\x00\x10\x00\x00\x00payloadpayloadxx' |
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @- 2>&1 | grep -oF -m1 'SUPPORT_IS_DISABLED'

# `Multiple` with one nested codec, MinLZ.
check 'Multiple(MinLZ)' "$CHECKSUM"'\x91\x1b\x00\x00\x00\x10\x00\x00\x00\x01\xa3payloadpayloadxx'

# `Multiple` with one nested codec, `Multiple` again, with one nested codec, MinLZ.
check 'Multiple(Multiple(MinLZ))' "$CHECKSUM"'\x91\x26\x00\x00\x00\x10\x00\x00\x00\x01\x91\x91\x1b\x00\x00\x00\x10\x00\x00\x00\x01\xa3payloadpayloadxx'

# `T64` is generally available, but its `byte_mask` variant is gated: the variant is chosen by the cookie byte of the
# payload, 0x44 is the `byte_mask` variant of `Int64`.
check 'T64 byte_mask' "$CHECKSUM"'\x93\x19\x00\x00\x00\x08\x00\x00\x00\x44payloadpayloadx'

# With the setting, the same bodies reach the decoders, which reject the garbage payload for their own reasons.
check 'MinLZ with the setting' "$CHECKSUM"'\xa3\x19\x00\x00\x00\x10\x00\x00\x00payloadpayloadxx' '&allow_experimental_codecs_in_received_data=1'
check 'Multiple(MinLZ) with the setting' "$CHECKSUM"'\x91\x1b\x00\x00\x00\x10\x00\x00\x00\x01\xa3payloadpayloadxx' '&allow_experimental_codecs_in_received_data=1'
check 'T64 byte_mask with the setting' "$CHECKSUM"'\x93\x19\x00\x00\x00\x08\x00\x00\x00\x44payloadpayloadx' '&allow_experimental_codecs_in_received_data=1'

# A generally available codec is still accepted: a query stored with the `NONE` codec runs.
echo -ne "$CHECKSUM"'\x02\x1c\x00\x00\x00\x13\x00\x00\x00SELECT \x27none is ok\x27' |
    ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @-
