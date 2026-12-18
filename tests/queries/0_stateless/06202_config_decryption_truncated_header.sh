#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: decryption of the configuration requires SSL

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
trap 'rm -f "$config"' EXIT

# Encrypted values shorter than the 9-byte header of the codec, and a header declaring more data than the value holds.
for value in 00 00000000000000ff 9600000000ffffffff; do
    cat > "$config" <<EOF
<clickhouse>
    <encryption_codecs>
        <aes_128_gcm_siv>
            <key_hex>00112233445566778899aabbccddeeff</key_hex>
        </aes_128_gcm_siv>
    </encryption_codecs>
    <users>
        <default>
            <password encrypted_by="AES_128_GCM_SIV">$value</password>
        </default>
    </users>
</clickhouse>
EOF
    $CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password default 2>&1 \
        | grep -o -m1 -E "Cannot read encrypted text, (it is shorter than the header of the codec|the declared size is larger than the value)"
done
