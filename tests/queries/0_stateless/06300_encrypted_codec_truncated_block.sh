#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: decryption of the configuration requires SSL

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
trap 'rm -f "$config"' EXIT

# Blocks with a complete 9-byte header and a truncated body: no nonce flag, a partial nonce, a partial tag,
# and a declared size that does not match the length of the ciphertext.
for value in 960a0000000100000000 96130000000100000000010000000000000000 961a000000010000000000000000000000000000000000000000 961c0000000500000000000000000000000000000000000000000000; do
    cat > "$config" <<EOT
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
EOT
    $CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password default 2>&1 \
        | grep -o -m1 -E "Can't decrypt data, (the block is too short to hold the (nonce flag|nonce|tag)|uncompressed_size [0-9]+ is wrong)"
done
