#!/usr/bin/env bash
# The <encryption_codecs> section of the server configuration is checked while the configuration is
# processed, before the server starts to serve. A configuration that does not name exactly one usable
# current key, or whose nonce is not 12 bytes long, must be rejected with BAD_ARGUMENTS.
#
# Expected behaviour: docs/reference/settings/server-settings/_server_settings_outside_source.mdx,
# section "encryption": a key of aes_128_gcm_siv is 16 bytes, "current_key_id sets the current key
# for encryption, and all specified keys can be used for decryption", and a nonce "must be 12 bytes
# long".
#
# No case starts a server: each one fails while its own configuration is processed, so no port is
# opened and nothing is shared between the cases. They therefore run at the same time, and their
# results are printed afterwards in a fixed order.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_06042"
rm -rf "$work"
mkdir -p "$work"
trap 'rm -rf "$work"' EXIT

# $1: the name of the case. $2: the body of its <aes_128_gcm_siv> element.
# Starts a server with that configuration and writes down that the server refused to start, and
# which error code it reported. The keys below are 16 bytes each, the size that aes_128_gcm_siv needs.
function startup_is_rejected()
{
    local config="$work/$1.xml"
    cat > "$config" <<EOF
<clickhouse>
    <encryption_codecs>
        <aes_128_gcm_siv>
$2
        </aes_128_gcm_siv>
    </encryption_codecs>
</clickhouse>
EOF
    timeout 60 "$CLICKHOUSE_BINARY" server --config-file="$config" > "$work/$1.output" 2>&1
    local code=$?
    {
        echo "exit code is non-zero: $(( code != 0 )), timed out: $(( code == 124 ))"
        if grep -q -F "(BAD_ARGUMENTS)" "$work/$1.output"; then
            echo "BAD_ARGUMENTS"
        else
            cat "$work/$1.output"
        fi
    } > "$work/$1.result"
}

# The id of a key must be unique, so the second key cannot keep the id of the first one. Everything
# else here is valid and current_key_id names that shared id, so the duplicate id is the only reason
# to refuse this configuration: were duplicate ids accepted, the server would start instead.
startup_is_rejected two_keys_with_the_same_id '
            <key_hex id="7">00112233445566778899aabbccddeeff</key_hex>
            <key_hex id="7">ffeeddccbbaa99887766554433221100</key_hex>
            <current_key_id>7</current_key_id>' &

# An encryption method needs at least one key: current_key_id alone names nothing.
startup_is_rejected no_key_at_all '
            <current_key_id>0</current_key_id>' &

# With more than one key, current_key_id is the only thing that can say which one encrypts.
startup_is_rejected two_keys_without_current_key_id '
            <key_hex id="0">00112233445566778899aabbccddeeff</key_hex>
            <key_hex id="1">ffeeddccbbaa99887766554433221100</key_hex>' &

# One key is enough only when its id is the default one: an id of 5 has to be selected explicitly.
startup_is_rejected one_key_with_a_non_zero_id '
            <key_hex id="5">00112233445566778899aabbccddeeff</key_hex>' &

# current_key_id must name a key that the configuration actually contains.
startup_is_rejected current_key_id_without_its_key '
            <key_hex id="0">00112233445566778899aabbccddeeff</key_hex>
            <current_key_id>3</current_key_id>' &

# A nonce is taken from nonce_hex when it is there, and 2 bytes are not the 12 bytes that it needs.
startup_is_rejected nonce_hex_of_the_wrong_size '
            <key_hex>00112233445566778899aabbccddeeff</key_hex>
            <nonce_hex>aabb</nonce_hex>' &

wait

for name in two_keys_with_the_same_id no_key_at_all two_keys_without_current_key_id \
            one_key_with_a_non_zero_id current_key_id_without_its_key nonce_hex_of_the_wrong_size
do
    echo "$name"
    cat "$work/$name.result"
done
