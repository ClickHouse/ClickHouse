#!/usr/bin/env bash
# https://github.com/ClickHouse/ClickHouse/issues/143835
# `clickhouse install` must not treat a hash of the empty password as a password of the default user.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$PREFIX/fakebin" "$PREFIX/usr/bin" "$PREFIX/etc/clickhouse-server/users.d"

# Make `clickhouse install` skip setting capabilities on the real binary.
printf '#!/bin/sh\nexit 1\n' > "$PREFIX/fakebin/capsh"
chmod +x "$PREFIX/fakebin/capsh"

# With `--link` and an existing symlink to the binary, the binary itself is not touched.
BINARY=$(realpath "$(command -v "$CLICKHOUSE_BINARY")")
ln -s "$BINARY" "$PREFIX/usr/bin/clickhouse"

function install()
{
    echo "<clickhouse><users><default><password remove=\"1\"/>$1</default></users></clickhouse>" \
        > "$PREFIX/etc/clickhouse-server/users.d/password.xml"
    PATH="$PREFIX/fakebin:$PATH" "$BINARY" install --link --prefix "$PREFIX" --user '' --group '' -y < /dev/null 2>&1 \
        | grep -o -e 'Password for the default user is already specified' -e 'The default user is configured to be accessible without a password'
}

echo "empty password"
install '<password_sha256_hex>e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855</password_sha256_hex>'

echo "non-empty password"
install '<password_sha256_hex>2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824</password_sha256_hex>'

# The installer does not decrypt the users config, so an encrypted hash still counts as a password.
echo "encrypted password"
install '<password_double_sha1_hex encrypted_by="AES_128_GCM_SIV">96430000002800000000005384ADD45E602F692FF3523E5624A62AD7B65B792093BBFCF1E6ABFE1D5DBF1980F776D3AC36D42977414C67E337396B4D6C2D9BFD7BE37E</password_double_sha1_hex>'

# The installer makes the config directory read-only.
chmod -R u+w "$PREFIX"
rm -rf "$PREFIX"
