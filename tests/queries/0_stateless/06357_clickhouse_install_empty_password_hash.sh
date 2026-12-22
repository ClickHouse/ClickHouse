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
    echo "<clickhouse><users><default><password remove=\"1\"/><password_sha256_hex>$1</password_sha256_hex></default></users></clickhouse>" \
        > "$PREFIX/etc/clickhouse-server/users.d/password.xml"
    PATH="$PREFIX/fakebin:$PATH" "$BINARY" install --link --prefix "$PREFIX" --user '' --group '' -y < /dev/null 2>&1 \
        | grep -o -e 'Password for the default user is already specified' -e 'The default user is configured to be accessible without a password'
}

echo "empty password"
install e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855

echo "non-empty password"
install 2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824

# The installer makes the config directory read-only.
chmod -R u+w "$PREFIX"
rm -rf "$PREFIX"
