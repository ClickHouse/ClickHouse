#!/usr/bin/env bash
# Tags: no-fasttest, no-openssl-fips
# Tag no-fasttest: the encryption of the configuration needs SSL
# Tag no-openssl-fips: the values are encrypted with `AES-128-GCM-SIV`, which the FIPS provider of OpenSSL does not have

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# NOTE: Cannot use CLICKHOUSE_EXTRACT_CONFIG, since it uses default config.

# The server decrypts the elements of the users configuration with the `encrypted_by` attribute before it reads
# the users, with the keys of the main configuration. The check of a user has to see the same values: an encrypted
# hash is not a hash.

config=$CUR_DIR/"06006_extract_from_config_user_accepts_empty_password_encrypted.xml"
config_without_key=$CUR_DIR/"06006_extract_from_config_user_accepts_empty_password_encrypted_no_key.xml"

echo "the encrypted hash of a password, and of an empty one:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password hash_of_password
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password hash_of_empty_password

echo "without the key the user cannot be read, and the encrypted value is not taken for a hash:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config_without_key" --user-accepts-empty-password hash_of_password > /dev/null 2>&1
echo "exit code is not zero: $(( $? != 0 ))"
