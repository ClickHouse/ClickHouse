#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# NOTE: Cannot use CLICKHOUSE_EXTRACT_CONFIG, since it uses default config.

config=$CUR_DIR/"06005_extract_from_config_user_accepts_empty_password.xml"

function check()
{
    echo "$1: $($CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password "$1" 2>&1 \
        | grep -o -E '^[01]$|At least one authentication type|Cannot specify multiple authentication methods')"
}

echo "the server lets these users in with an empty password:"
check no_password
check empty_password
check hash_of_empty_password
check hash_of_empty_password_upper_case
check method_no_password
check methods_one_empty
check dotted.name

echo "and not these ones:"
check with_password
check hash_of_password
check methods_all_with_password
check no_password_and_one_time_password
check empty_password_and_one_time_password
check methods_one_empty_and_one_time_password
check kerberos
check missing

echo "an error for a user that the server does not load:"
check no_authentication
check two_fields
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --user-accepts-empty-password two_fields > /dev/null 2>&1
echo "exit code is not zero: $(( $? != 0 ))"

echo "a key is still required without the option:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" 2>&1 | grep -o -F "the option '--key' is required but missing"
