#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${DIR}"

# `display_secrets_in_show_and_select` makes `SHOW CREATE USERS` print the hash and the salt, which is
# the only place the salt is observable: `system.users` has no column for it.
echo '<clickhouse><users_config>users.xml</users_config><display_secrets_in_show_and_select>1</display_secrets_in_show_and_select></clickhouse>' > "${DIR}/config.xml"

# Loads the users read from stdin next to the `default` user and shows how each one authenticates.
function load_users()
{
    {
        echo '<clickhouse><profiles><default/></profiles><quotas><default/></quotas><users>'
        echo '<default><password></password><profile>default</profile><quota>default</quota><access_management>1</access_management></default>'
        cat
        echo '</users></clickhouse>'
    } > "${DIR}/users.xml"
    ${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" \
        --query "SHOW CREATE USERS SETTINGS format_display_secrets_in_show_and_select = 1" 2>&1 \
        | grep -v '^CREATE USER default '
}

# The hashes below are SHA256('qwerty7f3a9c1e5b2d4f60') and PBKDF2-HMAC-SHA256('qwerty', 'saltsaltsaltsalt', 4096),
# where 'saltsaltsaltsalt' is the base64-decoded salt.
echo "-- salted sha256 and scram, as flat elements and inside auth_methods"
load_users <<'EOF'
<u_sha256_flat>
    <password_sha256_hex>8dd49691b2dcf7ed95884dd54892b07de9eb1d95d68bf539456eb80c8d0782f7</password_sha256_hex>
    <password_sha256_salt>7f3a9c1e5b2d4f60</password_sha256_salt>
</u_sha256_flat>
<u_sha256_methods>
    <auth_methods>
        <a1>
            <password_sha256_hex>8dd49691b2dcf7ed95884dd54892b07de9eb1d95d68bf539456eb80c8d0782f7</password_sha256_hex>
            <password_sha256_salt>7f3a9c1e5b2d4f60</password_sha256_salt>
        </a1>
        <a2><password>plain_pass</password></a2>
    </auth_methods>
</u_sha256_methods>
<u_scram_flat>
    <password_scram_sha256_hex>73d89cb7f48170a2b0f043106498926963b181137368f6a95cb3e3caa9eafbfe</password_scram_sha256_hex>
    <password_scram_sha256_salt>c2FsdHNhbHRzYWx0c2FsdA==</password_scram_sha256_salt>
</u_scram_flat>
<u_scram_methods>
    <auth_methods>
        <a1>
            <password_scram_sha256_hex>73d89cb7f48170a2b0f043106498926963b181137368f6a95cb3e3caa9eafbfe</password_scram_sha256_hex>
            <password_scram_sha256_salt>c2FsdHNhbHRzYWx0c2FsdA==</password_scram_sha256_salt>
        </a1>
        <a2><password>plain_pass</password></a2>
    </auth_methods>
</u_scram_methods>
EOF

echo "-- an unsalted hash, and an empty salt, stay unsalted"
load_users <<'EOF'
<u_empty_salt>
    <password_sha256_hex>65e84be33532fb784c48129675f9eff3a682b27168c0ea744b2cf58ee02337c5</password_sha256_hex>
    <password_sha256_salt></password_sha256_salt>
</u_empty_salt>
<u_unsalted><password_sha256_hex>65e84be33532fb784c48129675f9eff3a682b27168c0ea744b2cf58ee02337c5</password_sha256_hex></u_unsalted>
EOF

echo "-- sha256 salt with another method"
load_users <<'EOF' | grep -o -m1 "'password_sha256_salt' can be specified only together with 'password_sha256_hex'"
<u_salted_plaintext>
    <password>qwerty</password>
    <password_sha256_salt>7f3a9c1e5b2d4f60</password_sha256_salt>
</u_salted_plaintext>
EOF

echo "-- scram salt with a sha256 hash"
load_users <<'EOF' | grep -o -m1 "'password_scram_sha256_salt' can be specified only together with 'password_scram_sha256_hex'"
<u_wrong_salt>
    <password_sha256_hex>65e84be33532fb784c48129675f9eff3a682b27168c0ea744b2cf58ee02337c5</password_sha256_hex>
    <password_scram_sha256_salt>c2FsdHNhbHRzYWx0c2FsdA==</password_scram_sha256_salt>
</u_wrong_salt>
EOF

echo "-- salt with another method inside auth_methods"
load_users <<'EOF' | grep -o -m1 "'password_sha256_salt' can be specified only together with 'password_sha256_hex'"
<u_salted_dsha1>
    <auth_methods>
        <a1>
            <password_double_sha1_hex>eafbd9c4b3c8b40d509308e767b41671ee5bac68</password_double_sha1_hex>
            <password_sha256_salt>7f3a9c1e5b2d4f60</password_sha256_salt>
        </a1>
    </auth_methods>
</u_salted_dsha1>
EOF

echo "-- sha256 salt with whitespace around it"
load_users <<'EOF' | grep -o -m1 "must not have leading or trailing whitespace"
<u_wrapped_sha256>
    <password_sha256_hex>8dd49691b2dcf7ed95884dd54892b07de9eb1d95d68bf539456eb80c8d0782f7</password_sha256_hex>
    <password_sha256_salt>
        7f3a9c1e5b2d4f60
    </password_sha256_salt>
</u_wrapped_sha256>
EOF

# The same error for each: whitespace around the salt, no padding, not base64.
for salt in $'\n        c2FsdHNhbHRzYWx0c2FsdA==\n    ' 'c2FsdHNhbHRzYWx0c2FsdA' 'not base64!'
do
    echo "-- malformed scram salt"
    load_users <<EOF | grep -o -m1 "must be a base64 string with padding and without whitespace"
<u_bad_scram>
    <password_scram_sha256_hex>73d89cb7f48170a2b0f043106498926963b181137368f6a95cb3e3caa9eafbfe</password_scram_sha256_hex>
    <password_scram_sha256_salt>${salt}</password_scram_sha256_salt>
</u_bad_scram>
EOF
done

echo "-- flat salt together with auth_methods"
load_users <<'EOF' | grep -o -m1 "Cannot specify both 'auth_methods' and 'password_scram_sha256_salt'"
<u_mixed>
    <password_scram_sha256_salt>c2FsdHNhbHRzYWx0c2FsdA==</password_scram_sha256_salt>
    <auth_methods><a1><password>plain_pass</password></a1></auth_methods>
</u_mixed>
EOF

rm -r "${DIR}"
