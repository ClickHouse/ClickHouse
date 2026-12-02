#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${DIR}"

echo '<clickhouse><users_config>users.xml</users_config></clickhouse>' > "${DIR}/config.xml"

# Loads the users read from stdin next to the `default` user and lists their authentication types.
function load_users()
{
    {
        echo '<clickhouse><profiles><default/></profiles><quotas><default/></quotas><users>'
        echo '<default><password></password><profile>default</profile><quota>default</quota></default>'
        cat
        echo '</users></clickhouse>'
    } > "${DIR}/users.xml"
    ${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" \
        --query "SELECT name, auth_type FROM system.users WHERE name != 'default' ORDER BY name" 2>&1
}

echo "-- flat element, an auth_methods entry, and a hash without a salt"
load_users <<'EOF'
<u_flat>
    <password_scram_sha256_hex>dfa47d0046641bfba0e8b28936a4dcba4955c3c1befc43da977c493cc00ba892</password_scram_sha256_hex>
    <password_scram_sha256_salt>AQIDBAUGBwgJCgsMDQ4PEA==</password_scram_sha256_salt>
</u_flat>
<u_methods>
    <auth_methods>
        <a1>
            <password_scram_sha256_hex>dfa47d0046641bfba0e8b28936a4dcba4955c3c1befc43da977c493cc00ba892</password_scram_sha256_hex>
            <password_scram_sha256_salt>AQIDBAUGBwgJCgsMDQ4PEA==</password_scram_sha256_salt>
        </a1>
        <a2><password>plain_pass_2</password></a2>
    </auth_methods>
</u_methods>
<u_no_salt>
    <password_scram_sha256_hex>04e7a70338d7af7bb6142fe7e19fef46d9b605f3e78b932a60e8200ef9154976</password_scram_sha256_hex>
</u_no_salt>
EOF

echo "-- salt with another method"
load_users <<'EOF' | grep -o -m1 "'password_scram_sha256_salt' can be specified only together with 'password_scram_sha256_hex'"
<u_other>
    <password>plain_pass</password>
    <password_scram_sha256_salt>AQIDBAUGBwgJCgsMDQ4PEA==</password_scram_sha256_salt>
</u_other>
EOF

echo "-- flat salt together with auth_methods"
load_users <<'EOF' | grep -o -m1 "Cannot specify both 'auth_methods' and 'password_scram_sha256_salt'"
<u_mixed>
    <password_scram_sha256_salt>AQIDBAUGBwgJCgsMDQ4PEA==</password_scram_sha256_salt>
    <auth_methods><a1><password>plain_pass</password></a1></auth_methods>
</u_mixed>
EOF

rm -r "${DIR}"
