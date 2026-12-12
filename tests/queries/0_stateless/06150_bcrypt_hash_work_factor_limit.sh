#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: bcrypt needs OpenSSL, which the fast test build does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The work factor of bcrypt hashes in `CREATE USER` and `ALTER USER` is limited by the server setting `max_bcrypt_workfactor`
# (16 by default), because checking a password costs 2^workfactor iterations. The test never logs in with a high work factor.

USER="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
SALT_AND_HASH='CCCCCCCCCCCCCCCCCCCCC.E5YPO9kmyuRGyh0XouQYb4YMJKvyOeW'

function create_user()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER}"
    ${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER} IDENTIFIED WITH bcrypt_hash BY '$1'" 2>&1 | grep -o -m1 -E 'BAD_ARGUMENTS|greater than the maximum 16' | tr '\n' ' '
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.users WHERE name = '${USER}'"
}

echo '-- CREATE USER with bcrypt_hash'
for work_factor in 04 12 16 17 31; do
    echo -n "${work_factor}: "
    create_user "\$2a\$${work_factor}\$${SALT_AND_HASH}"
done

echo '-- the same hash with zero padding'
echo -n "31: "
create_user "\$2b\$31\$${SALT_AND_HASH}\\0\\0\\0\\0"

echo '-- ALTER USER'
create_user "\$2a\$04\$${SALT_AND_HASH}"
${CLICKHOUSE_CLIENT} -q "ALTER USER ${USER} IDENTIFIED WITH bcrypt_hash BY '\$2a\$31\$${SALT_AND_HASH}'" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "ALTER USER ${USER} ADD IDENTIFIED WITH bcrypt_hash BY '\$2y\$20\$${SALT_AND_HASH}'" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "ALTER USER ${USER} ADD IDENTIFIED WITH bcrypt_hash BY '\$2y\$05\$${SALT_AND_HASH}'"
${CLICKHOUSE_CLIENT} -q "SELECT auth_type FROM system.users WHERE name = '${USER}'"

echo '-- bcrypt_password with the default bcrypt_workfactor'
${CLICKHOUSE_CLIENT} -q "DROP USER ${USER}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER} IDENTIFIED WITH bcrypt_password BY 'some password'"
${CLICKHOUSE_CLIENT} --user "${USER}" --password 'some password' -q "SELECT 'OK'"
${CLICKHOUSE_CLIENT} --user "${USER}" --password 'wrong password' -q "SELECT 'OK'" 2>&1 | grep -o -m1 'AUTHENTICATION_FAILED'

${CLICKHOUSE_CLIENT} -q "DROP USER ${USER}"
