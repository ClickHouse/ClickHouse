#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: bcrypt needs OpenSSL, which the fast test build does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Logins with known hashes of Openwall `crypt_blowfish` and OpenBSD `bcrypt`. The variants `$2a$`, `$2b$`, `$2x$` and `$2y$`
# differ in how they treat bytes with the high bit set.

USER="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function create_user()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER}"
    ${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER} IDENTIFIED WITH bcrypt_hash BY '$1'"
}

function login()
{
    ${CLICKHOUSE_CLIENT} --user "${USER}" --password "$1" -q "SELECT 'OK'" 2>&1 | grep -o -m1 -E '^OK$|AUTHENTICATION_FAILED'
}

echo '-- $2a$'
create_user '$2a$05$CCCCCCCCCCCCCCCCCCCCC.E5YPO9kmyuRGyh0XouQYb4YMJKvyOeW'
login 'U*U'
login 'U*U*'

echo '-- $2b$ with bytes with the high bit set'
create_user '$2b$05$/OK.fbVrR/bpIqNJ5ianF.CE5elHaaO4EbggVDjb8P19RukzXSM3e'
login $'\xff\xff\xa3'
login $'\xa3'

echo '-- $2y$ is the same as $2b$'
create_user '$2y$05$/OK.fbVrR/bpIqNJ5ianF.Sa7shbm4.OzKpvFnX1pQLmQW96oUlCq'
login $'\xa3'
login $'\xff\xff\xa3'

echo '-- $2x$ emulates the sign extension bug'
create_user '$2x$05$/OK.fbVrR/bpIqNJ5ianF.CE5elHaaO4EbggVDjb8P19RukzXSM3e'
login $'\xa3'
login $'\xff\xff\xa3'
login $'\xa4'

echo '-- $2a$ does not accept the passwords that collide with $2x$'
create_user '$2y$05$/OK.fbVrR/bpIqNJ5ianF.o./n25XVfn6oAPaUvHe.Csk4zRfsYPi'
login $'\xff\xa334\xff\xff\xff\xa3345'
create_user '$2a$05$/OK.fbVrR/bpIqNJ5ianF.o./n25XVfn6oAPaUvHe.Csk4zRfsYPi'
login $'\xff\xa334\xff\xff\xff\xa3345'
create_user '$2a$05$/OK.fbVrR/bpIqNJ5ianF.ZC1JEJ8Z4gPfpe1JOr/oyPXTWl9EFd.'
login $'\xff\xa334\xff\xff\xff\xa3345'

echo '-- only the first 72 bytes of a password matter'
create_user '$2a$05$abcdefghijklmnopqrstuu5s2v8.iXieOjg/.AySBTTZIIVFJeBui'
login '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789chars after 72 are ignored'
login '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789'
login '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ012345678'

${CLICKHOUSE_CLIENT} -q "DROP USER ${USER}"
