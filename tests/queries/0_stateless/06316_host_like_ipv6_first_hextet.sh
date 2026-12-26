#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `HOST LIKE` pattern of an IPv6 address must be matched as a subnet whatever its first hextet looks like:
# one to four hexadecimal digits, the wildcard `_` in place of a digit, or the wildcard `%` in place of the hextet.
# Such patterns were taken for host name patterns, which never match, unless the first hextet had exactly four digits.
#
# The test connects from the local host, and the access check sees every loopback address as `::1`,
# that is `0:0:0:0:0:0:0:1`, so the patterns are written against this address.

patterns=(
    # The first hextet has one to four hexadecimal digits.
    '0:0:0:0:0:0:%:1'
    '00:0:0:0:0:0:%:1'
    '000:0:0:0:0:0:%:1'
    '0000:0:0:0:0:0:%:1'
    # The first hextet has the wildcard `_`.
    '_:0:0:0:0:0:0:1'
    '0_:0:0:0:0:0:0:1'
    '_0_0:0:0:0:0:0:0:1'
    # The first hextet is the wildcard `%`.
    '%:0:0:0:0:0:0:1'
    '%:%:0:0:0:0:0:1'
    # The subnet is not wider than the pattern: these do not match `0:0:0:0:0:0:0:1`.
    '0:0:0:0:0:0:%:2'
    '1:0:0:0:0:0:%:1'
    '_:0:0:0:0:0:1:1'
    '1_:0:0:0:0:0:0:1'
    '_1:0:0:0:0:0:0:1'
    '%:0:0:0:0:0:0:2'
    '%:1:0:0:0:0:0:1'
)

user_prefix="user_${CLICKHOUSE_DATABASE}"

create_queries=""
drop_queries=""
for i in "${!patterns[@]}"
do
    create_queries+="CREATE USER ${user_prefix}_${i} IDENTIFIED WITH no_password HOST LIKE '${patterns[$i]}';"
    drop_queries+="DROP USER IF EXISTS ${user_prefix}_${i};"
done

${CLICKHOUSE_CLIENT} --query "${create_queries}"

for i in "${!patterns[@]}"
do
    output=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user_prefix}_${i}" -d "SELECT 'allowed'" 2>&1)
    case "${output}" in
        allowed) result="allowed" ;;
        *AUTHENTICATION_FAILED*) result="denied" ;;
        *) result="${output}" ;;
    esac
    echo "${patterns[$i]} ${result}"
done

${CLICKHOUSE_CLIENT} --query "${drop_queries}"
