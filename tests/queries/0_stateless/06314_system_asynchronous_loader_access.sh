#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db_hid="${CLICKHOUSE_DATABASE}_hid"
u="u_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
DROP DATABASE IF EXISTS ${db_hid};
CREATE DATABASE ${db_hid} ENGINE = Atomic;
DROP USER IF EXISTS ${u}_part, ${u}_tables, ${u}_revoked, ${u}_all;
CREATE USER ${u}_part, ${u}_tables, ${u}_revoked, ${u}_all IDENTIFIED WITH no_password;
GRANT SELECT ON system.asynchronous_loader TO ${u}_part, ${u}_tables, ${u}_revoked, ${u}_all;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${u}_part;
GRANT SHOW TABLES ON *.* TO ${u}_tables;
GRANT SHOW ON *.* TO ${u}_revoked;
REVOKE SHOW ON ${db_hid}.* FROM ${u}_revoked;
GRANT SHOW ON *.* TO ${u}_all;
"

for user in part tables revoked all; do
    echo "$user" "$($CLICKHOUSE_CLIENT --user "${u}_${user}" -q "SELECT count() > 0, countIf(position(job, '${db_hid}') > 0) > 0 FROM system.asynchronous_loader")"
done

$CLICKHOUSE_CLIENT -m -q "
DROP USER ${u}_part, ${u}_tables, ${u}_revoked, ${u}_all;
DROP DATABASE ${db_hid};
"
