#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: in a `Replicated` database a table definition is not checked against the user who runs the query

# `CREATE TABLE` must not read a file or a table that the user cannot read through a key or TTL expression.
# With the `READ ON FILE` grant, `file` is still not allowed in such expressions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_05813_${CLICKHOUSE_DATABASE}"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
CREATE USER $user;
GRANT CREATE TABLE ON $db.* TO $user;
GRANT TABLE ENGINE ON MergeTree TO $user;
CREATE TABLE victim (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x PARTITION BY toUInt8(file('05813.txt')); -- { serverError NOT_IMPLEMENTED }
EOF

${CLICKHOUSE_CLIENT} --user $user <<EOF
CREATE TABLE t0 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t1 (x UInt64) ENGINE = MergeTree ORDER BY x PARTITION BY toUInt8(file('05813.txt')); -- { serverError ACCESS_DENIED }
CREATE TABLE t2 (x UInt64, d DateTime) ENGINE = MergeTree ORDER BY x TTL d + INTERVAL 1 DAY DELETE WHERE x = (SELECT id FROM $db.victim); -- { serverError ACCESS_DENIED }
EOF

${CLICKHOUSE_CLIENT} --query "DROP USER $user"
