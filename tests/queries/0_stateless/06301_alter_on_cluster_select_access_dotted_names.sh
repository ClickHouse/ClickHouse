#!/usr/bin/env bash

# The initiator of `ALTER ... ON CLUSTER` does not rely on its copy of the table: the other hosts may have other
# columns. Then a dotted name is checked by its first part, the column it belongs to if it is a subcolumn, and by
# each longer prefix that a grant or a revoke names itself. A name qualified with the table, `t.col`, is also read
# as the column `t` when a grant or a revoke names `t`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Not the database of the test: it may be a `Replicated` one, which refuses `ON CLUSTER` on its hosts.
db="${CLICKHOUSE_DATABASE}_atomic"
user="user06301_${CLICKHOUSE_DATABASE}_$RANDOM"

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE IF EXISTS $db SYNC;
DROP USER IF EXISTS $user;
CREATE DATABASE $db ENGINE = Atomic;
CREATE TABLE $db.n (id UInt64, public String, secret Nested(x String), tup Tuple(s String, p String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.n VALUES (1, 'public_1', ['s1'], ('tup_s1', 'tup_p1'));
CREATE TABLE $db.tt (id UInt64, public String, s String, tt Tuple(s String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.tt VALUES (1, 'public_1', 'column_s1', tuple('subcolumn_s1'));
CREATE TABLE $db.t (id UInt64, public String, c String, \`$db\` Tuple(t Tuple(c String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t VALUES (1, 'public_1', 'column_c1', tuple(tuple('subcolumn_c1')));
CREATE TABLE $db.r (id UInt64, public String, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.r VALUES (1, 'public_1', 'secret_1');
CREATE TABLE $db.$db (id UInt64, public String, hidden String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.$db VALUES (1, 'public_1', 'secret_1');
CREATE USER $user;
GRANT CLUSTER ON *.* TO $user;
GRANT SELECT, ALTER UPDATE, ALTER DELETE ON $db.n TO $user;
REVOKE SELECT(\`secret.x\`, \`tup.s\`) ON $db.n FROM $user;
GRANT SELECT, ALTER UPDATE ON $db.tt TO $user;
REVOKE SELECT(tt) ON $db.tt FROM $user;
GRANT SELECT, ALTER UPDATE ON $db.t TO $user;
REVOKE SELECT(\`$db\`) ON $db.t FROM $user;
GRANT SELECT(secret), ALTER UPDATE ON $db.r TO $user;
GRANT SELECT(id, public), ALTER UPDATE ON $db.$db TO $user;
EOF

# On a table named like its database the right side of `IN`, `IN (hidden)` as `IN (db.hidden)`, is read as a column.
echo "-- denied: a revoked Nested column or subcolumn, a revoked column named like the table or the database"
${CLICKHOUSE_CLIENT} --user "$user" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.$db ON CLUSTER test_shard_localhost UPDATE public = toString('secret_1' IN (hidden)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.n ON CLUSTER test_shard_localhost UPDATE public = toString(secret.x) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.n ON CLUSTER test_shard_localhost DELETE WHERE has(secret.x, 's1'); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.n ON CLUSTER test_shard_localhost UPDATE public = tup.s WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.tt ON CLUSTER test_shard_localhost UPDATE public = tt.s WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ON CLUSTER test_shard_localhost UPDATE public = $db.t.c WHERE 1; -- { serverError ACCESS_DENIED }
EOF

echo "-- allowed: a subcolumn of a granted column, a column qualified with the table under a grant on the column"
${CLICKHOUSE_CLIENT} --user "$user" --distributed_ddl_output_mode none --mutations_sync 2 <<EOF
ALTER TABLE $db.n ON CLUSTER test_shard_localhost UPDATE public = tup.p WHERE 1;
ALTER TABLE $db.r ON CLUSTER test_shard_localhost UPDATE public = r.secret WHERE 1;
EOF
for _ in $(seq 1 300); do
    [ "$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.mutations WHERE database = '$db' AND NOT is_done")" = "0" ] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} --query "SELECT public FROM $db.n"
${CLICKHOUSE_CLIENT} --query "SELECT public FROM $db.r"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
DROP DATABASE IF EXISTS $db SYNC;
EOF
