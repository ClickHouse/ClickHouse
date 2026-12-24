#!/usr/bin/env bash

# A column expression (`DEFAULT`, `MATERIALIZED`, `ALIAS`, column `TTL`) set by `ALTER ADD/MODIFY COLUMN` requires
# `SELECT` on every column it reads, otherwise `public ALIAS secret` exposes `secret`. A column added by an earlier
# command of the same statement is not checked: it does not exist yet, and its own expression is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user05829_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
CREATE USER $user;
CREATE TABLE $db.records (id UInt64, d Date, public String, secret String, t Tuple(a String, b String), c String ALIAS secret) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.records (id, d, public, secret, t) VALUES (1, '2100-01-01', 'public_1', 'secret_1', ('a_1', 'b_1'));
GRANT SELECT(id, public), ALTER MODIFY COLUMN(public), ALTER ADD COLUMN ON $db.records TO $user;
EOF

echo "-- denied: expressions reading columns without SELECT"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.records MODIFY COLUMN public String ALIAS secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records MODIFY COLUMN public String DEFAULT concat(public, secret); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records MODIFY COLUMN public String MATERIALIZED upper(secret); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records MODIFY COLUMN public String TTL d + INTERVAL 1 DAY; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN c1 String DEFAULT arrayStringConcat(arrayMap(x -> concat(x, secret), [public])); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN c2 String ALIAS t.a; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN c3 String ALIAS public, ADD COLUMN c4 String ALIAS concat(c3, secret); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN c5 String ALIAS c; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN IF NOT EXISTS c String ALIAS secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records MODIFY COLUMN public String ALIAS concat((toString(id) AS secret), secret); -- { serverError ACCESS_DENIED }
SELECT public FROM $db.records;
EOF

echo "-- allowed: granted columns, lambda parameters, columns added by the same statement"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.records ADD COLUMN a1 String ALIAS arrayStringConcat(arrayMap(x -> upper(x), [public]));
ALTER TABLE $db.records ADD COLUMN a2 String DEFAULT concat(public, toString(id)), ADD COLUMN a3 String ALIAS concat(a2, '!');
ALTER TABLE $db.records ADD COLUMN tup Tuple(x String) DEFAULT tuple(public), ADD COLUMN a4 String ALIAS tup.x;
EOF
${CLICKHOUSE_CLIENT} --query "SELECT a1, a2, a3, a4 FROM $db.records"

echo "-- allowed: a grant on the subcolumn, which is checked by its own name"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(\`t.a\`) ON $db.records TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --query "ALTER TABLE $db.records ADD COLUMN a5 String ALIAS t.a"
${CLICKHOUSE_CLIENT} --query "SELECT a5 FROM $db.records"

echo "-- allowed after GRANT SELECT(secret)"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret) ON $db.records TO $user"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.records MODIFY COLUMN public String ALIAS secret;
SELECT public FROM $db.records;
EOF

${CLICKHOUSE_CLIENT} --query "SELECT name, default_kind, default_expression FROM system.columns WHERE database = '$db' AND table = 'records' ORDER BY position"

# `hidden.s` is no subcolumn of the table as it is, but the earlier command makes it one, so the column `hidden` is read.
echo "-- denied: a field that an earlier command of the statement adds to a revoked column"
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.schema (id UInt64, public String, hidden Tuple(p String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.schema VALUES (1, 'public_1', tuple('hidden_1'));
GRANT SELECT, ALTER MODIFY COLUMN, ALTER ADD COLUMN ON $db.schema TO $user;
REVOKE SELECT(hidden) ON $db.schema FROM $user;
EOF
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.schema MODIFY COLUMN hidden Tuple(s String), ADD COLUMN leak String ALIAS hidden.s; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "SELECT hidden.p FROM $db.schema"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
DROP TABLE IF EXISTS $db.records;
DROP TABLE IF EXISTS $db.schema;
EOF
