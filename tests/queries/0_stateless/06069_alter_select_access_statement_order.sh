#!/usr/bin/env bash

# The `SELECT` required by the expressions of `ALTER ADD COLUMN` / `MODIFY COLUMN` follows what the statement does:
# a command that does nothing (`ADD COLUMN IF NOT EXISTS` of an existing column, `MODIFY COLUMN IF EXISTS` of a missing
# one) requires nothing, and a column added by an earlier command of the same statement is not checked again, because
# its own expression was.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user06069_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
CREATE USER $user;
CREATE TABLE $db.records (id UInt64, public String, secret String, c String ALIAS secret) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.records (id, public, secret) VALUES (1, 'public_1', 'secret_1');
GRANT SELECT(id, public), ALTER ADD COLUMN, ALTER MODIFY COLUMN ON $db.records TO $user;
EOF

echo "-- allowed: commands that do nothing"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.records ADD COLUMN IF NOT EXISTS c String ALIAS secret;
ALTER TABLE $db.records MODIFY COLUMN IF EXISTS missing String ALIAS secret;
EOF

echo "-- allowed: columns added by earlier commands of the statement"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.records ADD COLUMN a String ALIAS upper(public), ADD COLUMN b String ALIAS concat(a, '!');
ALTER TABLE $db.records ADD COLUMN tup Tuple(x String) DEFAULT tuple(public), ADD COLUMN tx String ALIAS tup.x;
EOF
${CLICKHOUSE_CLIENT} --query "SELECT a, b, tx FROM $db.records"

echo "-- denied: the commands that read secret"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.records ADD COLUMN IF NOT EXISTS d String ALIAS secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN e String ALIAS secret, ADD COLUMN f String ALIAS e; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN g String ALIAS public, ADD COLUMN h String ALIAS concat(g, secret); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records ADD COLUMN i String ALIAS c, ADD COLUMN c2 String ALIAS public; -- { serverError ACCESS_DENIED }
EOF

${CLICKHOUSE_CLIENT} --query "SELECT name, default_kind, default_expression FROM system.columns WHERE database = '$db' AND table = 'records' ORDER BY position"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
DROP TABLE IF EXISTS $db.records;
EOF
