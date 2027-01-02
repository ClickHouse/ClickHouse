#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# Tag no-shared-merge-tree: the order of the queries relies on a `RENAME COLUMN` that waits for a mutation and holds the lock of the table

# `ALTER` checks access before it waits for the lock of the table. The columns or the name of the table may change meanwhile, so it checks again under the lock.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Not the database of the test: a `Replicated` one runs the queries one after another.
db="${CLICKHOUSE_DATABASE}_atomic"
user="user_${CLICKHOUSE_DATABASE}"

# Waits until an `ALTER` of the table cannot get a lock, and fails with an error that has `$1` in it.
function wait_for_lock()
{
    for _ in {1..600}; do
        ${CLICKHOUSE_CLIENT} --lock_acquire_timeout 0 --query "ALTER TABLE $db.t MODIFY COMMENT ''" 2>&1 | grep -q "$1" && return
        sleep 0.1
    done
    echo "The lock is not taken: $1"
}

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE IF EXISTS $db SYNC;
DROP USER IF EXISTS $user;
CREATE DATABASE $db ENGINE = Atomic;
CREATE USER $user;
GRANT SELECT(id, n, y), ALTER ADD COLUMN, ALTER COMMENT COLUMN, ALTER UPDATE, ALTER DELETE ON $db.t TO $user;
EOF

echo "-- a column that reads another column than at the first check"
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t (id UInt64, n Tuple(x String), secret String, v UInt8, old_name UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t VALUES (1, tuple('public'), 'hidden', 0, 0);
SYSTEM STOP MERGES $db.t;
ALTER TABLE $db.t UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
EOF
rename_id="rename_${CLICKHOUSE_DATABASE}_$RANDOM"
${CLICKHOUSE_CLIENT} --query_id "$rename_id" --query "ALTER TABLE $db.t RENAME COLUMN old_name TO new_name" >/dev/null 2>&1 &
wait_for_lock DEADLOCK_AVOIDED
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $db.t DROP COLUMN n, ADD COLUMN \`n.x\` String DEFAULT secret" &
wait_for_lock "DDL guard"
${CLICKHOUSE_CLIENT} --user "$user" --query "ALTER TABLE $db.t ADD COLUMN y String ALIAS n.x" 2>&1 | grep -o -m1 "ACCESS_DENIED" &
for _ in {1..600}; do
    [ "$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.processes WHERE user = '$user' AND elapsed > 1")" = 1 ] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} --query "KILL QUERY WHERE query_id = '$rename_id' SYNC FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES $db.t"
wait
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(name) FROM system.columns WHERE database = '$db' AND table = 't' AND name IN ('n', 'n.x', 'y')"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT y FROM $db.t" 2>&1 | grep -oE -m1 "UNKNOWN_IDENTIFIER|hidden"
${CLICKHOUSE_CLIENT} --query "DROP TABLE $db.t SYNC"

echo "-- the table is renamed while a mutation of the statement runs"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE $db.t (id UInt64, n Tuple(x String)) ENGINE = MergeTree ORDER BY id; INSERT INTO $db.t VALUES (1, tuple('public')); SYSTEM STOP MERGES $db.t"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 --query "ALTER TABLE $db.t DELETE WHERE id = 100, ADD COLUMN y String ALIAS n.x" 2>&1 | grep -o -m1 "ACCESS_DENIED" &
for _ in {1..600}; do
    [ "$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.mutations WHERE database = '$db' AND NOT is_done")" = 1 ] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} --query "RENAME TABLE $db.t TO $db.renamed; SYSTEM START MERGES $db.renamed"
wait
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(name) FROM system.columns WHERE database = '$db' AND table = 'renamed'"
${CLICKHOUSE_CLIENT} --query "DROP TABLE $db.renamed SYNC"

echo "-- allowed: a mutation reads a column of the same statement, and the statement goes on"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE $db.t (id UInt64, n String) ENGINE = MergeTree ORDER BY id; INSERT INTO $db.t VALUES (1, 'old')"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 --query "ALTER TABLE $db.t ADD COLUMN z String DEFAULT 'new', UPDATE n = z WHERE 1, COMMENT COLUMN id 'c'"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT n FROM $db.t"

echo "-- refused: a command after the mutation reads such a column, which exists by then"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 --query "ALTER TABLE $db.t ADD COLUMN w String DEFAULT 'new', UPDATE n = w WHERE 1, ADD COLUMN y String ALIAS w" 2>&1 | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(name) FROM system.columns WHERE database = '$db' AND table = 't'"
${CLICKHOUSE_CLIENT} --query "DROP TABLE $db.t SYNC"

echo "-- the table is renamed while the statement waits for a mutation of the table"
${CLICKHOUSE_CLIENT} <<EOF
GRANT SELECT, ALTER RENAME COLUMN ON $db.t TO $user;
CREATE TABLE $db.t (id UInt64, v UInt8, n String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t VALUES (1, 0, 'x');
SYSTEM STOP MERGES $db.t;
ALTER TABLE $db.t UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
EOF
${CLICKHOUSE_CLIENT} --user "$user" --query "ALTER TABLE $db.t RENAME COLUMN n TO y" 2>&1 | grep -o -m1 "CANNOT_ASSIGN_ALTER" &
wait_for_lock DEADLOCK_AVOIDED
${CLICKHOUSE_CLIENT} --query "RENAME TABLE $db.t TO $db.renamed; SYSTEM START MERGES $db.renamed"
wait
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(name) FROM system.columns WHERE database = '$db' AND table = 'renamed'"
${CLICKHOUSE_CLIENT} --query "DROP TABLE $db.renamed SYNC"

${CLICKHOUSE_CLIENT} --query "DROP DATABASE $db SYNC; DROP USER $user"
