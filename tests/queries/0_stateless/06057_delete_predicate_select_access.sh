#!/usr/bin/env bash

# The predicate of `ALTER DELETE` and `DELETE FROM` decides which rows disappear, so whoever can read the remaining
# rows learns it: it requires `SELECT` on every column it reads, like the predicate of `UPDATE`.
# A table on the right side of `IN` is not a column of the mutated table and does not require `SELECT` on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user06057_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
CREATE USER $user;
CREATE TABLE $db.records (id UInt64, public String, secret String)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.records VALUES (1, 'public_1', 'secret_1'), (2, 'public_2', 'secret_2'), (3, 'public_3', 'secret_3'), (4, 'public_4', 'secret_4');
CREATE TABLE $db.ids (k UInt64) ENGINE = Set;
INSERT INTO $db.ids VALUES (3);
GRANT SELECT(id, public), ALTER DELETE, ALTER UPDATE ON $db.records TO $user;
GRANT SELECT ON $db.ids TO $user;
EOF

echo "-- denied: a predicate reading a column without SELECT"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.records DELETE WHERE secret = 'secret_1'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records UPDATE _row_exists = 0 WHERE secret = 'secret_1'; -- { serverError ACCESS_DENIED }
DELETE FROM $db.records WHERE secret = 'secret_1'; -- { serverError ACCESS_DENIED }
DELETE FROM $db.records WHERE secret = 'secret_1' SETTINGS enable_lightweight_update = 1, lightweight_delete_mode = 'lightweight_update_force'; -- { serverError ACCESS_DENIED }
DELETE FROM $db.records WHERE records.secret = 'secret_1'; -- { serverError ACCESS_DENIED }
DELETE FROM $db.records WHERE (toString(id) AS secret) != '' AND secret = 'secret_1' SETTINGS enable_lightweight_update = 1, lightweight_delete_mode = 'lightweight_update_force', prefer_column_name_to_alias = 1; -- { serverError ACCESS_DENIED }
EOF

# `IN (hidden)` is `IN (db.hidden)` in a mutation. On a table named like its database that is read as the column
# `hidden` of the table `db` when no table `db.hidden` exists, and `db.hidden` is also the subcolumn of a column `db`.
same="${CLICKHOUSE_DATABASE}_same"
echo "-- denied: the right side of IN read as a column of a table named like its database"
${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE IF EXISTS $same SYNC;
CREATE DATABASE $same;
CREATE TABLE $same.$same (id UInt64, public String, hidden String)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $same.$same VALUES (1, 'public_1', 'secret_1'), (2, 'public_2', 'secret_2');
CREATE TABLE $same.t (id UInt64, public String, $same Tuple(hidden String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $same.t VALUES (1, 'public_1', tuple('secret_1'));
GRANT SELECT(id, public), ALTER UPDATE, ALTER DELETE ON $same.$same TO $user;
GRANT SELECT(id, public), ALTER UPDATE ON $same.t TO $user;
EOF
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $same.$same UPDATE public = toString('secret_1' IN (hidden)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $same.$same DELETE WHERE 'secret_2' IN (hidden); -- { serverError ACCESS_DENIED }
UPDATE $same.$same SET public = toString('secret_1' IN (hidden)) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $same.$same WHERE 'secret_2' IN (hidden); -- { serverError ACCESS_DENIED }
ALTER TABLE $same.t UPDATE public = toString('secret_1' IN (hidden)) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

echo "-- data unchanged"
${CLICKHOUSE_CLIENT} --query "SELECT id, public FROM $db.records ORDER BY id"
${CLICKHOUSE_CLIENT} --query "SELECT id, public FROM $same.$same ORDER BY id"

echo "-- allowed: a table on the right side of IN, granted columns qualified with the table"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.records UPDATE public = records.public WHERE $db.records.id = 1;
ALTER TABLE $db.records UPDATE public = 'updated' WHERE id IN ids;
UPDATE $db.records SET public = concat(public, '_lw') WHERE id IN $db.ids SETTINGS enable_lightweight_update = 1;
SELECT id, public FROM $db.records ORDER BY id;
DELETE FROM $db.records WHERE id IN ids;
ALTER TABLE $db.records DELETE WHERE id IN $db.ids OR id = 4;
SELECT id, public FROM $db.records ORDER BY id;
EOF

echo "-- allowed after GRANT SELECT(secret)"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret) ON $db.records TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
DELETE FROM $db.records WHERE secret = 'secret_1';
SELECT id, public FROM $db.records ORDER BY id;
EOF

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
DROP TABLE IF EXISTS $db.records;
DROP TABLE IF EXISTS $db.ids;
DROP DATABASE IF EXISTS $same SYNC;
EOF
