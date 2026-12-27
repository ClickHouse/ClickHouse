#!/usr/bin/env bash

# Every lambda is a scope of its own, so two lambdas of one expression may give the same alias to different expressions.
# The statements that require `SELECT` on the columns they read accept such an expression, as `SELECT` does, and a column
# named like the alias still requires `SELECT`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user06443_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}
# Not the database of the test for `ON CLUSTER`: it may be a `Replicated` one, which refuses `ON CLUSTER` on its hosts.
atomic="${CLICKHOUSE_DATABASE}_atomic"

# The row `id` has `a = [id]` and `b = [10 * id]`. The predicate is true for the row `$1` only, and for no row when either
# `y` is taken from the other lambda (for `$1` > 1).
function predicate()
{
    echo "arrayExists(x -> (x + 1 AS y) > $1 AND y < $(($1 + 2)), a) AND arrayExists(x -> (x * 2 AS y) < $((20 * $1 + 10)) AND y > $((20 * $1 - 10)), b)"
}

${CLICKHOUSE_CLIENT} <<SQL
DROP USER IF EXISTS $user;
DROP DATABASE IF EXISTS $atomic SYNC;
CREATE USER $user;
CREATE DATABASE $atomic ENGINE = Atomic;
CREATE TABLE $db.t (id UInt32, a Array(UInt32), b Array(UInt32), v UInt32, secret UInt32)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.t SELECT number AS id, [id], [id * 10], 0, id FROM numbers(1, 12);
CREATE TABLE $atomic.t (id UInt32, a Array(UInt32), b Array(UInt32), v UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO $atomic.t SELECT number AS id, [id], [id * 10], 0 FROM numbers(1, 3);
GRANT SELECT(id, a, b, v), ALTER UPDATE, ALTER DELETE ON $db.t TO $user;
SQL

echo "-- UPDATE and DELETE: rows 2, 3, 4, 7, 8 updated, rows 5, 6 deleted"
${CLICKHOUSE_CLIENT} --mutations_sync 2 <<SQL
ALTER TABLE $db.t UPDATE v = 2 WHERE $(predicate 2);
ALTER TABLE $db.t UPDATE v = arrayMap(x -> (x + 1 AS y) + y, a)[1] + arrayMap(x -> (x * 2 AS y) + y, b)[1] WHERE id = 3;
UPDATE $db.t SET v = 4 WHERE $(predicate 4) SETTINGS enable_lightweight_update = 1;
DELETE FROM $db.t WHERE $(predicate 5);
ALTER TABLE $db.t DELETE WHERE $(predicate 6);
ALTER TABLE $db.t UPDATE v = 7 WHERE arrayExists(x -> (x + 1 AS y) > 7 AND y < 9 AND arrayExists(z -> (z * 2 AS y) < 150 AND y > 130, b), a);
ALTER TABLE $db.t UPDATE v = 8 WHERE (id + 1 AS y) > 8 AND arrayExists(x -> (x * 2 AS y) < 170 AND y > 150, b) AND y < 10;
SELECT id, v FROM $db.t ORDER BY id;
SQL

echo "-- DEFAULT of a column"
${CLICKHOUSE_CLIENT} <<SQL
ALTER TABLE $db.t ADD COLUMN c UInt32 DEFAULT arrayMap(x -> (x + 1 AS y) + y, a)[1] + arrayMap(x -> (x * 2 AS y) + y, b)[1];
SELECT id, c FROM $db.t WHERE id < 4 ORDER BY id;
ALTER TABLE $db.t MODIFY COLUMN c UInt32 DEFAULT arrayMap(x -> (x + 2 AS y) + y, a)[1] + arrayMap(x -> (x * 3 AS y) + y, b)[1];
SELECT id, c FROM $db.t WHERE id < 4 ORDER BY id;
SQL

echo "-- ON CLUSTER: row 2 updated"
${CLICKHOUSE_CLIENT} --mutations_sync 2 --distributed_ddl_output_mode none <<SQL
ALTER TABLE $atomic.t ON CLUSTER test_shard_localhost UPDATE v = 2 WHERE $(predicate 2);
SELECT id, v FROM $atomic.t ORDER BY id;
SQL

echo "-- allowed: the alias is not a column, row 9 updated"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<SQL
ALTER TABLE $db.t UPDATE v = 9 WHERE arrayExists(x -> (x + 1 AS y) = 10, a) AND arrayExists(x -> (x * 2 AS y) = 180, b);
SELECT id, v FROM $db.t WHERE id > 8 ORDER BY id;
SQL

echo "-- denied: the name of the alias, outside the lambdas, is a column without SELECT"
secret_predicate="arrayExists(x -> (x + 1 AS secret) > 0, a) AND arrayExists(x -> (x * 2 AS secret) > 0, b) AND secret = 10"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<SQL
ALTER TABLE $db.t UPDATE v = 10 WHERE $secret_predicate; -- { serverError ACCESS_DENIED }
UPDATE $db.t SET v = 10 WHERE $secret_predicate SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $db.t WHERE $secret_predicate; -- { serverError ACCESS_DENIED }
SELECT id, v FROM $db.t WHERE id > 8 ORDER BY id;
SQL

${CLICKHOUSE_CLIENT} <<SQL
DROP USER IF EXISTS $user;
DROP TABLE IF EXISTS $db.t;
DROP DATABASE IF EXISTS $atomic SYNC;
SQL
