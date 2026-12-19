#!/usr/bin/env bash

# A `Buffer` table and a materialized view read their subcolumn `s.size` as the whole column `s` from a target that
# declares a column named `s.size`, so the column-level `SELECT` check on the target is about `s`, not about `s.size`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="$CLICKHOUSE_DATABASE"
user_a="user_06193_a_${db}"
user_b="user_06193_b_${db}"
reader="user_06193_r_${db}"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user_a, $user_b, $reader;
CREATE TABLE dst (id UInt32, s String, \`s.size\` UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO dst VALUES (2, 'abc', 100);
CREATE TABLE buf (id UInt32, s String) ENGINE = Buffer('$db', dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE src (id UInt32, s String) ENGINE = Null;
CREATE USER $user_a, $user_b, $reader;
GRANT SELECT ON $db.buf TO $user_a, $user_b;
GRANT SELECT(id, s) ON $db.dst TO $user_a;
GRANT SELECT(id, \`s.size\`) ON $db.dst TO $user_b;
GRANT SELECT ON $db.src TO $user_a, $user_b;
CREATE MATERIALIZED VIEW mv_a TO dst (id UInt32, s String) DEFINER = $user_a SQL SECURITY DEFINER AS SELECT id, s FROM src;
CREATE MATERIALIZED VIEW mv_b TO dst (id UInt32, s String) DEFINER = $user_b SQL SECURITY DEFINER AS SELECT id, s FROM src;
GRANT SELECT ON $db.mv_a TO $reader;
GRANT SELECT ON $db.mv_b TO $reader;
"

function run_as_user()
{
    local output
    if output=$($CLICKHOUSE_CLIENT --user "$1" -q "$2" 2>&1); then
        echo "OK: $output"
    elif grep -q "ACCESS_DENIED" <<< "$output"; then
        echo "ACCESS_DENIED"
    else
        echo "$output" | grep -o 'Code: [0-9]*' | head -n1
    fi
}

echo "-- Buffer: SELECT(s) on the destination allows s.size, SELECT(s.size) does not"
run_as_user "$user_a" "SELECT s.size, length(s) FROM buf"
run_as_user "$user_b" "SELECT s.size FROM buf"
run_as_user "$user_b" "SELECT length(s) FROM buf SETTINGS optimize_functions_to_subcolumns = 1"

echo "-- materialized view: the same for its definer"
run_as_user "$reader" "SELECT s.size, length(s) FROM mv_a"
run_as_user "$reader" "SELECT s.size FROM mv_b"
run_as_user "$reader" "SELECT length(s) FROM mv_b SETTINGS optimize_functions_to_subcolumns = 1"

$CLICKHOUSE_CLIENT -q "DROP TABLE mv_a; DROP TABLE mv_b; DROP USER $user_a, $user_b, $reader"
