#!/usr/bin/env bash

# A column-level grant on a source column must authorize only the outputs of `mergeTreeIndex` computed from it: a key
# expression needs its input columns, the marks columns need all physical columns, and the generated `part_name`,
# `mark_number` and `rows_in_granule` are not authorized by real columns with the same names.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06155_${CLICKHOUSE_DATABASE}"
user2="user2_06155_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user, $user2;
CREATE TABLE mt_marks (k UInt64, secret String, \`secret.mark\` UInt64, a Array(UInt64), \`a.size0\` UInt64, s LowCardinality(String), n Nested(x UInt64, y UInt64))
    ENGINE = MergeTree ORDER BY k SETTINGS substream_naming_version = 'basic';
INSERT INTO mt_marks VALUES (1, 'abc', 424242, [1, 2], 7, 'v', [1], [2]);
CREATE TABLE mt_key (k UInt64, email String) ENGINE = MergeTree ORDER BY lower(email);
INSERT INTO mt_key VALUES (1, 'Alice@Example.com');
CREATE TABLE mt_key2 (k UInt64, email String) ENGINE = MergeTree ORDER BY (k, lower(email));
INSERT INTO mt_key2 VALUES (1, 'x@y');
CREATE TABLE mt_key3 (k UInt64, a String, b String, c String) ENGINE = MergeTree ORDER BY concat(a, b);
INSERT INTO mt_key3 VALUES (1, 'x', 'y', 'z');
CREATE TABLE mt_key_sub (k UInt64, t Tuple(a UInt64, b String)) ENGINE = MergeTree ORDER BY t.a;
INSERT INTO mt_key_sub VALUES (1, (5, 'x'));
CREATE TABLE mt_virt (k UInt64, part_name String, mark_number UInt64, rows_in_granule UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO mt_virt VALUES (1, 'P', 7, 9), (2, 'P', 7, 9), (3, 'P', 7, 9);
CREATE USER $user;
CREATE USER $user2;
GRANT SELECT(k, \`secret.mark\`, \`a.size0\`) ON $CLICKHOUSE_DATABASE.mt_marks TO $user;
GRANT SELECT(k) ON $CLICKHOUSE_DATABASE.mt_key TO $user2;
GRANT SELECT(k) ON $CLICKHOUSE_DATABASE.mt_key2 TO $user;
GRANT SELECT(k) ON $CLICKHOUSE_DATABASE.mt_virt TO $user;
GRANT SELECT(part_name) ON $CLICKHOUSE_DATABASE.mt_virt TO $user2;
GRANT SELECT(a) ON $CLICKHOUSE_DATABASE.mt_key3 TO $user2;
GRANT SELECT(b) ON $CLICKHOUSE_DATABASE.mt_key3 TO $user;
GRANT SELECT(\`t.a\`) ON $CLICKHOUSE_DATABASE.mt_key_sub TO $user;
GRANT SELECT(k) ON $CLICKHOUSE_DATABASE.mt_key_sub TO $user2;
"

function run_as()
{
    local output
    if output=$($CLICKHOUSE_CLIENT --user "$1" -q "$2" 2>&1); then
        if [ -z "$output" ]; then echo "OK"; else echo "OK: $output"; fi
    elif grep -q "ACCESS_DENIED" <<< "$output"; then
        echo "ACCESS_DENIED"
    else
        echo "$output" | grep -o 'Code: [0-9]*' | head -n1
    fi
}

function marks()
{
    run_as "$user" "SELECT \`$1\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_marks', with_marks = 1) FORMAT Null"
}

echo "-- marks need all physical columns, not a column whose name matches the stream"
for stream in 'secret.mark' 'secret%2Emark.mark' 'a.size0.mark' 'a%2Esize0.mark' 's.dict.mark' 'n.size0.mark' 'k.mark'; do
    echo "$stream: $(marks "$stream")"
done
run_as "$user" "SELECT DISTINCT k FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_marks', with_marks = 1)"

$CLICKHOUSE_CLIENT -q "GRANT SELECT(secret, a, s, \`n.x\`, \`n.y\`) ON $CLICKHOUSE_DATABASE.mt_marks TO $user"

echo "-- column-level grants on all physical columns cover every marks column"
for stream in 'secret.mark' 'secret%2Emark.mark' 'a.size0.mark' 'a%2Esize0.mark' 's.dict.mark' 'n.size0.mark' 'k.mark'; do
    echo "$stream: $(marks "$stream")"
done
run_as "$user" "SELECT * FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_marks', with_marks = 1) FORMAT Null"

echo "-- a key expression needs the columns it is computed from"
run_as "$user2" "SELECT DISTINCT \`lower(email)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key')"
$CLICKHOUSE_CLIENT -q "ALTER TABLE mt_key ADD COLUMN \`lower(email)\` String SETTINGS allow_suspicious_indices = 1; GRANT SELECT(k, \`lower(email)\`) ON $CLICKHOUSE_DATABASE.mt_key TO $user"
run_as "$user" "SELECT DISTINCT \`lower(email)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key')"
run_as "$user2" "SELECT DISTINCT \`lower(email)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key')"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(email) ON $CLICKHOUSE_DATABASE.mt_key TO $user"
run_as "$user" "SELECT DISTINCT \`lower(email)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key')"
run_as "$user" "SELECT DISTINCT k FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key2')"
run_as "$user" "SELECT \`lower(email)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key2') FORMAT Null"
run_as "$user2" "SELECT DISTINCT \`concat(a, b)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key3')"
run_as "$user" "SELECT DISTINCT \`concat(a, b)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key3')"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(a) ON $CLICKHOUSE_DATABASE.mt_key3 TO $user"
run_as "$user" "SELECT DISTINCT \`concat(a, b)\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key3')"
run_as "$user" "SELECT DISTINCT \`t.a\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key_sub')"
run_as "$user2" "SELECT DISTINCT \`t.a\` FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_key_sub')"

echo "-- the generated part and granule columns are not authorized by real columns with the same names"
run_as "$user" "SELECT DISTINCT splitByChar('_', part_name)[1] FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virt')"
run_as "$user" "SELECT sum(rows_in_granule) FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virt')"
run_as "$user" "SELECT min(mark_number) FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virt')"
run_as "$user2" "SELECT DISTINCT splitByChar('_', part_name)[1] FROM mergeTreeIndex('$CLICKHOUSE_DATABASE', 'mt_virt')"

$CLICKHOUSE_CLIENT -q "DROP USER $user, $user2"
