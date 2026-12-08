#!/usr/bin/env bash
# Tags: long, no-replicated-database, no-async-insert

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh


user="user03631_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO $db.test_table VALUES ('foo');

DROP USER IF EXISTS $user;
CREATE USER $user;
GRANT SELECT, CREATE, INSERT ON $db.test_buffer TO $user;
GRANT TABLE ENGINE ON Buffer TO $user;
-- Creating the buffer without a column list infers the structure from the destination, which needs
-- SHOW COLUMNS on it. The read and write checks asserted below require SELECT and INSERT instead.
GRANT SHOW COLUMNS ON $db.test_table TO $user;
EOF

${CLICKHOUSE_CLIENT} --user $user --query "CREATE TABLE $db.test_buffer ENGINE = Buffer($db, test_table, 1, 10, 100, 10000, 1000000, 10000000, 100000000)"
(( $(${CLICKHOUSE_CLIENT} --user $user --query "SELECT * FROM $db.test_buffer" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"
(( $(${CLICKHOUSE_CLIENT} --user $user --query "INSERT INTO $db.test_buffer VALUES ('bar')" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $db.test_table TO $user"
${CLICKHOUSE_CLIENT} --user $user --query "SELECT * FROM $db.test_buffer"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_2 (s String, secret String) ENGINE = MergeTree ORDER BY s;
INSERT INTO $db.test_table_2 VALUES ('foo', 'classified');
CREATE TABLE $db.test_buffer_2 (s String, secret String, x String DEFAULT secret)
    ENGINE = Buffer($db, test_table_2, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_2 TO $user;
GRANT SELECT(s, x) ON $db.test_table_2 TO $user;
EOF
# `x` is missing in the destination and its default reads `secret`, which the user may not read there.
(( $(${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_2" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT s FROM $db.test_buffer_2"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret) ON $db.test_table_2 TO $user"
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_2"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_3 (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO $db.test_table_3 VALUES ('foo');
CREATE TABLE $db.test_buffer_3 (s String, x UInt8 DEFAULT 0)
    ENGINE = Buffer($db, test_table_3, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_3 TO $user;
GRANT SELECT(x) ON $db.test_table_3 TO $user;
EOF
# Only `x` is read and the destination lacks it, so the row count comes from a destination column the user may not read.
(( $(${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_3" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(s) ON $db.test_table_3 TO $user"
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_3"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_4 (allowed String, secret UInt8) ENGINE = MergeTree ORDER BY allowed;
INSERT INTO $db.test_table_4 VALUES ('foo', 1);
CREATE TABLE $db.test_alias_4 ENGINE = Alias(currentDatabase(), 'test_table_4');
CREATE TABLE $db.test_buffer_4 (allowed String, x UInt8 DEFAULT 0)
    ENGINE = Buffer($db, test_alias_4, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_4 TO $user;
GRANT SELECT(allowed, x) ON $db.test_alias_4 TO $user;
GRANT SELECT(allowed) ON $db.test_table_4 TO $user;

CREATE TABLE $db.test_table_5 (k UInt32, n Nested(a UInt8, c UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.test_table_5 VALUES (1, [1, 2], [3, 4]);
CREATE TABLE $db.test_buffer_5 (k UInt32, n Nested(a UInt8, b UInt8, c UInt8))
    ENGINE = Buffer($db, test_table_5, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_5 TO $user;
GRANT SELECT(\`n.b\`, \`n.c\`) ON $db.test_table_5 TO $user;
EOF
# The row count and the sizes of `n.b` are read from destination columns the user may read.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_4"
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT n.b FROM $db.test_buffer_5"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_6 (k UInt32, t Tuple(a UInt32, b String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.test_table_6 VALUES (1, (7, 'foo'));
CREATE TABLE $db.test_buffer_6 (k UInt32, t Tuple(a UInt32, b String), x UInt32 DEFAULT t.a)
    ENGINE = Buffer($db, test_table_6, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_6 TO $user;
GRANT SELECT(k, t, x) ON $db.test_table_6 TO $user;
EOF
# The default of `x` reads the subcolumn `t.a`, which the grant on `t` covers.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_6"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_7 (k UInt32, j JSON) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.test_table_7 VALUES (1, '{"a": 5}');
CREATE TABLE $db.test_alias_7 ENGINE = Alias(currentDatabase(), 'test_table_7');
CREATE TABLE $db.test_buffer_7 (k UInt32, j JSON, x UInt8 DEFAULT 0)
    ENGINE = Buffer($db, test_alias_7, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_7 TO $user;
GRANT SELECT(\`j.a\`, x) ON $db.test_alias_7 TO $user;
GRANT SELECT(\`j.a\`) ON $db.test_table_7 TO $user;
EOF
# A grant on the path `j.a` alone is enough to read the row count.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT x FROM $db.test_buffer_7"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_8 (k UInt32, \`n.a\` Array(UInt8), \`n.c\` String) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.test_table_8 VALUES (1, [1, 2], '[3,4]');
CREATE TABLE $db.test_buffer_8 (k UInt32, n Nested(a UInt8, b UInt8, c UInt8))
    ENGINE = Buffer($db, test_table_8, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_8 TO $user;
GRANT SELECT(\`n.b\`, \`n.c\`) ON $db.test_table_8 TO $user;
EOF
# The sizes of `n.b` come from `n.c`, the member the user may read, though the destination stores it as `String`.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT n.b FROM $db.test_buffer_8"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_9 (k UInt32, arr String, secret Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.test_table_9 VALUES (1, '[1,2,3]', [4, 5]);
CREATE TABLE $db.test_buffer_9 (k UInt32, arr Array(UInt8) DEFAULT secret, secret Array(UInt8))
    ENGINE = Buffer($db, test_table_9, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_9 TO $user;
GRANT SELECT(k, \`arr.size0\`) ON $db.test_table_9 TO $user;
EOF
# The destination has `arr` but not `arr.size0`, which takes the default of its type, so the default of `arr` is not read.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT k, ignore(arr.size0) FROM $db.test_buffer_9"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_table_10 (k UInt32, t Tuple(a String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.test_table_10 VALUES (1, tuple('secret'));
CREATE TABLE $db.test_buffer_10 (k UInt32, t Tuple(a String),
    x UInt64 DEFAULT arraySum(arrayMap(t -> t.a + 1, CAST([tuple(1), tuple(2)], 'Array(Tuple(a UInt8))'))),
    y UInt64 DEFAULT length((CAST(tuple([1, 2]), 'Tuple(a Array(UInt8))') AS t).a) + length(t.a),
    z UInt64 DEFAULT arraySum(arrayMap(v -> length(t) + length([1, 2] AS t), [1])))
    ENGINE = Buffer($db, test_table_10, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_10 TO $user;
GRANT SELECT(k, x, y, z) ON $db.test_table_10 TO $user;
EOF
# `t.a` in the defaults is the field of the lambda argument `t` or of the alias `t`, not the column the user may not read.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT k, x FROM $db.test_buffer_10"
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT k, y FROM $db.test_buffer_10"
# With prefer_column_name_to_alias = 1 the alias `t` in the lambda body still comes before the column `t`.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT k, z FROM $db.test_buffer_10 SETTINGS prefer_column_name_to_alias = 1"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.test_buffer_11 (k UInt32, t Tuple(a String),
    w UInt64 DEFAULT arraySum(arrayMap(v -> length(t) + length([1, 2] AS t), [1]) AS t))
    ENGINE = Buffer($db, test_table_10, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT ON $db.test_buffer_11 TO $user;
GRANT SELECT(k, w) ON $db.test_table_10 TO $user;
EOF
# The alias `t` of the lambda's result does not hide the alias `t` in its body.
${CLICKHOUSE_CLIENT} --user $user --send_logs_level=error --query "SELECT k, w FROM $db.test_buffer_11 SETTINGS prefer_column_name_to_alias = 1"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user"
