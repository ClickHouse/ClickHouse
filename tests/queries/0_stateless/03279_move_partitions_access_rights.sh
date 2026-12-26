#!/usr/bin/env bash
# Tags: no-replicated-database, no-random-detach
# no-random-detach: test uses limited permissions

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh


user1="user03279_1_${CLICKHOUSE_DATABASE}_$RANDOM"
user2="user03247_2_${CLICKHOUSE_DATABASE}_$RANDOM"
user3="user03279_3_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}


${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user1, $user2, $user3;

CREATE TABLE $db.test_table1 (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id;
CREATE TABLE $db.test_table2 (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id;

INSERT INTO $db.test_table1 VALUES (1, 1);
INSERT INTO $db.test_table1 VALUES (2, 2);
INSERT INTO $db.test_table1 VALUES (3, 3);

CREATE USER $user1, $user2, $user3;
GRANT ALTER MOVE PARTITION ON $db.test_table1 TO $user1;
GRANT SELECT, ALTER DELETE ON $db.test_table1 TO $user2;
GRANT SELECT, ALTER MOVE PARTITION ON $db.test_table1 TO $user3;
REVOKE SELECT(v) ON $db.test_table1 FROM $user3;
GRANT INSERT ON *.* TO $user1, $user2, $user3;
EOF

echo "-- without SELECT"
${CLICKHOUSE_CLIENT} --user "$user1" --query "ALTER TABLE $db.test_table1 MOVE PARTITION 1 TO TABLE $db.test_table2;" 2>&1 | grep -o -m1 "ACCESS_DENIED"

echo "-- without SELECT on a column"
${CLICKHOUSE_CLIENT} --user "$user3" --query "ALTER TABLE $db.test_table1 MOVE PARTITION 1 TO TABLE $db.test_table2;" 2>&1 | grep -o -m1 "ACCESS_DENIED"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $db.test_table1 TO $user1"
echo "-- with SELECT"
${CLICKHOUSE_CLIENT} --user "$user1" --query "ALTER TABLE $db.test_table1 MOVE PARTITION 1 TO TABLE $db.test_table2;" && echo "OK"

echo "-- SELECT and ALTER DELETE"
${CLICKHOUSE_CLIENT} --user "$user2" --query "ALTER TABLE $db.test_table1 MOVE PARTITION 2 TO TABLE $db.test_table2;" && echo "OK"

${CLICKHOUSE_CLIENT} --query "SELECT 'src', groupArray(id) FROM (SELECT id FROM $db.test_table1 ORDER BY id)"
${CLICKHOUSE_CLIENT} --query "SELECT 'dst', groupArray(id) FROM (SELECT id FROM $db.test_table2 ORDER BY id)"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user1, $user2, $user3";
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS $db.test_table1, $db.test_table2";
