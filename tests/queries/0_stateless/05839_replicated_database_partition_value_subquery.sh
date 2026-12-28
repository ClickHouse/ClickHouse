#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A partition value may be an expression, e.g. with a scalar subquery, which is evaluated where the command is executed. The
# other replicas of a `Replicated` database execute an `ALTER` without the user, and after the queries queued before it, so
# such a value is refused there, and only a literal is replicated.

db_r="${CLICKHOUSE_DATABASE}_r"
db_s="${CLICKHOUSE_DATABASE}_s"
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db_r} SYNC"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db_s} SYNC"
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none <<EOF
CREATE DATABASE ${db_s} ENGINE = Atomic;
CREATE DATABASE ${db_r} ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${db_r}', 's1', 'r1');
CREATE TABLE ${db_s}.secret (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO ${db_s}.secret VALUES (2);
CREATE TABLE ${db_s}.victim (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO ${db_s}.victim VALUES (1);
CREATE TABLE ${db_r}.src (p UInt8, v String) ENGINE = MergeTree PARTITION BY p ORDER BY v;
CREATE TABLE ${db_r}.dst (p UInt8, v String) ENGINE = MergeTree PARTITION BY p ORDER BY v;
CREATE TABLE ${db_r}.other (p UInt8, v String) ENGINE = MergeTree PARTITION BY p ORDER BY v;
INSERT INTO ${db_r}.src VALUES (1, 'src_1'), (2, 'src_2'), (3, 'src_3');
INSERT INTO ${db_r}.other VALUES (2, 'other_2');
CREATE USER ${user};
GRANT ALTER MOVE PARTITION, ALTER DELETE, ALTER ADD COLUMN, ALTER MODIFY TTL, INSERT, SELECT ON ${db_r}.src TO ${user};
GRANT INSERT, SELECT ON ${db_r}.dst TO ${user};
GRANT SELECT ON ${db_r}.other TO ${user};
EOF

error_as_user()
{
    ${CLICKHOUSE_CLIENT} --user "${user}" --query "$1" 2>&1 | grep -o -m1 -E "ACCESS_DENIED|NOT_IMPLEMENTED"
}

partitions()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT groupArray(p) FROM (SELECT DISTINCT p FROM ${db_r}.$1 ORDER BY p)"
}

echo "-- a value that is not a literal is refused, also with SELECT on the table that it reads"
error_as_user "ALTER TABLE ${db_r}.src MOVE PARTITION tuple((SELECT p FROM ${db_s}.secret LIMIT 1)) TO TABLE ${db_r}.dst"
# Two partition commands of different kinds, which a `Replicated` database replicates.
error_as_user "ALTER TABLE ${db_r}.src REPLACE PARTITION tuple((SELECT p FROM ${db_s}.secret LIMIT 1)) FROM ${db_r}.other, DROP PARTITION 3"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${db_s}.secret TO ${user}"
error_as_user "ALTER TABLE ${db_r}.src MOVE PARTITION tuple((SELECT p FROM ${db_s}.secret LIMIT 1)) TO TABLE ${db_r}.dst"
error_as_user "ALTER TABLE ${db_r}.src DELETE IN PARTITION tuple((SELECT p FROM ${db_s}.secret LIMIT 1)) WHERE 1"
error_as_user "ALTER TABLE ${db_r}.src MOVE PARTITION tuple(toUInt8(1) + 1) TO TABLE ${db_r}.dst"
partitions src
partitions dst

echo "-- a literal is replicated as it is"
${CLICKHOUSE_CLIENT} --user "${user}" --distributed_ddl_output_mode none --query "ALTER TABLE ${db_r}.src MOVE PARTITION 2 TO TABLE ${db_r}.dst" && echo "OK"
partitions src
partitions dst
${CLICKHOUSE_CLIENT} --query "
    SELECT countIf(value LIKE '%MOVE PARTITION 2 TO TABLE%'), countIf(value LIKE '%secret%')
    FROM system.zookeeper WHERE path = '/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${db_r}/log'"

echo "-- also in a lightweight DELETE and UPDATE"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none --query "
    CREATE TABLE ${db_r}.lightweight (p UInt8, v String) ENGINE = MergeTree PARTITION BY p ORDER BY v
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"
${CLICKHOUSE_CLIENT} --query "DELETE FROM ${db_r}.lightweight IN PARTITION tuple(toUInt8(1) + 1) WHERE 1" 2>&1 | grep -o -m1 "is not a literal"
${CLICKHOUSE_CLIENT} --query "UPDATE ${db_r}.lightweight SET v = 'z' IN PARTITION tuple(toUInt8(1) + 1) WHERE 1" 2>&1 | grep -o -m1 "is not a literal"

echo "-- a typed literal, here of a partition of a source table with another partition key"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none <<SQL
CREATE TABLE ${db_r}.daily (d Date, v String) ENGINE = MergeTree PARTITION BY d ORDER BY v;
CREATE TABLE ${db_r}.monthly (d Date, v String) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY v;
INSERT INTO ${db_r}.daily VALUES ('2024-01-01', 'a'), ('2024-01-02', 'b');
ALTER TABLE ${db_r}.monthly ATTACH PARTITION tuple(toDate('2024-01-01')) FROM ${db_r}.daily, DROP PARTITION 999999;
SQL
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(v) FROM (SELECT v FROM ${db_r}.monthly ORDER BY v)"

echo "-- an ALTER of the structure"
${CLICKHOUSE_CLIENT} --user "${user}" --distributed_ddl_output_mode none --query "ALTER TABLE ${db_r}.src ADD COLUMN c UInt8" && echo "OK"
${CLICKHOUSE_CLIENT} --query "SELECT name FROM system.columns WHERE database = '${db_r}' AND table = 'src' ORDER BY position"

echo "-- an ALTER that reads a table when it is executed, here in its TTL, is executed as the user on this replica"
error_as_user "ALTER TABLE ${db_r}.src MODIFY TTL toDateTime(p) + INTERVAL 1 DAY DELETE WHERE p IN (SELECT p FROM ${db_s}.victim)"
${CLICKHOUSE_CLIENT} --query "SELECT create_table_query LIKE '%victim%' FROM system.tables WHERE database = '${db_r}' AND name = 'src'"
