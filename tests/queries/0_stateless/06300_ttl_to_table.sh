#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# ^ no-shared-merge-tree: the rule is run by `StorageMergeTree` and `StorageReplicatedMergeTree` only.

# `TTL ... TO TABLE` moves the partitions whose rows have all expired to another table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_ttl_to_table=1"

# Waits at most 60 seconds for a query to return a value.
function wait_for()
{
    for _ in {1..120}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.5
    done
    echo "Timeout waiting for '$1' to return '$2'"
}

# The destination of the rule, with the database of the test replaced.
function destination()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT replaceOne(extract(create_table_query, 'TO TABLE [^ ]+'), currentDatabase(), 'db')
        FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

echo "the setting is required"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (d Date, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY x;
    CREATE TABLE src (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst;
" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'

echo "expired partitions are moved, to a coarser partition of the destination"
$CLIENT -q "
    CREATE TABLE src (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst;
    SYSTEM STOP MOVES src;
    INSERT INTO src VALUES ('2020-01-01', 1), ('2020-01-02', 2), (today() + 1000, 3);
    SYSTEM START MOVES src;
"
wait_for "SELECT count() FROM dst" 2
$CLICKHOUSE_CLIENT -q "SELECT _partition_id, x FROM dst ORDER BY x; SELECT x FROM src ORDER BY x"

echo "rows inserted later into a moved partition are moved too"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MOVES src; INSERT INTO src VALUES ('2020-01-01', 4); SYSTEM START MOVES src"
wait_for "SELECT count() FROM dst" 3
$CLICKHOUSE_CLIENT -q "SELECT x FROM dst ORDER BY x; SELECT x FROM src ORDER BY x"

echo "a partition with an unexpired row is not moved"
# 202001 has one part with an expired and an unexpired row, 202002 an expired and an unexpired part.
# The partitions are moved in order, so 202003 is moved after them.
$CLIENT -q "
    CREATE TABLE dst_m (d Date, ts DateTime, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY x;
    CREATE TABLE src_m (d Date, ts DateTime, x UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY x
        TTL ts + INTERVAL 1 DAY TO TABLE dst_m;
    SYSTEM STOP MOVES src_m;
    INSERT INTO src_m VALUES ('2020-01-01', '2020-01-01 00:00:00', 1), ('2020-01-02', now() + INTERVAL 1000 DAY, 2);
    INSERT INTO src_m VALUES ('2020-02-01', '2020-02-01 00:00:00', 3);
    INSERT INTO src_m VALUES ('2020-02-02', now() + INTERVAL 1000 DAY, 4);
    INSERT INTO src_m VALUES ('2020-03-01', '2020-03-01 00:00:00', 5);
    SYSTEM START MOVES src_m;
"
wait_for "SELECT has(groupArray(x), 5) FROM dst_m" 1
$CLICKHOUSE_CLIENT -q "SELECT groupArraySorted(10)(x) FROM dst_m; SELECT groupArraySorted(10)(x) FROM src_m"

echo "the destination is bound to the database when the rule is defined"
destination src
$CLICKHOUSE_CLIENT -q "
    SELECT formatQuerySingleLine('CREATE TABLE t (d Date) ENGINE = MergeTree ORDER BY d TTL d TO TABLE db1.t1, d + 1 DELETE');
    SELECT formatQuerySingleLine('CREATE TABLE t (d Date) ENGINE = MergeTree ORDER BY d TTL d TO TABLE \`my db\`.\`t-1\`');
"

echo "ALTER of a table on one disk"
$CLIENT -q "
    CREATE TABLE dst2 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src2 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    INSERT INTO src2 VALUES ('2020-01-01', 1), (today() + 1000, 2);
    SET materialize_ttl_after_modify = 1;
    ALTER TABLE src2 MODIFY TTL d + INTERVAL 1 DAY TO TABLE dst2;
"
wait_for "SELECT count() FROM dst2" 1
$CLICKHOUSE_CLIENT -q "SELECT x FROM dst2; SELECT x FROM src2"
destination src2

echo "refused definitions"
$CLIENT -q "CREATE TABLE bad (d Date) ENGINE = MergeTree ORDER BY d TTL d TO TABLE dst, d + 1 TO TABLE dst2" 2>&1 | grep -o -m1 'BAD_TTL_EXPRESSION'
$CLIENT -q "CREATE TABLE bad (d Date) ENGINE = MergeTree ORDER BY d TTL d TO TABLE bad" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLIENT -q "ALTER TABLE src2 MODIFY TTL d TO TABLE src2" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLIENT -q "CREATE TABLE bad (d Date) ENGINE = MergeTree ORDER BY d TTL d TO TABLE dst SETTINGS leader_election = 1" 2>&1 | grep -o -m1 'has a .TTL ... TO TABLE. rule'

echo "the grants of MOVE PARTITION TO TABLE are required"
user="u_06300_${CLICKHOUSE_DATABASE}"
policy="p_06300_${CLICKHOUSE_DATABASE}"
USER_CLIENT="$CLIENT --user $user"
$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TABLE, ALTER ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    CREATE TABLE dst3 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO $user;
"
CREATE_SRC3="CREATE TABLE src3 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst3"
$USER_CLIENT -q "$CREATE_SRC3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.dst3 TO $user"
$USER_CLIENT -q "$CREATE_SRC3"
$USER_CLIENT -q "ALTER TABLE src3 MODIFY TTL d + INTERVAL 1 DAY TO TABLE dst" 2>&1 | grep -o -m1 'ACCESS_DENIED'
# `SELECT` and `ALTER DELETE` imply `ALTER MOVE PARTITION`.
$CLICKHOUSE_CLIENT -q "REVOKE ALTER MOVE PARTITION, ALTER DELETE ON ${CLICKHOUSE_DATABASE}.* FROM $user"
$USER_CLIENT -q "ALTER TABLE src3 MODIFY TTL d + INTERVAL 3 DAY TO TABLE dst3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$USER_CLIENT -q "CREATE TABLE src5 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "GRANT ALTER MOVE PARTITION, ALTER DELETE ON ${CLICKHOUSE_DATABASE}.* TO $user"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.src3 FROM $user; REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.src6 FROM $user"
$USER_CLIENT -q "ALTER TABLE src3 MODIFY TTL d + INTERVAL 4 DAY TO TABLE dst3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$USER_CLIENT -q "CREATE TABLE src6 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.src3 TO $user"
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY $policy ON ${CLICKHOUSE_DATABASE}.src3 FOR SELECT USING x > 0 TO $user"
$USER_CLIENT -q "ALTER TABLE src3 MODIFY TTL d + INTERVAL 2 DAY TO TABLE dst3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY ${policy}_create ON ${CLICKHOUSE_DATABASE}.src4 FOR SELECT USING x > 0 TO $user"
$USER_CLIENT -q "CREATE TABLE src4 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst3" 2>&1 | grep -o -m1 'ACCESS_DENIED'
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_ttl')"
$CLIENT -q "
    CREATE TABLE src_bk1 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst;
    CREATE TABLE src_bk3 (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst3;
    BACKUP TABLE ${CLICKHOUSE_DATABASE}.src_bk1, TABLE ${CLICKHOUSE_DATABASE}.src_bk3 TO $backup SETTINGS structure_only = 1 FORMAT Null;
"
$CLICKHOUSE_CLIENT -q "GRANT READ ON DISK TO $user"
$USER_CLIENT -q "RESTORE TABLE ${CLICKHOUSE_DATABASE}.src_bk1 AS ${CLICKHOUSE_DATABASE}.src_rs1 FROM $backup SETTINGS restore_replace_external_engines_to_null = 1 FORMAT Null" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$USER_CLIENT -q "RESTORE TABLE ${CLICKHOUSE_DATABASE}.src_bk3 AS ${CLICKHOUSE_DATABASE}.src_rs2 FROM $backup SETTINGS restore_replace_external_engines_to_null = 1 FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT 'restored with the grants', count() FROM system.tables WHERE database = currentDatabase() AND name = 'src_rs2'"
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY ${policy}_restore ON ${CLICKHOUSE_DATABASE}.src_rs3 FOR SELECT USING x > 0 TO $user"
$USER_CLIENT -q "RESTORE TABLE ${CLICKHOUSE_DATABASE}.src_bk3 AS ${CLICKHOUSE_DATABASE}.src_rs3 FROM $backup FORMAT Null" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY $policy ON ${CLICKHOUSE_DATABASE}.src3; DROP ROW POLICY ${policy}_create ON ${CLICKHOUSE_DATABASE}.src4; DROP ROW POLICY ${policy}_restore ON ${CLICKHOUSE_DATABASE}.src_rs3; DROP USER $user"

echo "RENAME of the source keeps the destination"
$CLICKHOUSE_CLIENT -q "RENAME TABLE src TO src_renamed"
destination src_renamed

echo "an unqualified destination is bound to the current database, not to the database of the source"
$CLIENT -q "
    CREATE DATABASE ${CLICKHOUSE_DATABASE_1};
    CREATE TABLE dst_db (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE ${CLICKHOUSE_DATABASE_1}.dst_db (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE ${CLICKHOUSE_DATABASE_1}.src_create (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst_db;
    CREATE TABLE ${CLICKHOUSE_DATABASE_1}.src_alter (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    ALTER TABLE ${CLICKHOUSE_DATABASE_1}.src_alter MODIFY TTL d + INTERVAL 1 DAY TO TABLE dst_db;
    INSERT INTO ${CLICKHOUSE_DATABASE_1}.src_create VALUES ('2020-01-01', 1);
    INSERT INTO ${CLICKHOUSE_DATABASE_1}.src_alter VALUES ('2020-01-01', 2);
"
wait_for "SELECT count() FROM ${CLICKHOUSE_DATABASE_1}.src_create" 0
wait_for "SELECT count() FROM ${CLICKHOUSE_DATABASE_1}.src_alter" 0
$CLICKHOUSE_CLIENT -q "
    SELECT 'current database', groupArraySorted(10)(x) FROM dst_db;
    SELECT 'database of the source', groupArraySorted(10)(x) FROM ${CLICKHOUSE_DATABASE_1}.dst_db;
    DROP DATABASE ${CLICKHOUSE_DATABASE_1};
    DROP TABLE dst_db;
"

echo "RESTORE of both tables under new names binds the rule to the new destination"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_ttl_renamed')"
$CLIENT -q "
    CREATE TABLE dst_bk (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src_bk (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst_bk;
    BACKUP TABLE src_bk, TABLE dst_bk TO $backup SETTINGS structure_only = 1 FORMAT Null;
    RESTORE TABLE src_bk AS src_bk_new, TABLE dst_bk AS dst_bk_new FROM $backup FORMAT Null;
    INSERT INTO src_bk_new VALUES ('2020-01-01', 1);
"
destination src_bk_new
wait_for "SELECT count() FROM src_bk_new" 0
$CLICKHOUSE_CLIENT -q "
    SELECT 'new destination', groupArraySorted(10)(x) FROM dst_bk_new;
    SELECT 'old destination', groupArraySorted(10)(x) FROM dst_bk;
    DROP TABLE src_bk; DROP TABLE dst_bk; DROP TABLE src_bk_new; DROP TABLE dst_bk_new;
"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE src_renamed; DROP TABLE src_m; DROP TABLE src2; DROP TABLE src3; DROP TABLE src_bk1; DROP TABLE src_bk3; DROP TABLE src_rs2;
    DROP TABLE dst; DROP TABLE dst_m; DROP TABLE dst2; DROP TABLE dst3;
"
