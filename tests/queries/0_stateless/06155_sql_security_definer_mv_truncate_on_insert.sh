#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: uses S3
# Tag no-replicated-database: creates users, settings profiles and grants

# A user who may only insert into the source of a SQL SECURITY DEFINER/NONE materialized view must not
# make the write into its target replace the data already there: the truncate settings of that write
# come from the definer, not from the inserter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
owner="owner_${CLICKHOUSE_TEST_UNIQUE_NAME}"
owner_c="owner_c_${CLICKHOUSE_TEST_UNIQUE_NAME}"
attacker="attacker_${CLICKHOUSE_TEST_UNIQUE_NAME}"
refresher="refresher_${CLICKHOUSE_TEST_UNIQUE_NAME}"
profile_c="profile_c_${CLICKHOUSE_TEST_UNIQUE_NAME}"
profile_e="profile_e_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $owner, $owner_c, $attacker, $refresher;
DROP SETTINGS PROFILE IF EXISTS $profile_c, $profile_e;
CREATE USER $owner, $owner_c, $attacker, $refresher;
CREATE SETTINGS PROFILE $profile_c SETTINGS engine_file_truncate_on_insert = 1 TO $owner_c;
CREATE SETTINGS PROFILE $profile_e SETTINGS engine_file_truncate_on_insert = 1 TO $refresher;

CREATE TABLE $db.src_a (x String) ENGINE = MergeTree ORDER BY ();
CREATE TABLE $db.victim_a (x String) ENGINE = File(TSV);
INSERT INTO $db.victim_a VALUES ('ROW_1'), ('ROW_2');
CREATE MATERIALIZED VIEW $db.mv_a TO $db.victim_a DEFINER = $owner SQL SECURITY DEFINER AS SELECT x FROM $db.src_a;

CREATE TABLE $db.src_b (x String) ENGINE = MergeTree ORDER BY ();
CREATE TABLE $db.victim_b (x String) ENGINE = S3(s3_conn, filename = '${db}/victim_b.tsv', format = 'TSV');
INSERT INTO $db.victim_b VALUES ('S3_ROW');
CREATE MATERIALIZED VIEW $db.mv_b TO $db.victim_b DEFINER = $owner SQL SECURITY DEFINER AS SELECT x FROM $db.src_b;

CREATE TABLE $db.src_c (x String) ENGINE = MergeTree ORDER BY ();
CREATE TABLE $db.victim_c (x String) ENGINE = File(TSV);
INSERT INTO $db.victim_c VALUES ('OLD');
CREATE MATERIALIZED VIEW $db.mv_c TO $db.victim_c DEFINER = $owner_c SQL SECURITY DEFINER AS SELECT x FROM $db.src_c;

CREATE TABLE $db.src_d (x UInt8) ENGINE = MergeTree ORDER BY ();
CREATE TABLE $db.res_d (kind String, f UInt8, s UInt8, a UInt8, h UInt8, p UInt8) ENGINE = MergeTree ORDER BY kind;
CREATE MATERIALIZED VIEW $db.mv_d_definer TO $db.res_d DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
    SELECT 'definer' AS kind, getSetting('engine_file_truncate_on_insert') AS f, getSetting('s3_truncate_on_insert') AS s,
        getSetting('azure_truncate_on_insert') AS a, getSetting('hdfs_truncate_on_insert') AS h,
        getSetting('cluster_table_function_pushed_down_filter') = 'x' AS p
    FROM $db.src_d;
CREATE MATERIALIZED VIEW $db.mv_d_none TO $db.res_d SQL SECURITY NONE AS
    SELECT 'none' AS kind, getSetting('engine_file_truncate_on_insert') AS f, getSetting('s3_truncate_on_insert') AS s,
        getSetting('azure_truncate_on_insert') AS a, getSetting('hdfs_truncate_on_insert') AS h,
        getSetting('cluster_table_function_pushed_down_filter') = 'x' AS p
    FROM $db.src_d;
-- No SQL SECURITY clause: the body runs in the context of the inserter, so it must see the inserter's values.
CREATE MATERIALIZED VIEW $db.mv_d_empty TO $db.res_d AS
    SELECT 'empty' AS kind, getSetting('engine_file_truncate_on_insert') AS f, getSetting('s3_truncate_on_insert') AS s,
        getSetting('azure_truncate_on_insert') AS a, getSetting('hdfs_truncate_on_insert') AS h,
        getSetting('cluster_table_function_pushed_down_filter') = 'x' AS p
    FROM $db.src_d;

CREATE TABLE $db.src_e (x String) ENGINE = MergeTree ORDER BY ();
CREATE TABLE $db.victim_e (x String) ENGINE = File(TSV);
INSERT INTO $db.victim_e VALUES ('E_OLD');
CREATE MATERIALIZED VIEW $db.mv_e TO $db.victim_e DEFINER = $owner SQL SECURITY DEFINER AS SELECT x FROM $db.src_e;

GRANT SELECT ON $db.src_a TO $owner;
GRANT SELECT ON $db.src_b TO $owner;
GRANT SELECT ON $db.src_e TO $owner;
GRANT INSERT ON $db.victim_a TO $owner;
GRANT INSERT ON $db.victim_b TO $owner;
GRANT INSERT ON $db.victim_e TO $owner;
GRANT SELECT ON $db.src_c TO $owner_c;
GRANT INSERT ON $db.victim_c TO $owner_c;
GRANT INSERT ON $db.src_a TO $attacker;
GRANT INSERT ON $db.src_b TO $attacker;
GRANT INSERT ON $db.src_c TO $attacker;
GRANT DROP TABLE, CREATE TABLE, SELECT, INSERT ON $db.* TO $refresher;

CREATE MATERIALIZED VIEW $db.rmv_e REFRESH EVERY 1 YEAR APPEND TO $db.src_e EMPTY DEFINER = $refresher SQL SECURITY DEFINER AS
    SELECT 'E_NEW' AS x;
EOF

echo "--- File target ---"
${CLICKHOUSE_CLIENT} --user "$attacker" -q "INSERT INTO $db.victim_a VALUES ('DIRECT')" 2>&1 | grep -o -m1 'ACCESS_DENIED'
${CLICKHOUSE_CLIENT} --user "$attacker" -q "INSERT INTO $db.src_a VALUES ('NORMAL')"
${CLICKHOUSE_CLIENT} --user "$attacker" -q "INSERT INTO $db.src_a SETTINGS engine_file_truncate_on_insert = 1 VALUES ('TRUNC')"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.victim_a ORDER BY x"

echo "--- S3 target ---"
${CLICKHOUSE_CLIENT} --user "$attacker" -q "INSERT INTO $db.src_b SETTINGS s3_truncate_on_insert = 1 VALUES ('TRUNC')" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.victim_b ORDER BY x"

echo "--- the profile of the definer still applies ---"
${CLICKHOUSE_CLIENT} --user "$attacker" -q "INSERT INTO $db.src_c VALUES ('NEW')"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.victim_c ORDER BY x"

echo "--- settings seen by the body ---"
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO $db.src_d SETTINGS engine_file_truncate_on_insert = 1, s3_truncate_on_insert = 1, azure_truncate_on_insert = 1,
        hdfs_truncate_on_insert = 1, cluster_table_function_pushed_down_filter = 'x'
    VALUES (1)"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM $db.res_d ORDER BY kind"

echo "--- refresh appending into the source ---"
${CLICKHOUSE_CLIENT} -q "SYSTEM REFRESH VIEW $db.rmv_e"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT VIEW $db.rmv_e"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.victim_e ORDER BY x"

${CLICKHOUSE_CLIENT} <<EOF
DROP TABLE $db.rmv_e;
DROP TABLE $db.mv_a;
DROP TABLE $db.mv_b;
DROP TABLE $db.mv_c;
DROP TABLE $db.mv_d_definer;
DROP TABLE $db.mv_d_none;
DROP TABLE $db.mv_d_empty;
DROP TABLE $db.mv_e;
DROP USER $owner, $owner_c, $attacker, $refresher;
DROP SETTINGS PROFILE $profile_c, $profile_e;
EOF
