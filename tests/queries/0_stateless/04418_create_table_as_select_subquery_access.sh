#!/usr/bin/env bash
# Tags: no-replicated-database, zookeeper
# Tag no-replicated-database: the fix under test is for `Atomic` databases only
# Test for https://github.com/ClickHouse/ClickHouse/issues/26746
# A `CREATE TABLE ... AS SELECT` that is denied because the user lacks SELECT on a table referenced
# by a subquery must not leave an empty orphan table behind. Before the fix the table was created
# first and the access check happened only during the populating INSERT SELECT, so the access error
# left the table in place and a retry reported `TABLE_ALREADY_EXISTS` instead of the access error.
#
# The fix (for Atomic databases) creates the table under a temporary name, runs the populating
# INSERT SELECT into it, and only then atomically publishes it under the final name with a RENAME. If
# the SELECT is denied (or fails for any other reason) the temporary table is dropped, so no orphan is
# left behind and the access check is done by the real INSERT SELECT (column-aware, and covering IN /
# scalar subqueries). Both forms are checked: the column list inferred from the SELECT, and an explicit
# column list -- both route through the same temporary-table path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

# t2 has an extra, unused column so that the success path below can grant access to only the
# referenced column (y). This proves the up-front check is column-aware and would reject the
# old whole-table SELECT pre-check, which would deny a valid column-level grant.
${CLICKHOUSE_CLIENT} --query "
DROP USER IF EXISTS ${user};
CREATE TABLE t0 (y Int) ENGINE = Memory;
CREATE TABLE t1 (y Int) ENGINE = Memory;
CREATE TABLE t2 (y Int, z Int) ENGINE = Memory;
INSERT INTO t0 VALUES (1), (2), (3);
INSERT INTO t1 VALUES (1), (2);
INSERT INTO t2 VALUES (1, 10);
CREATE USER ${user} IDENTIFIED WITH plaintext_password BY '${user}';
GRANT TABLE ENGINE ON Memory TO ${user};
GRANT CREATE TABLE, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t0 TO ${user};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t1 TO ${user};
"

# The hosts of `ON CLUSTER` populate the table without the user, so the initiator authorizes the populate.
# The hosts resolve bare names in the server's default database, so every table below is qualified.
db=${CLICKHOUSE_DATABASE}
udf="f_${CLICKHOUSE_TEST_UNIQUE_NAME}"
${CLICKHOUSE_CLIENT} --query "
CREATE FUNCTION ${udf} AS (v) -> v IN (SELECT y FROM ${db}.t2 WHERE y < 2);
GRANT CLUSTER ON *.* TO ${user};
GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
CREATE TABLE ${db}.s2 (y Int, z Int) ENGINE = Set; INSERT INTO ${db}.s2 VALUES (1, 10); GRANT SELECT(y) ON ${db}.s2 TO ${user};
CREATE TABLE ${db}.t_rp (y Int) ENGINE = Memory; INSERT INTO ${db}.t_rp VALUES (1), (2); GRANT SELECT ON ${db}.t_rp TO ${user};
CREATE ROW POLICY rp_${CLICKHOUSE_TEST_UNIQUE_NAME} ON ${db}.t_rp FOR SELECT USING y = 1 TO ${user};
"

# The denied table t2 is referenced only from a nested WHERE-IN subquery, never in a FROM position.
inferred_query="CREATE TABLE dst ENGINE = Memory AS SELECT * FROM t0 WHERE y IN (SELECT y FROM t1 WHERE y IN (SELECT y FROM t2 WHERE y < 2))"
# Same SELECT, but the destination columns are given explicitly. This goes through the column-list code path.
explicit_query="CREATE TABLE dst_explicit (y Int) ENGINE = Memory AS SELECT y FROM t0 WHERE y IN (SELECT y FROM t1 WHERE y IN (SELECT y FROM t2 WHERE y < 2))"

# The temporary-table fix is analyzer-independent, but force the analyzer on for a deterministic profile.
client=(${CLICKHOUSE_CLIENT} --user "${user}" --password "${user}")

check_denied()
{
    local label="$1" query="$2" table="$3"
    echo "-- [${label}] denied because of missing SELECT on t2 (referenced in a WHERE-IN subquery):"
    "${client[@]}" --query "${query}" 2>&1 | grep -Fo "ACCESS_DENIED" | uniq
    echo "-- [${label}] the denied query must not leave an orphan table:"
    ${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${table}"
    echo "-- [${label}] a retry must still be ACCESS_DENIED, not TABLE_ALREADY_EXISTS:"
    "${client[@]}" --query "${query}" 2>&1 | grep -Fo "ACCESS_DENIED" | uniq
}

check_denied "inferred columns" "${inferred_query}" "dst"
check_denied "explicit columns" "${explicit_query}" "dst_explicit"

# `CREATE TABLE IF NOT EXISTS dst ... AS SELECT` for a table that already exists is a no-op: the
# temporary-table path sees the target already exists and returns early, so the populating INSERT SELECT
# never runs, the SELECT is not executed and access to t2 must not be required. The statement must
# succeed and leave the existing table untouched, not raise ACCESS_DENIED for the no-op.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE dst_noop (y Int) ENGINE = Memory; INSERT INTO dst_noop VALUES (42);"
# Capture both the exit status and the output. Asserting the exit status is 0 (not merely that the
# output has no ACCESS_DENIED) is what proves the no-op succeeds: any other failure -- e.g.
# TABLE_ALREADY_EXISTS or an analysis error -- also produces empty `grep` output and would otherwise
# pass silently. The ACCESS_DENIED check is kept as a separate assertion.
noop_output=$("${client[@]}" --query "CREATE TABLE IF NOT EXISTS dst_noop (y Int) ENGINE = Memory AS SELECT y FROM t0 WHERE y IN (SELECT y FROM t2 WHERE y < 2)" 2>&1)
noop_status=$?
echo "-- [if not exists, table exists] no-op must succeed even though t2 is denied:"
if [ "${noop_status}" -eq 0 ]; then echo "succeeded"; else echo "FAILED (exit ${noop_status}): ${noop_output}"; fi
echo "-- [if not exists, table exists] and the no-op must not raise ACCESS_DENIED:"
echo -n "${noop_output}" | grep -Fo "ACCESS_DENIED" | uniq
echo "-- [if not exists, table exists] the existing table must be left unchanged:"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM dst_noop"

# But IF NOT EXISTS for a table that does not yet exist must still be denied (the orphan-table fix still
# applies in that case), and must not leave an empty table behind.
echo "-- [if not exists, table missing] still denied because of missing SELECT on t2:"
"${client[@]}" --query "CREATE TABLE IF NOT EXISTS dst_ine (y Int) ENGINE = Memory AS SELECT y FROM t0 WHERE y IN (SELECT y FROM t2 WHERE y < 2)" 2>&1 | grep -Fo "ACCESS_DENIED" | uniq
echo "-- [if not exists, table missing] the denied query must not leave an orphan table:"
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE dst_ine"

oc_inferred_query="CREATE TABLE ${db}.dst_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT * FROM ${db}.t0 WHERE y IN (SELECT y FROM ${db}.t1 WHERE y IN (SELECT y FROM ${db}.t2 WHERE y < 2))"
oc_explicit_query="CREATE TABLE ${db}.dst_explicit_oc ON CLUSTER test_shard_localhost (y Int) ENGINE = Memory AS SELECT y FROM ${db}.t0 WHERE y IN (SELECT y FROM ${db}.t1 WHERE y IN (SELECT y FROM ${db}.t2 WHERE y < 2))"
oc_from_query="CREATE TABLE ${db}.dst_from_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT * FROM (SELECT y FROM ${db}.t0 WHERE y IN (SELECT y FROM ${db}.t2 WHERE y < 2))"
oc_source_query="CREATE TABLE ${db}.dst_src_oc ON CLUSTER test_shard_localhost (y Int) ENGINE = Memory AS SELECT y FROM ${db}.t2"
oc_udf_query="CREATE TABLE ${db}.dst_udf_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT y FROM ${db}.t0 WHERE ${udf}(y)"
oc_correlated_query="CREATE TABLE ${db}.dst_corr_oc ON CLUSTER test_shard_localhost (y Int) ENGINE = Memory AS SELECT y FROM ${db}.t0 WHERE EXISTS (SELECT 1 FROM ${db}.t2 WHERE t2.y = t0.y)"
oc_recursive_query="CREATE TABLE ${db}.dst_rec_oc ON CLUSTER test_shard_localhost (n Int) ENGINE = Memory AS WITH RECURSIVE r AS (SELECT y AS n FROM ${db}.t2 WHERE y < 2 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r"
oc_set_query="CREATE TABLE ${db}.dst_set_oc ON CLUSTER test_shard_localhost (y Int) ENGINE = Memory AS SELECT y FROM ${db}.t0 WHERE y IN (SELECT y FROM ${db}.t1 WHERE (y, toInt32(10)) IN ${db}.s2)"
oc_scalar_query="CREATE TABLE ${db}.dst_scalar_oc ON CLUSTER test_shard_localhost (c UInt64) ENGINE = Memory AS SELECT (SELECT count() FROM ${db}.t1 WHERE y IN (SELECT y FROM ${db}.t2 WHERE y < 2)) AS c"
oc_array_scalar_query="CREATE TABLE ${db}.dst_ascalar_oc ON CLUSTER test_shard_localhost (a Array(Int32)) ENGINE = Memory AS SELECT (SELECT groupArray(y) FROM ${db}.t1 WHERE y IN (SELECT y FROM ${db}.t2 WHERE y < 2)) AS a"
oc_view_query="CREATE TABLE ${db}.dst_view_oc ON CLUSTER test_shard_localhost (y Int) ENGINE = Memory AS SELECT y FROM view(SELECT y FROM (SELECT y FROM ${db}.t2 WHERE y < 2))"
oc_vip_query="CREATE TABLE ${db}.dst_vip_oc ON CLUSTER test_shard_localhost (y Int) ENGINE = Memory AS SELECT y FROM viewIfPermitted(SELECT y FROM ${db}.t2 WHERE y < 2 ELSE null('y Int'))"

check_denied "on cluster, inferred columns" "${oc_inferred_query}" "dst_oc"
check_denied "on cluster, explicit columns" "${oc_explicit_query}" "dst_explicit_oc"
check_denied "on cluster, IN inside a FROM subquery" "${oc_from_query}" "dst_from_oc"
check_denied "on cluster, explicit columns, t2 in FROM" "${oc_source_query}" "dst_src_oc"
check_denied "on cluster, IN inside a SQL UDF" "${oc_udf_query}" "dst_udf_oc"
check_denied "on cluster, correlated EXISTS" "${oc_correlated_query}" "dst_corr_oc"
check_denied "on cluster, recursive CTE" "${oc_recursive_query}" "dst_rec_oc"
check_denied "on cluster, nested IN over a Set table" "${oc_set_query}" "dst_set_oc"
check_denied "on cluster, IN inside a scalar subquery" "${oc_scalar_query}" "dst_scalar_oc"
check_denied "on cluster, IN inside an Array scalar subquery" "${oc_array_scalar_query}" "dst_ascalar_oc"
check_denied "on cluster, nested subquery in view()" "${oc_view_query}" "dst_view_oc"
check_denied "on cluster, viewIfPermitted" "${oc_vip_query}" "dst_vip_oc"

echo "-- [on cluster] a temporary table of the session is refused, the hosts would read another table:"
"${client[@]}" --query "CREATE TEMPORARY TABLE t2 (y Int, z Int); CREATE TABLE ${db}.dst_tmp_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT y FROM t2" 2>&1 | grep -Fo "temporary table of the session" | uniq
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE dst_tmp_oc"
echo "-- [on cluster] a source with a row policy is refused, the hosts would read it without the policy:"
"${client[@]}" --query "CREATE TABLE ${db}.dst_rp_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT y FROM ${db}.t_rp" 2>&1 | grep -Fo "a row policy applies" | uniq
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE dst_rp_oc"
echo "-- [on cluster] and so is a row policy source of a Tuple scalar subquery:"
"${client[@]}" --query "CREATE TABLE ${db}.dst_rp_scalar_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT (SELECT min(y), max(y) FROM ${db}.t_rp) AS t" 2>&1 | grep -Fo "a row policy applies" | uniq
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE dst_rp_scalar_oc"
echo "-- the same statement without ON CLUSTER applies the policy:"
"${client[@]}" --query "CREATE TABLE ${db}.dst_rp_local ENGINE = Memory AS SELECT y FROM ${db}.t_rp"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM dst_rp_local"

echo "-- once column-level SELECT(y) on t2 is granted, both queries succeed and populate the table:"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(y) ON ${CLICKHOUSE_DATABASE}.t2 TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(z) ON ${db}.s2 TO ${user}"
"${client[@]}" --query "${inferred_query}"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM dst"
"${client[@]}" --query "${explicit_query}"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM dst_explicit"

echo "-- [on cluster] the same, through every shape above:"
for query in "${oc_inferred_query}" "${oc_explicit_query}" "${oc_from_query}" "${oc_source_query}" "${oc_udf_query}" "${oc_correlated_query}" "${oc_recursive_query}" "${oc_set_query}" "${oc_scalar_query}" "${oc_array_scalar_query}" "${oc_view_query}" "${oc_vip_query}"; do
    "${client[@]}" --distributed_ddl_output_mode=none --query "${query}"
done
for table in dst_oc dst_explicit_oc dst_from_oc dst_src_oc dst_udf_oc dst_corr_oc dst_rec_oc dst_set_oc dst_scalar_oc dst_ascalar_oc dst_view_oc dst_vip_oc; do
    ${CLICKHOUSE_CLIENT} --query "SELECT '${table}', arraySort(groupArray(*)) FROM ${table}"
done

echo "-- [on cluster] a table function taking its structure from the destination still works:"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('${CLICKHOUSE_TEST_UNIQUE_NAME}.bin', RowBinary) SELECT 7::Int32 SETTINGS engine_file_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none --query "CREATE TABLE ${db}.dst_file_oc ON CLUSTER test_shard_localhost (y Int32) ENGINE = Memory AS SELECT * FROM file('${CLICKHOUSE_TEST_UNIQUE_NAME}.bin', RowBinary)"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM dst_file_oc"

for table in dst_oc dst_explicit_oc dst_from_oc dst_src_oc dst_udf_oc dst_corr_oc dst_rec_oc dst_set_oc dst_scalar_oc dst_ascalar_oc dst_view_oc dst_vip_oc dst_file_oc; do
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE ${table}"
done
${CLICKHOUSE_CLIENT} --query "DROP FUNCTION ${udf}"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${db}.s2"
${CLICKHOUSE_CLIENT} --query "DROP TABLE dst_rp_local; DROP ROW POLICY rp_${CLICKHOUSE_TEST_UNIQUE_NAME} ON ${db}.t_rp; DROP TABLE ${db}.t_rp;"
rm -f "${USER_FILES_PATH:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}.bin"
${CLICKHOUSE_CLIENT} --query "
DROP TABLE dst;
DROP TABLE dst_explicit;
DROP TABLE dst_noop;
DROP TABLE t0;
DROP TABLE t1;
DROP TABLE t2;
DROP USER ${user};
"
