#!/usr/bin/env bash
# Random settings limits: max_bytes_before_external_set=(0, 0); max_bytes_ratio_before_external_set=(0, 0)
# The set of `IN` stays in memory: a set on disk throws `QUERY_WAS_CANCELLED` in the `break` mode.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="u_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
CREATE TABLE m_src (other UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE m_a (other UInt64) ENGINE = Merge(currentDatabase(), '^m_src\$');
CREATE TABLE m_b (value UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO m_b VALUES (1);
CREATE TABLE t_ok (a UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ok VALUES (1);
CREATE TABLE t_part (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_part VALUES (2, 2);
DROP USER IF EXISTS ${USER_NAME};
CREATE USER ${USER_NAME} IDENTIFIED WITH no_password;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_ok TO ${USER_NAME};
GRANT SELECT(b), SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t_part TO ${USER_NAME};
CREATE TABLE p_mt (a UInt64) ENGINE = MergeTree PARTITION BY a ORDER BY a;
INSERT INTO p_mt VALUES (1);
INSERT INTO p_mt VALUES (2);
CREATE TABLE p_text (s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO p_text VALUES ('a b');
"

# A subquery that a time limit stops in `break` mode leaves the set unbuilt. The filters that select the tables,
# the parts and the rows of system tables to read execute their sets before the read. The functional-test profile caps
# `max_rows_to_read`, and a read limit, unlike a time limit, lets the set finish building.
BREAK="SETTINGS max_execution_time = 0.5, timeout_overflow_mode = 'break', max_rows_to_read = 0 FORMAT Null"
SET="(SELECT toString(number) FROM numbers(9007199254740992))"

# Report the client's exit status, so that a query failing for an unrelated reason is visible.
check() {
    local name=$1
    shift
    local out="${CLICKHOUSE_TMP}/06373_${CLICKHOUSE_DATABASE}_${name}.out"
    "$@" > "$out" 2>&1
    local rc=$?
    echo "${name}: $(grep -c -F 'Not-ready Set' "$out") $([ "$rc" -eq 0 ] && echo ok || echo "rc=$rc $(grep -o -m1 -E '\([A-Z_]+\)' "$out")")"
    rm -f "$out"
}

check system_one $CLICKHOUSE_CLIENT --query "
    SELECT count() FROM merge('system', '^one\$') WHERE _table IN (SELECT toString(number) FROM numbers(9007199254740992)) ${BREAK}"

# A `Merge` child without the column replaces it by a constant, so the condition goes to the inner `_table` filter.
check nested_merge $CLICKHOUSE_CLIENT --query "
    SELECT * FROM merge(currentDatabase(), '^m_(a|b)\$') WHERE value IN (SELECT number FROM numbers(9007199254740992)) ${BREAK}"

# The user may read only `t_ok`: the query must not check the access to the other tables.
check access $CLICKHOUSE_CLIENT --user "${USER_NAME}" --query "
    SELECT a FROM merge(${CLICKHOUSE_DATABASE}, '^t_') WHERE _table IN (SELECT toString(number) FROM numbers(9007199254740992)) ${BREAK}"

# A ready set prunes the tables.
$CLICKHOUSE_CLIENT --user "${USER_NAME}" --query "SELECT a FROM merge(${CLICKHOUSE_DATABASE}, '^t_') WHERE _table IN (SELECT 't_ok')"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM merge(currentDatabase(), '^m_(a|b)\$') WHERE _table IN (SELECT 'm_b')"

# The parts of a `MergeTree` table, selected by the `minmax_count` projection or by the filter of the read.
check part_count $CLICKHOUSE_CLIENT --query "
    SELECT count() FROM p_mt WHERE _part IN ${SET} ${BREAK/SETTINGS/SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1,}"
for column in _part _partition_id _partition_value _part_uuid _disk_name; do
    check "${column}" $CLICKHOUSE_CLIENT --query "SELECT a FROM p_mt WHERE toString(${column}) IN ${SET} ${BREAK}"
done
check merge_part $CLICKHOUSE_CLIENT --query "SELECT a FROM merge(currentDatabase(), '^p_mt\$') WHERE _part IN ${SET} ${BREAK}"
check merge_tree_index $CLICKHOUSE_CLIENT --query "SELECT * FROM mergeTreeIndex(currentDatabase(), p_mt) WHERE part_name IN ${SET} ${BREAK}"
check merge_tree_text_index $CLICKHOUSE_CLIENT --query "
    SELECT * FROM mergeTreeTextIndex(currentDatabase(), p_text, idx) WHERE part_name IN ${SET} ${BREAK}"

# System tables filter their rows by such sets before the read too.
check system_databases $CLICKHOUSE_CLIENT --query "SELECT count() FROM system.databases WHERE name IN ${SET} ${BREAK}"
for table in tables columns parts mutations; do
    check "system_${table}" $CLICKHOUSE_CLIENT --query "SELECT count() FROM system.${table} WHERE database IN ${SET} ${BREAK}"
done
$CLICKHOUSE_CLIENT --query "SELECT uniqExact(table) FROM system.parts WHERE active AND database IN (SELECT currentDatabase()) AND table IN (SELECT 'p_mt')"

# A ready set prunes the parts.
$CLICKHOUSE_CLIENT --query "
SELECT count() FROM p_mt WHERE _part IN (SELECT _part FROM p_mt WHERE a = 1);
SELECT a FROM p_mt WHERE _partition_id IN (SELECT _partition_id FROM p_mt WHERE a = 2);
SELECT a FROM merge(currentDatabase(), '^p_mt\$') WHERE _part IN (SELECT _part FROM p_mt WHERE a = 1);
SELECT uniqExact(part_name) FROM mergeTreeIndex(currentDatabase(), p_mt) WHERE part_name IN (SELECT _part FROM p_mt WHERE a = 2);
SELECT uniqExact(part_name) FROM mergeTreeTextIndex(currentDatabase(), p_text, idx) WHERE part_name IN (SELECT _part FROM p_text);
"

$CLICKHOUSE_CLIENT --query "
DROP TABLE m_a;
DROP TABLE m_b;
DROP TABLE m_src;
DROP TABLE t_ok;
DROP TABLE t_part;
DROP TABLE p_mt;
DROP TABLE p_text;
DROP USER ${USER_NAME};
"
