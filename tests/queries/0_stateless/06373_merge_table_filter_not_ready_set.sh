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
"

# A subquery that a time limit stops in `break` mode leaves the set unbuilt. The `_database`/`_table` filter of a
# `Merge` read executes its sets before the tables are read. The functional-test profile caps `max_rows_to_read`,
# and a read limit, unlike a time limit, lets the set finish building.
BREAK="SETTINGS max_execution_time = 0.5, timeout_overflow_mode = 'break', max_rows_to_read = 0 FORMAT Null"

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

$CLICKHOUSE_CLIENT --query "
DROP TABLE m_a;
DROP TABLE m_b;
DROP TABLE m_src;
DROP TABLE t_ok;
DROP TABLE t_part;
DROP USER ${USER_NAME};
"
