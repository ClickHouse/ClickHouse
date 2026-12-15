#!/usr/bin/env bash
# Random settings limits: optimize_use_projections=(1, None)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


user="u_05510_${CLICKHOUSE_DATABASE}"
sess="sess_05510_${CLICKHOUSE_DATABASE}"

echo "a type change of a revoked column is denied, not described"
$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE t_access (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100;
    INSERT INTO t_access SELECT number, number FROM numbers(1000);
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT(a, b), SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t_access TO ${user};
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL INDEX i_b ON ${CLICKHOUSE_DATABASE}.t_access (b) TYPE minmax"
$CLICKHOUSE_CLIENT -n -q "
    REVOKE SELECT(b) ON ${CLICKHOUSE_DATABASE}.t_access FROM ${user};
    ALTER TABLE t_access MODIFY COLUMN b UInt32 SETTINGS mutations_sync = 2;
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}&session_timeout=60" \
    --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t_access WHERE a = 1" 2>&1 | grep -o -m1 -e 'ACCESS_DENIED' -e 'UInt32'
$CLICKHOUSE_CLIENT -q "DROP USER ${user}"

echo "a new order of the columns under * makes a projection with positional GROUP BY not applicable"
$CLICKHOUSE_CLIENT -n -q "
    SET enable_positional_arguments_for_projections = 1, optimize_use_projections = 1;
    CREATE TABLE t_order (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100;
    INSERT INTO t_order SELECT number, number % 10 FROM numbers(1000);
    CREATE HYPOTHETICAL PROJECTION p ON t_order (SELECT *, count() GROUP BY 1, 2);
    SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT b, count() FROM t_order WHERE b = 1 GROUP BY a, b) WHERE explain LIKE '  status:%';
    ALTER TABLE t_order MODIFY COLUMN b UInt64 FIRST;
    SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT b, count() FROM t_order WHERE b = 1 GROUP BY a, b) WHERE explain LIKE '  status:%' OR explain LIKE '  reason:%';
"

echo "a column that leaves * is denied, not described, to a user who cannot select it"
user2="u2_05510_${CLICKHOUSE_DATABASE}"
sess2="sess2_05510_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE t_leave (a UInt64, secret UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 10;
    INSERT INTO t_leave SELECT number, number FROM numbers(100);
    DROP USER IF EXISTS ${user2};
    CREATE USER ${user2} NOT IDENTIFIED;
    GRANT SELECT(a), ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t_leave TO ${user2};
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user2}&session_id=${sess2}&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL PROJECTION p ON ${CLICKHOUSE_DATABASE}.t_leave (SELECT * EXCEPT('^sec') ORDER BY a)"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user2}&session_id=${sess2}&session_timeout=60" \
    --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t_leave WHERE a = 42" 2>&1 | grep -m1 -E 'ACCESS_DENIED|status:' | grep -o -m1 -E 'ACCESS_DENIED|not_applicable|applicable'
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_leave MODIFY COLUMN secret UInt64 MATERIALIZED a * 2"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user2}&session_id=${sess2}&session_timeout=60" \
    --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t_leave WHERE a = 42" 2>&1 | grep -o -m1 -e 'ACCESS_DENIED' -e 'no longer matches'
$CLICKHOUSE_CLIENT -q "DROP USER ${user2}"

echo "a subcolumn that a matcher excludes needs SELECT on its column, as a bound subcolumn"
$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE t_sub_except (a UInt64, b Tuple(x UInt64)) ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100;
    CREATE TABLE t_sub_list AS t_sub_except;
    INSERT INTO t_sub_except SELECT number, tuple(number) FROM numbers(1000);
    INSERT INTO t_sub_list SELECT number, tuple(number) FROM numbers(1000);
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT(a, b), ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t_sub_except TO ${user};
    GRANT SELECT(a, b), ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t_sub_list TO ${user};
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}_sub&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL PROJECTION p ON ${CLICKHOUSE_DATABASE}.t_sub_except (SELECT * EXCEPT \`b.x\` ORDER BY a)"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}_sub&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL PROJECTION p ON ${CLICKHOUSE_DATABASE}.t_sub_list (SELECT COLUMNS(a, b.x) EXCEPT \`b.x\` ORDER BY a)"
$CLICKHOUSE_CLIENT -n -q "
    ALTER TABLE t_sub_except MODIFY COLUMN a UInt32 SETTINGS mutations_sync = 2;
    ALTER TABLE t_sub_list MODIFY COLUMN a UInt32 SETTINGS mutations_sync = 2;
"
for table in t_sub_except t_sub_list; do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}_sub&session_timeout=60&optimize_use_projections=1" \
        --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.${table} ORDER BY a" 2>&1 | grep -E -e '^ +(status|reason):' -e 'Exception' | sed 's/^ *//'
done
$CLICKHOUSE_CLIENT -q "DROP USER ${user}"

echo "a dropped column that a matcher lists or excludes needs SELECT on it, as a bound column"
$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE t_drop_list (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100;
    CREATE TABLE t_drop_except AS t_drop_list;
    INSERT INTO t_drop_list SELECT number, number FROM numbers(1000);
    INSERT INTO t_drop_except SELECT number, number FROM numbers(1000);
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT(a, b), ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t_drop_list TO ${user};
    GRANT SELECT(a, b), ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t_drop_except TO ${user};
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}_drop&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL PROJECTION p ON ${CLICKHOUSE_DATABASE}.t_drop_list (SELECT COLUMNS(a, b) EXCEPT b ORDER BY a)"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}_drop&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL PROJECTION p ON ${CLICKHOUSE_DATABASE}.t_drop_except (SELECT * EXCEPT b ORDER BY a)"
$CLICKHOUSE_CLIENT -n -q "
    REVOKE SELECT(b) ON ${CLICKHOUSE_DATABASE}.t_drop_list FROM ${user};
    REVOKE SELECT(b) ON ${CLICKHOUSE_DATABASE}.t_drop_except FROM ${user};
    ALTER TABLE t_drop_list DROP COLUMN b SETTINGS mutations_sync = 2;
    ALTER TABLE t_drop_except DROP COLUMN b SETTINGS mutations_sync = 2;
"
for table in t_drop_list t_drop_except; do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}_drop&session_timeout=60&optimize_use_projections=1" \
        --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.${table} ORDER BY a" 2>&1 | grep -o -m1 -e 'ACCESS_DENIED' -e 'not_applicable'
done
$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
