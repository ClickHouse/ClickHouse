#!/usr/bin/env bash
# Tags: no-random-detach
# Tag no-random-detach: a projection with a scalar subquery is analyzed again when the table is attached, and the subquery reads a table which may be gone (issue #139662)

# EXPLAIN WHATIF validates each stored hypothetical index and projection against the table as it is now,
# with the checks of CREATE, so it agrees with a real ALTER TABLE ... ADD INDEX / ADD PROJECTION on a twin table

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

table_settings="add_minmax_index_for_numeric_columns = 0, index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0"

status()
{
    echo "SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT ${2:-a} FROM t WHERE $1 = 42) WHERE explain LIKE 'With %' OR explain LIKE '  status:%'${3:+ OR match(explain, '^  ($3):')}"
}

# one client per case, as the hypothetical objects live in the session
run_case()
{
    local order_by="$1" filter_column="$2" alter="$3" create="$4" add="$5" select_columns="${6:-a}" detail="${7:-}"
    $CLICKHOUSE_CLIENT -n -q "
        SET enable_parallel_replicas = 0, optimize_use_projections = 1, materialize_statistics_on_insert = 0, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;
        DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS t_twin;
        CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY ${order_by} SETTINGS ${table_settings};
        CREATE TABLE t_twin AS t;
        INSERT INTO t SELECT number, number FROM numbers(1000);
        ${create};
        ALTER TABLE t ${alter};
        ALTER TABLE t_twin ${alter};
        $(status "${filter_column}" "${select_columns}" "${detail}");
        ALTER TABLE t_twin ${add};
        SELECT 'twin: ok';
    "
}

echo "--- COLUMNS(a, b) EXCEPT b, then a new type of b ---"
run_case "tuple()" a "MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2" \
    "CREATE HYPOTHETICAL PROJECTION p ON t (SELECT COLUMNS(a, b) EXCEPT b ORDER BY a)" \
    "ADD PROJECTION p (SELECT COLUMNS(a, b) EXCEPT b ORDER BY a)"

echo "--- a new table setting ---"
run_case a b "MODIFY SETTING parts_to_throw_insert = 3000" \
    "CREATE HYPOTHETICAL INDEX i_b ON t (b) TYPE minmax; CREATE HYPOTHETICAL PROJECTION p_b ON t (SELECT a, b ORDER BY b)" \
    "ADD INDEX i_b (b) TYPE minmax, ADD PROJECTION p_b (SELECT a, b ORDER BY b)"

echo "--- a real index under the name of the hypothetical one ---"
$CLICKHOUSE_CLIENT -n -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    INSERT INTO t SELECT number, number FROM numbers(1000);
    CREATE HYPOTHETICAL INDEX i ON t (b) TYPE minmax;
    ALTER TABLE t ADD INDEX i (b) TYPE minmax;
    $(status b);
" 2>&1 | grep -m1 -oE 'ILLEGAL_COLUMN|status: +applicable'
$CLICKHOUSE_CLIENT -q "ALTER TABLE t ADD INDEX i (b) TYPE minmax" 2>&1 | grep -m1 -oE 'ILLEGAL_COLUMN'

echo "--- a new type of a column that the index reads: the estimate is empirical ---"
run_case a b "MODIFY COLUMN b UInt32 SETTINGS mutations_sync = 2" \
    "CREATE HYPOTHETICAL INDEX i_b ON t (b) TYPE minmax" \
    "ADD INDEX i_b (b) TYPE minmax" a "source|skip_ratio"

echo "--- a new column under *: the estimate reads it ---"
run_case a b "ADD COLUMN d UInt64" \
    "CREATE HYPOTHETICAL PROJECTION p ON t (SELECT * ORDER BY b)" \
    "ADD PROJECTION p (SELECT * ORDER BY b)" d source

echo "--- a dropped column that the index reads: the error names the index ---"
$CLICKHOUSE_CLIENT -n -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    INSERT INTO t SELECT number, number, number FROM numbers(1000);
    CREATE HYPOTHETICAL INDEX i_c ON t (c) TYPE minmax;
    ALTER TABLE t DROP COLUMN c SETTINGS mutations_sync = 2;
    $(status b);
" 2>&1 | grep -oE 'UNKNOWN_IDENTIFIER|hypothetical index `i_c`|status: +applicable' | LC_ALL=C sort -u

echo "--- a dropped column that the projection reads: the error names the projection ---"
$CLICKHOUSE_CLIENT -n -q "
    SET optimize_use_projections = 1;
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    INSERT INTO t SELECT number, number, number FROM numbers(1000);
    CREATE HYPOTHETICAL PROJECTION p_c ON t (SELECT a, b, c ORDER BY b);
    ALTER TABLE t DROP COLUMN c SETTINGS mutations_sync = 2;
    $(status b);
" 2>&1 | grep -oE 'UNKNOWN_IDENTIFIER|hypothetical projection `p_c`|status: +applicable' | LC_ALL=C sort -u

echo "--- a temporary table: the error names the table as the session knows it, and its advice drops the object ---"
tmp_url="${CLICKHOUSE_URL}&session_id=sess_06188_tmp_${CLICKHOUSE_DATABASE}&session_timeout=60&enable_parallel_replicas=0"
tmp_query()
{
    ${CLICKHOUSE_CURL} -sS "${tmp_url}" --data-binary "$1"
}
tmp_query "CREATE TEMPORARY TABLE tmp (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings}"
tmp_query "INSERT INTO tmp SELECT number, number, number FROM numbers(1000)"
tmp_query "CREATE HYPOTHETICAL INDEX i_c ON tmp (c) TYPE minmax"
tmp_query "CREATE HYPOTHETICAL PROJECTION p_c ON tmp (SELECT a, b, c ORDER BY b)"
tmp_query "ALTER TABLE tmp DROP COLUMN c SETTINGS mutations_sync = 2"
# the index is validated first, so the first error is the index's and the second the projection's
for _ in 1 2; do
    error=$(tmp_query "EXPLAIN WHATIF SELECT a FROM tmp WHERE b = 42")
    grep -oE 'of table [^ ]+' <<< "${error}"
    advice=$(grep -oE 'DROP HYPOTHETICAL [A-Z]+ `[^`]+` ON [^ ]+' <<< "${error}" | sed 's/\.$//')
    echo "${advice}"
    tmp_query "${advice}"
done
tmp_query "SELECT (SELECT count() FROM system.hypothetical_indexes), (SELECT count() FROM system.hypothetical_projections)"
tmp_query "DROP TEMPORARY TABLE tmp"

echo "--- a column that EXCEPT STRICT or REPLACE STRICT names becomes MATERIALIZED or ALIAS: the error of ADD PROJECTION ---"
for select in "* EXCEPT STRICT b" "* REPLACE STRICT (a + 1 AS b)"; do
    for kind in MATERIALIZED ALIAS; do
        whatif=$($CLICKHOUSE_CLIENT -n -q "
            SET optimize_use_projections = 1;
            DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS t_twin;
            CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS ${table_settings};
            CREATE TABLE t_twin AS t;
            INSERT INTO t SELECT number, number FROM numbers(1000);
            CREATE HYPOTHETICAL PROJECTION p ON t (SELECT ${select} ORDER BY a);
            ALTER TABLE t MODIFY COLUMN b UInt64 ${kind} a + 1 SETTINGS mutations_sync = 2;
            ALTER TABLE t_twin MODIFY COLUMN b UInt64 ${kind} a + 1 SETTINGS mutations_sync = 2;
            $(status a);
        " 2>&1 | grep -m1 -oE '\([A-Z_]+\)|status: +applicable')
        twin=$($CLICKHOUSE_CLIENT -q "ALTER TABLE t_twin ADD PROJECTION p (SELECT ${select} ORDER BY a)" 2>&1 | grep -m1 -oE '\([A-Z_]+\)')
        echo "${select}, ${kind}: ${whatif}, twin: ${twin:-ok}"
    done
done

echo "--- a subquery over a table of the same database, then EXPLAIN WHATIF in another database ---"
$CLICKHOUSE_CLIENT -n -q "
    SET enable_parallel_replicas = 0, optimize_use_projections = 1;
    DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS t_twin; DROP TABLE IF EXISTS lookup;
    DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_other;
    CREATE DATABASE ${CLICKHOUSE_DATABASE}_other;
    CREATE TABLE lookup (x UInt64) ENGINE = Memory;
    INSERT INTO lookup VALUES (9);
    CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    CREATE TABLE t_twin AS t;
    INSERT INTO t SELECT number, number FROM numbers(1000);
    CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b + (SELECT max(x) FROM lookup) AS c ORDER BY c);
    USE ${CLICKHOUSE_DATABASE}_other;
    SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t WHERE b + 9 = 42)
    WHERE explain LIKE 'With %' OR explain LIKE '  status:%';
    ALTER TABLE ${CLICKHOUSE_DATABASE}.t_twin ADD PROJECTION p (SELECT a, b + (SELECT max(x) FROM lookup) AS c ORDER BY c);
    SELECT 'twin: ok';
"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${CLICKHOUSE_DATABASE}_other; DROP TABLE lookup;"

echo "--- without SHOW COLUMNS an estimate with a hypothetical index is denied ---"
user="u_06188_${CLICKHOUSE_DATABASE}"
url="${CLICKHOUSE_URL}&user=${user}&session_id=sess_06188_${CLICKHOUSE_DATABASE}&session_timeout=60"
$CLICKHOUSE_CLIENT -n -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    INSERT INTO t SELECT number, number FROM numbers(1000);
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT(a, b), SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t TO ${user};
"
${CLICKHOUSE_CURL} -sS "${url}" --data-binary "CREATE HYPOTHETICAL INDEX i_b ON ${CLICKHOUSE_DATABASE}.t (b) TYPE minmax"
$CLICKHOUSE_CLIENT -q "REVOKE SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t FROM ${user}"
${CLICKHOUSE_CURL} -sS "${url}" --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t WHERE b = 42" \
    | grep -oE 'ACCESS_DENIED|SHOW COLUMNS|status: +applicable' | LC_ALL=C sort -u

echo "--- without SELECT on a column of a hypothetical index the error does not say to drop the index ---"
$CLICKHOUSE_CLIENT -n -q "
    GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t TO ${user};
    REVOKE SELECT(b) ON ${CLICKHOUSE_DATABASE}.t FROM ${user};
"
${CLICKHOUSE_CURL} -sS "${url}" --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t WHERE a = 42" \
    | grep -oE 'ACCESS_DENIED|Drop it|status: +applicable' | LC_ALL=C sort -u

$CLICKHOUSE_CLIENT -q "DROP USER ${user}; DROP TABLE t; DROP TABLE IF EXISTS t_twin;"

echo "--- a scalar subquery of a projection runs EXPLAIN WHATIF that validates the projection again, directly or through another table ---"
cycle()
{
    $CLICKHOUSE_CLIENT -n -q "
        SET enable_parallel_replicas = 0;
        DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS t2;
        CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
        CREATE TABLE t2 AS t;
        $1;
        $(status b);
    " 2>&1 | grep -oE 'INFINITE_LOOP|EXPLAIN WHATIF: [^:]+' | sed "s/${CLICKHOUSE_DATABASE}\.//g" | LC_ALL=C sort -u
}
cycle "CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b + (SELECT count() FROM (EXPLAIN WHATIF SELECT a FROM t)) AS c ORDER BY c)"
cycle "CREATE HYPOTHETICAL PROJECTION p2 ON t2 (SELECT a, b + (SELECT count() FROM (EXPLAIN WHATIF SELECT a FROM t)) AS c ORDER BY c);
    CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b + (SELECT count() FROM (EXPLAIN WHATIF SELECT a FROM t2)) AS c ORDER BY c)"

echo "--- without a cycle the same EXPLAIN WHATIF in a scalar subquery is valid, also twice in a session ---"
$CLICKHOUSE_CLIENT -n -q "
    SET enable_parallel_replicas = 0, optimize_use_projections = 1;
    DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS t2;
    CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    CREATE TABLE t2 AS t;
    INSERT INTO t SELECT number, number FROM numbers(1000);
    CREATE HYPOTHETICAL INDEX i2 ON t2 (b) TYPE minmax;
    CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b + (SELECT count() FROM (EXPLAIN WHATIF SELECT a FROM t2)) AS c ORDER BY c);
    $(status b);
    $(status b);
"

echo "--- force_data_skipping_indices of the statement does not apply to the scalar subqueries of a projection ---"
$CLICKHOUSE_CLIENT -n -q "
    SET enable_parallel_replicas = 0, optimize_use_projections = 1;
    DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS t2; DROP TABLE IF EXISTS lookup;
    CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS ${table_settings};
    INSERT INTO t SELECT number, number FROM numbers(1000);
    CREATE TABLE lookup (x UInt64) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO lookup VALUES (9);
    CREATE HYPOTHETICAL INDEX i ON t (b) TYPE minmax;
    CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b + (SELECT sum(x) FROM lookup) AS c ORDER BY c);
    SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t WHERE b = 42 SETTINGS force_data_skipping_indices = 'i')
    WHERE explain LIKE 'With %' OR explain LIKE '  status:%';
"

echo "--- a scalar subquery of a projection hits a read limit or a missing grant: the error names the projection and does not say to drop it ---"
$CLICKHOUSE_CLIENT -n -q "
    INSERT INTO lookup SELECT number FROM numbers(1000);
    CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a, b + (SELECT max(x) FROM lookup) AS c ORDER BY c);
    EXPLAIN WHATIF SELECT a FROM t WHERE a = 42 SETTINGS max_rows_to_read = 200;
" 2>&1 | grep -oE 'TOO_MANY_ROWS|hypothetical projection `p`|Drop it|status: +applicable' | LC_ALL=C sort -u
user="u_06188_lookup_${CLICKHOUSE_DATABASE}"
url="${CLICKHOUSE_URL}&user=${user}&session_id=sess_06188_lookup_${CLICKHOUSE_DATABASE}&session_timeout=60&enable_parallel_replicas=0"
$CLICKHOUSE_CLIENT -n -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT, ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t TO ${user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.lookup TO ${user};
"
${CLICKHOUSE_CURL} -sS "${url}" --data-binary "CREATE HYPOTHETICAL PROJECTION p ON ${CLICKHOUSE_DATABASE}.t (SELECT a, b + (SELECT max(x) FROM lookup) AS c ORDER BY c)"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.lookup FROM ${user}"
${CLICKHOUSE_CURL} -sS "${url}" --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t WHERE b = 42" \
    | grep -oE 'ACCESS_DENIED|hypothetical projection `p`|Drop it|status: +applicable' | LC_ALL=C sort -u

$CLICKHOUSE_CLIENT -q "DROP USER ${user}; DROP TABLE t; DROP TABLE lookup;"
