#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: needs the SMT solver (Z3), and the Fast test build has no libraries
# Tag no-msan: the MSan build has no solver either, it would make that binary too large

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the filter, the number of rows that pass it, and whether the solver has proved that it is never true:
# the read with such a filter has a row `SMTSolver` among its indexes in `EXPLAIN`.
# The second argument is appended to the settings of the explained query, the third one is the table.
function check()
{
    local filter=$1
    local settings=${2:-}
    local table=${3:-t_smt_solver}
    local label=${filter//\\/\\\\}
    label=${label//\'/\\\'}
    echo "SELECT '${label}${settings}',
        (SELECT count() FROM $table $filter),
        (SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM $table $filter SETTINGS enable_parallel_replicas = 0${settings}) WHERE explain LIKE '%SMTSolver%');"
}

{
    # The query condition cache remembers the granules where a filter has passed no rows, and such a read is not what the solver is asked about.
    echo "SET use_smt_solver = 1, smt_solver_min_rows_to_read = 0, use_query_condition_cache = 0, allow_suspicious_low_cardinality_types = 1;"

    echo "DROP TABLE IF EXISTS t_smt_solver;"
    echo "CREATE TABLE t_smt_solver
    (
        x Int32, y Int32, z Int32, a UInt8, b UInt8, c UInt8, w Int64, u UInt64,
        n Nullable(Int64), m Nullable(Int64), l LowCardinality(Nullable(Int16)), t Bool,
        s String, f Float64, d Date
    )
    ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;"
    echo "INSERT INTO t_smt_solver SELECT
        number, number + 1, number + 2, number % 256, number % 7, number % 3,
        if(number = 999, 9223372036854775807, number), number,
        if(number % 5 = 0, NULL, number), if(number % 3 = 0, NULL, number + 1), if(number % 4 = 0, NULL, number % 100), number % 2,
        toString(number), number / 2, toDate('2024-01-01') + number % 100
    FROM numbers(1000);"

    echo "SELECT 'Never true, and the solver proves it';"
    check "WHERE x < y AND y < z AND z < x"
    check "WHERE a + b = 1 AND c = a AND c - b = 0"
    check "WHERE x = y AND x != y"
    check "WHERE x > y AND NOT (x > y)"
    check "WHERE (x > 10 OR y > 10) AND x + y < 5 AND x >= 0 AND y >= 0"
    check "WHERE x - y > 5 AND y - x > 5"
    check "WHERE x * 2 = y * 2 + 1 AND x != y"
    check "WHERE x + y > 0.5 AND y + x < 0.75"
    check "WHERE x BETWEEN y AND z AND x < y"
    check "WHERE x < y AND y < z AND z < w AND w < x"
    echo "SELECT 'The types do not overflow here';"
    check "WHERE x + 1 < x"
    check "WHERE a + 1 < a"
    check "WHERE a + b > 510 AND a > b"
    check "WHERE u - 1 > u"
    echo "SELECT 'NULL';"
    check "WHERE n > m AND n < m"
    check "WHERE n IS NULL AND n > x"
    check "WHERE NOT (n > x) AND NOT (n <= x)"
    check "WHERE l > x AND l < x"
    echo "SELECT 'What the solver is not told about is a value that is the same wherever it is used';"
    check "WHERE length(s) > x AND length(s) < x"
    check "WHERE s = 'abc' AND NOT (s = 'abc')"
    check "WHERE t AND NOT t"
    echo "SELECT 'PREWHERE and WHERE are one filter';"
    check "PREWHERE x < y WHERE y < x"

    echo "SELECT 'Can be true';"
    check "WHERE x < y AND y < z"
    check "WHERE n > m OR n < m"
    check "WHERE NOT (n > x AND n <= x)"
    check "WHERE a + b = 300 AND a > b"
    echo "SELECT 'An Int64 overflows';"
    check "WHERE w + 1 < w"
    echo "SELECT 'The solver is not told about these types, so the filter is read, and it passes no rows';"
    check "WHERE f > x AND f < x"
    check "WHERE d > '2024-02-01' AND d < '2024-01-15'"
    echo "SELECT 'No value is used twice, so the solver is not asked';"
    check "WHERE s = 'abc' AND x > 5"
    check "WHERE x * 2 = 7"
    echo "SELECT 'A function that is not deterministic has another value in every place';"
    check "WHERE rand() % 2 = 2 AND rand() % 2 = 3"

    echo "SELECT 'Thresholds';"
    check "WHERE x < y AND y < z AND z < x" ", smt_solver_min_rows_to_read = 1000"
    check "WHERE x < y AND y < z AND z < x" ", smt_solver_min_rows_to_read = 1001"
    check "WHERE x < y AND y < z AND z < x" ", smt_solver_max_filter_nodes = 100"
    check "WHERE x < y AND y < z AND z < x" ", smt_solver_max_filter_nodes = 3"
    check "WHERE x < y AND y < z AND z < x" ", smt_solver_max_steps = 0"
    check "WHERE x < y AND y < z AND z < x" ", use_smt_solver = 0"

    echo "SELECT 'EXPLAIN';"
    echo "SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_smt_solver WHERE x < y AND y < z AND z < x SETTINGS enable_parallel_replicas = 0)
        WHERE explain LIKE '%SMTSolver%' OR explain LIKE '%Description%';"

    echo "DROP TABLE t_smt_solver;"

    # The two rows of the key pass PREWHERE as they are in the parts, and the row that FINAL makes of them passes WHERE.
    # No single row passes both, and that is all the solver could tell.
    echo "SELECT 'With FINAL, PREWHERE and WHERE see different rows, so the solver is not asked';"
    echo "DROP TABLE IF EXISTS t_smt_solver_final;"
    echo "CREATE TABLE t_smt_solver_final (k UInt8, a UInt8, b UInt8, c UInt8) ENGINE = SummingMergeTree((a, b, c)) ORDER BY k SETTINGS index_granularity = 8192;"
    echo "SYSTEM STOP MERGES t_smt_solver_final;"
    echo "INSERT INTO t_smt_solver_final SELECT 0, 0, 1, 1;"
    echo "INSERT INTO t_smt_solver_final SELECT 0, 1, 0, 0;"
    echo "SET apply_prewhere_after_final = 0, optimize_move_to_prewhere = 0;"
    check "FINAL PREWHERE a + b = 1 WHERE a = c AND c - b = 0" "" t_smt_solver_final
    check "PREWHERE a + b = 1 WHERE a = c AND c - b = 0" "" t_smt_solver_final
    echo "DROP TABLE t_smt_solver_final;"
} | $CLICKHOUSE_CLIENT --format TSVRaw
