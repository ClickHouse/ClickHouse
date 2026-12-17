#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: hypothetical indexes are session-scoped and not replicated

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An index row that no tier measured prints no marks, est_bytes or skip_ratio.
$CLICKHOUSE_CLIENT -n -q "
    DROP TABLE IF EXISTS t_hypo_unmeasured;
    -- auto_statistics_types = '': no column statistics, so the statistical tier cannot run
    CREATE TABLE t_hypo_unmeasured (a UInt64, b UInt64)
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
    INSERT INTO t_hypo_unmeasured SELECT number, number % 100 FROM numbers(10000);
"

echo "--- empirical disabled, no statistics ---"
$CLICKHOUSE_CLIENT -n -q "
    CREATE HYPOTHETICAL INDEX idx_b ON t_hypo_unmeasured (b) TYPE minmax GRANULARITY 1;
    EXPLAIN WHATIF empirical = 0 SELECT * FROM t_hypo_unmeasured WHERE b < 50;
" | sed -n '/^With /,$p'

echo "--- empirical unsupported, no statistics ---"
$CLICKHOUSE_CLIENT -n -q "
    CREATE HYPOTHETICAL INDEX idx_b ON t_hypo_unmeasured (b) TYPE minmax GRANULARITY 1;
    EXPLAIN WHATIF SELECT * FROM t_hypo_unmeasured WHERE b < 50 SETTINGS merge_tree_min_rows_for_seek = 1;
" | sed -n '/^With /,$p'

$CLICKHOUSE_CLIENT -q "DROP TABLE t_hypo_unmeasured"
