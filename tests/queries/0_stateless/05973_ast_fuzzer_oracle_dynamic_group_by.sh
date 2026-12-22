#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the oracles.
#
# GROUP BY of a Variant or Dynamic key is refused by default because it "can lead to unexpected results";
# `allow_suspicious_types_in_group_by` lets a query do it anyway. The oracles must not compare such a GROUP BY:
# the DISTINCT-via-GROUP-BY oracle reported DISTINCT against GROUP BY of a `Dynamic` holding `Array(JSON)`. They
# run with the setting off, so the grouped form of the query fails and the oracle skips.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_dynamic_group_by (x Dynamic, json JSON(max_dynamic_paths = 2)) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t_dynamic_group_by SELECT number::Int64, '{\"arr\" : [{\"arr1\" : 9, \"arr2\" : 10}]}' FROM numbers(10);
    INSERT INTO t_dynamic_group_by SELECT number::UInt8, '{\"arr\" : [{\"arr1\" : 9, \"arr2\" : 10}], \"b\" : 1, \"c\" : 2}' FROM numbers(10);
"

rounds=$(for _ in $(seq 1 25); do echo "SELECT DISTINCT x FROM t_dynamic_group_by; SELECT DISTINCT json.arr FROM t_dynamic_group_by;"; done)
mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET allow_suspicious_types_in_group_by = 1, allow_suspicious_types_in_order_by = 1;
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'DistinctViaGroupBy';
    $rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "oracle mismatches: $mismatches"

# The grouped form of the query was tried, and refused.
$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'grouped form refused', count() > 0 FROM system.query_log
    WHERE event_date >= yesterday() AND is_internal AND current_database = currentDatabase()
        AND type = 'ExceptionBeforeStart' AND exception_code = 44 AND query ILIKE '%GROUP BY%'
        AND has(tables, currentDatabase() || '.t_dynamic_group_by');
    DROP TABLE t_dynamic_group_by;
"
