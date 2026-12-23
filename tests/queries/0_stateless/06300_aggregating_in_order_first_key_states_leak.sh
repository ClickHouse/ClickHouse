#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs a failpoint.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The states of the first key of a block must be destroyed when an exception is thrown before they are aggregated.
# `quantileDD` allocates its state outside the arena, so a leak fails the run under ASan.
# `--ignore-error` does not print the exception in this version, so it is counted in `system.errors`.
output=$(${CLICKHOUSE_LOCAL} --ignore-error --multiquery "
    CREATE TABLE t (key UInt32, v Float64) ENGINE = MergeTree ORDER BY key;
    INSERT INTO t SELECT number % 100, number FROM numbers(1000);
    SYSTEM ENABLE FAILPOINT aggregating_in_order_transform_throw_after_first_key_states;
    SELECT key, quantileDD(0.01, 0.5)(v) FROM t GROUP BY key FORMAT Null SETTINGS optimize_aggregation_in_order = 1;
    SELECT value FROM system.errors WHERE name = 'FAULT_INJECTED';
    SELECT 'after';
    DROP TABLE t;
" 2>&1)
rc=$?
echo "$output"
if [ "$rc" -ne 0 ]; then
    echo "rc=$rc"
fi
