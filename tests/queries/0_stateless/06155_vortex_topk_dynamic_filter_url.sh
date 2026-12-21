#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# The fast test and MSan builds do not include `Vortex`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The two copies are read in sequence, so the threshold set by the first skips splits of the second.
url="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+n+FROM+numbers({1000000,1000000})+FORMAT+Vortex"
source="url('$url', Vortex, 'n UInt64')"

# Each process counts only the events of its own scan.
run_query() {
    local table=$1 push_down=$2 setup=${3:-}
    $CLICKHOUSE_LOCAL -q "
        $setup
        SELECT groupArray(n) FROM (SELECT n FROM $table ORDER BY n LIMIT 3)
        SETTINGS input_format_vortex_filter_push_down = $push_down, max_threads = 1,
            use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 0;
        SELECT sumIf(value, event = 'VortexTopKFilterPushdown'), sumIf(value, event = 'VortexScanSplits')
        FROM system.events" | paste -sd ' ' -
}

read -r expected disabled_pushdowns full_splits < <(run_query "$source" 0)
echo "$expected"
(( disabled_pushdowns == 0 )) || echo "Unexpected pushdown with filtering disabled"

check_pushdown() {
    local actual pushdowns splits
    read -r actual pushdowns splits < <(run_query "$@")
    [[ "$actual" == "$expected" ]] || echo "$1 returned $actual instead of $expected"
    (( pushdowns > 0 )) || echo "$1 did not push the threshold down"
    (( splits > 0 && splits < full_splits )) || echo "$1 read $splits splits with pushdown and $full_splits without"
}

check_pushdown "$source" 1

# The `URL` engine uses the table's format settings even when the query disables pushdown.
check_pushdown t_06155 0 "CREATE TABLE t_06155 (n UInt64) ENGINE = URL('$url', Vortex)
    SETTINGS input_format_vortex_filter_push_down = 1;"
