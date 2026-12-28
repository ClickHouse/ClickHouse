#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The estimate of a read of a `Dynamic` column `d` has the statistics of the subcolumns `d.T` the read takes, not of the
# other types of `d`. The columns are only visible in the trace log of the estimate.

$CLICKHOUSE_CLIENT --multiquery --query "
    DROP TABLE IF EXISTS t_dyn_profile;
    DROP TABLE IF EXISTS t_dyn_profile_dim;

    CREATE TABLE t_dyn_profile_dim (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
    INSERT INTO t_dyn_profile_dim SELECT number FROM numbers(10);

    CREATE TABLE t_dyn_profile (id UInt64, d Dynamic STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY id
    SETTINGS auto_statistics_types = '';
    INSERT INTO t_dyn_profile SELECT number, if(number < 500, number::Int64::Dynamic, toString(number)::Dynamic) FROM numbers(1000)
    SETTINGS materialize_statistics_on_insert = 1;
"

function profile_columns()
{
    $CLICKHOUSE_CLIENT --query "
        EXPLAIN PLAN
        SELECT count() FROM t_dyn_profile INNER JOIN t_dyn_profile_dim ON t_dyn_profile_dim.id = t_dyn_profile.id WHERE $1
        SETTINGS
            use_statistics = 1,
            optimize_functions_to_subcolumns = 0,
            enable_parallel_replicas = 0,
            query_plan_optimize_join_order_limit = 10,
            query_plan_optimize_join_order_randomize = 0,
            use_hash_table_stats_for_join_reordering = 0
    " --send_logs_level='trace' --send_logs_source_regexp='optimizeJoin' 2>&1 >/dev/null \
        | grep -m1 'estimate statistics t_dyn_profile:' \
        | grep -oE '(\[|, )[A-Za-z_][A-Za-z0-9_.]*: [0-9]+' \
        | sed -E 's/^(\[|, )//; s/: [0-9]+$//' \
        | sort | paste -sd ' '
}

echo "d.Int64 < 100: $(profile_columns 'd.Int64 < 100')"
echo "d < 100: $(profile_columns 'd < 100')"

$CLICKHOUSE_CLIENT --multiquery --query "
    DROP TABLE t_dyn_profile;
    DROP TABLE t_dyn_profile_dim;
"
