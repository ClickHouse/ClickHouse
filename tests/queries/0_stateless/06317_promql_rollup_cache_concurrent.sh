#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# The failpoints affect concurrent `RESTORE`, `TimeSeries` truncation and rollup publication. PromQL requires ANTLR4.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

truncate_fp=time_series_pause_before_truncating_targets
restore_fp=restore_pause_before_data_restore_tasks
publish_fp=time_series_rollup_pause_before_publish
query="SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_race, 'sum_over_time(m[10s])', 100, 110, 10)"

function rollup_query()
{
    timeout 90 $CLICKHOUSE_CLIENT --enable_time_series_table=1 --enable_time_series_aggregate_functions=1 \
        --use_query_cache=0 --use_time_series_rollup_cache=1 --log_queries=1 --log_queries_probability=1 --log_profile_events=1 -q "$1"
}

function cleanup_rollup()
{
    for fp in "$truncate_fp" "$restore_fp" "$publish_fp"; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $fp"
    done
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ts_race SYNC"
}
trap cleanup_rollup EXIT

rollup_query "
    CREATE TABLE ts_race ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
    INSERT INTO ts_race (metric_name, tags, samples) VALUES ('m', {'job':'x'}, [(100,5.), (110,6.)]);
    $query;
    SYSTEM ENABLE FAILPOINT $truncate_fp;
"
rollup_query "TRUNCATE TABLE ts_race" &
truncating=$!
rollup_query "SYSTEM WAIT FAILPOINT $truncate_fp PAUSE"
# The inner tables still contain the old rows, but the intermediate result must never be published.
rollup_query "$query SETTINGS log_comment = 'race_rollup_during'"
rollup_query "SYSTEM DISABLE FAILPOINT $truncate_fp"
wait "$truncating"
rollup_query "SELECT count() FROM prometheusQueryRange(ts_race, 'sum_over_time(m[10s])', 100, 110, 10)"

# Restore registers tasks for the inner tables. Reading the still-empty table before they start must bypass the cache.
rollup_query "SYSTEM ENABLE FAILPOINT $restore_fp"
rollup_query "
    INSERT INTO ts_race (metric_name, tags, samples) VALUES ('m', {'job':'x'}, [(100,42.)]);
    BACKUP TABLE ts_race TO Memory('rollup_race') FORMAT Null;
    TRUNCATE TABLE ts_race;
    RESTORE TABLE ts_race FROM Memory('rollup_race') FORMAT Null;
" &
restoring=$!
rollup_query "SYSTEM WAIT FAILPOINT $restore_fp PAUSE"
rollup_query "SELECT count() FROM prometheusQueryRange(ts_race, 'sum_over_time(m[10s])', 100, 110, 10)
    SETTINGS log_comment = 'race_rollup_restore'"
rollup_query "SYSTEM DISABLE FAILPOINT $restore_fp"
wait "$restoring"

# Clearing the cache must also invalidate a result waiting for publication.
rollup_query "SYSTEM ENABLE FAILPOINT $publish_fp"
rollup_query "$query SETTINGS log_comment = 'race_rollup_late'" >/dev/null &
writer=$!
rollup_query "SYSTEM WAIT FAILPOINT $publish_fp PAUSE"
rollup_query "SYSTEM CLEAR TIME SERIES CACHES ts_race; SYSTEM DISABLE FAILPOINT $publish_fp"
wait "$writer"
rollup_query "
    $query SETTINGS log_comment = 'race_rollup_retry';
    $query SETTINGS log_comment = 'race_rollup_hit';
    SYSTEM FLUSH LOGS query_log;
    SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheWrites'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
           ProfileEvents['TimeSeriesRollupCacheRejectedWrites']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND startsWith(log_comment, 'race_rollup_')
    ORDER BY log_comment
    SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
"
