#!/usr/bin/env bash
# A backup of a pre-versioned `TimeSeries` materialized view must restore its version-0
# inner table, retain the view definition, and preserve all time-series samples.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
dir=$(mktemp -d "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}.XXXXXX")
dir=$(cd "$dir" && pwd)
trap 'rm -rf -- "$dir"' EXIT
backup="$dir/backup"
mv_uuid=10000000-0000-4000-8000-000000000001
inner_table=".inner_id.$mv_uuid"

local_query()
{
    local data_path=$1
    shift
    $CLICKHOUSE_LOCAL --path="$data_path" --allow_experimental_time_series_table=1 \
        --database_replicated_allow_explicit_uuid=1 --ignore_drop_queries_probability=0 \
        --param_backup="$backup/" "$@" -- --backups.allowed_path="$backup"
}

local_query "$dir/source" --param_target="$inner_table" -q "
    CREATE MATERIALIZED VIEW mv_ts_legacy UUID '$mv_uuid' ENGINE = TimeSeries SETTINGS version = 0 AS SELECT 1 AS a;
    INSERT INTO {target:Identifier} (metric_name, tags, time_series)
        SELECT 'cpu', map('host', 'a'), [(toDateTime64('2026-01-01 00:00:00', 3), 1.5)]
        UNION ALL
        SELECT 'mem', map('host', 'b'), [(toDateTime64('2026-01-01 00:00:10', 3), 100)];
    SELECT count() = 1 AND countIf(position(engine_full, 'version = 0') > 0) = 1
        FROM system.tables WHERE database = currentDatabase() AND engine = 'TimeSeries';
    SELECT metric_name, tags['host'], length(time_series) FROM {target:Identifier} ORDER BY metric_name;
    BACKUP TABLE mv_ts_legacy TO File({backup:String}) FORMAT Null;
    DROP TABLE mv_ts_legacy SYNC;
"

# Emulate the old backup's engine clause in its view metadata only. A regular CREATE writes
# an explicit version and may also add the recent-samples TTL; the old view had neither.
metadata="$backup/metadata/default/mv_ts_legacy.sql"
sed -E 's/(ENGINE = TimeSeries) SETTINGS version = 0(, recent_samples_ttl_seconds = [0-9]+)?( AS SELECT 1 AS a)$/\1\3/' \
    "$metadata" > "$dir/legacy-view.sql"
if ! grep -qF 'ENGINE = TimeSeries AS SELECT 1 AS a' "$dir/legacy-view.sql"; then
    echo 'Could not produce the versionless TimeSeries view fixture' >&2
    exit 1
fi
mv -- "$dir/legacy-view.sql" "$metadata"

# Use a fresh catalog. Only the backup can supply the definition or any of the samples.
local_query "$dir/restored" -q "
    RESTORE TABLE mv_ts_legacy FROM File({backup:String}) FORMAT Null;
    SELECT positionCaseInsensitive(create_table_query, 'version =') = 0
        FROM system.tables WHERE database = currentDatabase() AND name = 'mv_ts_legacy';
    SELECT count() = 1 AND countIf(position(engine_full, 'version = 0') > 0) = 1
        FROM system.tables WHERE database = currentDatabase() AND engine = 'TimeSeries';
    SELECT metric_name, tags['host'], length(time_series)
        FROM merge(currentDatabase(), '^[.]inner_id[.][0-9a-f-]+$') ORDER BY metric_name;
"
