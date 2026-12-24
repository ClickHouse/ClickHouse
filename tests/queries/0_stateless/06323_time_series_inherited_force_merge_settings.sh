#!/usr/bin/env bash

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}/work"
trap 'rm -rf "${DATA_DIR}"' EXIT

cat > "${DATA_DIR}/config.xml" <<'EOF'
<clickhouse>
    <merge_tree>
        <min_age_to_force_merge_seconds>60</min_age_to_force_merge_seconds>
        <min_age_to_force_merge_on_partition_only>1</min_age_to_force_merge_on_partition_only>
    </merge_tree>
</clickhouse>
EOF

(cd "${DATA_DIR}/work" && $CLICKHOUSE_LOCAL --config-file "${DATA_DIR}/config.xml" --path "${DATA_DIR}/data" -mn -q "
    SET enable_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 16;
    SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'ts';
    SELECT splitByChar('.', name)[3] AS inner_table, extractAll(engine_full, 'min_partition_age_to_force_merge_seconds = [0-9]+')
    FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '.inner\_id.%' AND name NOT LIKE '.inner\_id.metricfamilies.%'
    ORDER BY inner_table;

    DROP TABLE ts;

    CREATE TABLE ts_override ENGINE = TimeSeries SETTINGS version = 16
    SAMPLES INNER SETTINGS min_age_to_force_merge_seconds = 0
    RECENT SAMPLES INNER SETTINGS min_age_to_force_merge_on_partition_only = 0;
    SELECT splitByChar('.', name)[3] AS inner_table, extractAll(engine_full, 'min_partition_age_to_force_merge_seconds = [0-9]+')
    FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '.inner\_id.%' AND name NOT LIKE '.inner\_id.metricfamilies.%'
    ORDER BY inner_table;
" < /dev/null)
