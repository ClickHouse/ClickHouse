#!/usr/bin/env bash

# The MergeTree settings of the server configuration win over the merge settings generated for the inner tables.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CONFIG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"

cat > "$CONFIG" <<XML
<clickhouse>
    <merge_tree>
        <merge_selector_base>7</merge_selector_base>
        <min_age_to_force_merge_seconds>60</min_age_to_force_merge_seconds>
        <min_age_to_force_merge_on_partition_only>1</min_age_to_force_merge_on_partition_only>
    </merge_tree>
</clickhouse>
XML

QUERY="
SET allow_experimental_time_series_table = 1;
CREATE TABLE ts ENGINE = TimeSeries;
SELECT extract(name, '^\.inner_id\.(\w+)\.') AS inner_table, extractAll(engine_full, '\w*merge\w* = \d+')
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.%samples.%' ORDER BY inner_table;
"

echo "-- the default configuration"
$CLICKHOUSE_LOCAL --query "$QUERY"

echo "-- a configuration with merge settings"
$CLICKHOUSE_LOCAL --config-file "$CONFIG" --query "$QUERY"

rm "$CONFIG"
