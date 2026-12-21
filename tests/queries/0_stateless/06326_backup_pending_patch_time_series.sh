#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-ordinary-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "
SET allow_experimental_time_series_table = 1;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 10
    SAMPLES INNER ENGINE = MergeTree ORDER BY (id, timestamp)
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"

function samples_table()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT concat('.inner_id.samples.', toString(uuid)) FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

# TimeSeries delegates to several inner tables with separate paths in the same archive.
samples=$(samples_table ts)
${CLICKHOUSE_CLIENT} -q "
SET allow_experimental_time_series_table = 1;
SYSTEM STOP MERGES \`$samples\`;
INSERT INTO \`$samples\` (timestamp, value) VALUES (0, 0), (1, 3);
UPDATE \`$samples\` SET value = 7 WHERE timestamp = 0 SETTINGS enable_lightweight_update = 1;
SELECT value FROM \`$samples\` ORDER BY timestamp;
SELECT sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = '$samples' AND active AND startsWith(name, 'patch-');
BACKUP TABLE ts TO ${backup} FORMAT Null;
SELECT sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = '$samples' AND active AND startsWith(name, 'patch-');
RESTORE TABLE ts AS restored FROM ${backup} FORMAT Null;
"

restored=$(samples_table restored)
${CLICKHOUSE_CLIENT} -q "
SELECT value FROM \`$restored\` ORDER BY timestamp;
DROP TABLE restored, ts SYNC;
"
