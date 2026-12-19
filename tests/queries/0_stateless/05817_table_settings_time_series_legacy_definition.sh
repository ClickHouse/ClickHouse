#!/usr/bin/env bash
#
# A `TimeSeries` table whose stored definition predates the `version` setting is converted when it is loaded: it gets
# `version = 0`, and `recent_samples_ttl_seconds = 0` without a recent samples target. `system.table_settings` shows the
# settings of the converted definition, which the table uses, not the defaults for a new table. The stored definition
# is written into a clickhouse-local data directory as an older server stored it, and the next start loads it: a
# full-definition `ATTACH` of a `TimeSeries` table with inner tables is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data="${CLICKHOUSE_TMP:?}/05817_data"
rm -rf "$data"

local_query()
{
    $CLICKHOUSE_LOCAL --path="$data" "$@"
}

# The table creates the directory of the database's metadata.
local_query -q "CREATE TABLE placeholder (x UInt8) ENGINE = Memory; DROP TABLE placeholder SYNC"

uuid=$(local_query -q "SELECT generateUUIDv4()")
cat > "$data/metadata/default/ts_legacy.sql" <<EOF
ATTACH TABLE _ UUID '${uuid}'
(
    \`metric_name\` String
)
ENGINE = TimeSeries
EOF

echo "--- the settings the table uses"
local_query -q "
    SELECT name, value, changed, inherited FROM system.table_settings
    WHERE database = currentDatabase() AND table = 'ts_legacy' AND name IN ('version', 'recent_samples_ttl_seconds')
    ORDER BY name"

# `create_table_query` states `version = 0` of such a table, the stored definition does not.
echo "--- the stored definition still states neither setting"
grep -cE 'version|recent_samples_ttl_seconds' "$data/metadata/default/ts_legacy.sql"

rm -rf "$data"
