#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# Older versions accepted a setting repeated in the definition of a `MergeTree` table, and the last occurrence is in effect.
# A refreshable materialized view replays the definition of its target, and `RESTORE` the definition from the backup:
# both keep the effective value instead of rejecting the definition as a new one with a duplicate setting.
$CLICKHOUSE_LOCAL --path "$dir" -q "CREATE DATABASE d ENGINE = Atomic; CREATE TABLE d.target (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS min_bytes_for_wide_part = 2; INSERT INTO d.target VALUES (42)"
metadata="$dir/metadata/d/target.sql"
sed -i "s/min_bytes_for_wide_part = 2/min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2/" "$metadata"
grep -qF "min_bytes_for_wide_part = 1, min_bytes_for_wide_part = 2" "$metadata" || exit 1

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
USE d;
SELECT * FROM target;

BACKUP TABLE target TO Memory('legacy') FORMAT Null;
RESTORE TABLE target AS restored FROM Memory('legacy') FORMAT Null;
SELECT * FROM restored;
SELECT extractAll(engine_full, 'min_bytes_for_wide_part = \\d+') FROM system.tables WHERE database = 'd' AND name = 'restored';

CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR TO target EMPTY AS SELECT toUInt64(1) AS x;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT * FROM target;
SELECT extractAll(engine_full, 'min_bytes_for_wide_part = \\d+') FROM system.tables WHERE database = 'd' AND name = 'target';

DROP VIEW mv;
DROP TABLE target;
DROP TABLE restored;
DROP DATABASE d;
SQL

rm -rf "$dir"
