#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# Older definitions could repeat `auto_statistics_types`. An unrelated `ALTER` must preserve its effective value.
$CLICKHOUSE_LOCAL --path "$dir" -q "
    SET allow_statistics = 1;
    CREATE TABLE t_repeated_statistics_types (f UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic';"
metadata="$dir/metadata/default/t_repeated_statistics_types.sql"
sed -i "s/auto_statistics_types = 'basic'/auto_statistics_types = 'basic,uniq_v2', auto_statistics_types = 'basic'/" "$metadata"
grep -qF "auto_statistics_types = 'basic,uniq_v2'" "$metadata" || exit 1

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
SET allow_statistics = 1;
SELECT 'after startup', statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_repeated_statistics_types';

ALTER TABLE t_repeated_statistics_types MODIFY SETTING index_granularity = 8192;

SELECT 'after MODIFY SETTING', statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_repeated_statistics_types';

DETACH TABLE t_repeated_statistics_types;
ATTACH TABLE t_repeated_statistics_types;

SELECT 'after ATTACH', statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_repeated_statistics_types';

DROP TABLE t_repeated_statistics_types;
SQL

rm -rf "$dir"
