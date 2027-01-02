#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A definition written by an older version may state a setting more than once, and the last occurrence is in effect.
# A new definition cannot repeat a setting, so the legacy one is made by editing the metadata file.
# An ALTER is compared with the last occurrence, so a value equal only to an earlier occurrence is still a change and is checked.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

$CLICKHOUSE_LOCAL --path "$dir" -q "CREATE TABLE t_granularity_repeated (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760"
metadata="$dir/metadata/default/t_granularity_repeated.sql"
sed -i "s/index_granularity_bytes = 10485760/index_granularity_bytes = 0, index_granularity_bytes = 10485760/" "$metadata"
grep -qF "index_granularity_bytes = 0, index_granularity_bytes = 10485760" "$metadata" || exit 1

# The table is adaptive, so switching it to the non-adaptive mark format is rejected.
$CLICKHOUSE_LOCAL --path "$dir" -q "ALTER TABLE t_granularity_repeated MODIFY SETTING index_granularity_bytes = 0" 2>&1 | grep -o -m1 'READONLY_SETTING'

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
SELECT 'bytes_after_rejected', extractAll(create_table_query, 'index_granularity_bytes = \\d+')
FROM system.tables WHERE database = currentDatabase() AND name = 't_granularity_repeated';

-- The effective value itself is a no-op and is allowed.
ALTER TABLE t_granularity_repeated MODIFY SETTING index_granularity_bytes = 10485760;

INSERT INTO t_granularity_repeated SELECT number FROM numbers(1000);
SELECT 'total', count(), sum(a) FROM t_granularity_repeated;

DROP TABLE t_granularity_repeated;
SQL

rm -rf "$dir"
