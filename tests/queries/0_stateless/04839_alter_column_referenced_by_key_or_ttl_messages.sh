#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS key_column;
    CREATE TABLE key_column (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
    ALTER TABLE key_column DROP COLUMN a;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP key a column which is a part of key expression'

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE key_column CLEAR COLUMN a;
" 2>&1 | grep -m1 -oF 'Trying to ALTER CLEAR key a column which is a part of key expression'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS subcolumn;
    CREATE TABLE subcolumn (a Tuple(x UInt64, y UInt64), b UInt64) ENGINE = MergeTree ORDER BY a.x;
    ALTER TABLE subcolumn DROP COLUMN a;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP column a whose subcolumns (`a.x`) are part of key expression'

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE subcolumn CLEAR COLUMN a;
" 2>&1 | grep -m1 -oF 'Trying to ALTER CLEAR column a whose subcolumns (`a.x`) are part of key expression'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS nested_group;
    CREATE TABLE nested_group (\`n.a\` Array(UInt64), \`n.b\` Array(UInt64), x UInt64) ENGINE = MergeTree ORDER BY \`n.a\`;
    ALTER TABLE nested_group DROP COLUMN n;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP key `n.a` (a member of `n`) column which is a part of key expression'

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE nested_group CLEAR COLUMN n;
" 2>&1 | grep -m1 -oF 'Trying to ALTER CLEAR key `n.a` (a member of `n`) column which is a part of key expression'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS sign_column;
    CREATE TABLE sign_column (a UInt64, s Int8) ENGINE = CollapsingMergeTree(s) ORDER BY a;
    ALTER TABLE sign_column DROP COLUMN s;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP sign (s) column'

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE sign_column CLEAR COLUMN s;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP sign (s) column'

# A special column of the engine is named by its role even when it is a key column as well,
# and even when the partition is malformed

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS sign_in_key;
    CREATE TABLE sign_in_key (a UInt64, s Int8) ENGINE = CollapsingMergeTree(s) ORDER BY (a, s);
    ALTER TABLE sign_in_key DROP COLUMN s;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP sign (s) column'

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE sign_in_key CLEAR COLUMN s;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP sign (s) column'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS sign_partition;
    CREATE TABLE sign_partition (a UInt64, s Int8, p UInt64) ENGINE = CollapsingMergeTree(s) PARTITION BY p ORDER BY a;
    ALTER TABLE sign_partition CLEAR COLUMN s IN PARTITION 'nonsense';
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP sign (s) column'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS version_column;
    CREATE TABLE version_column (a UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (a, v);
    ALTER TABLE version_column CLEAR COLUMN v;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP version (v) column'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS is_deleted_column;
    CREATE TABLE is_deleted_column (a UInt64, v UInt64, d UInt8) ENGINE = ReplacingMergeTree(v, d) ORDER BY (a, d);
    ALTER TABLE is_deleted_column CLEAR COLUMN d;
" 2>&1 | grep -m1 -oF 'Trying to ALTER DROP is_deleted (d) column'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS table_ttl;
    CREATE TABLE table_ttl (d Date, a UInt64) ENGINE = MergeTree ORDER BY a TTL d + INTERVAL 1 DAY;
    ALTER TABLE table_ttl DROP COLUMN d;
" 2>&1 | grep -m1 -oF 'Cannot apply ALTER because it breaks the TTL of the table'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS column_ttl;
    CREATE TABLE column_ttl (d Date, a UInt64, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY a;
    ALTER TABLE column_ttl DROP COLUMN d;
" 2>&1 | grep -m1 -oF 'Cannot apply ALTER because it breaks the TTL of column `v`'
