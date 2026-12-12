#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A setting passed explicitly must be marked as changed even if it equals the current value,
# however it is passed: a client option, an HTTP parameter or the settings of a secondary query.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_explicit_setting (k UInt64) ENGINE = MergeTree PARTITION BY k ORDER BY k SETTINGS max_partitions_to_read = 1;
    INSERT INTO t_explicit_setting VALUES (1), (2), (3);
"

# `max_partitions_to_read = -1` overrides the table setting. Not `count()`: the trivial count and the implicit
# count projection answer it without reading the parts, so the partition limit is never checked.
$CLICKHOUSE_CLIENT --max_partitions_to_read=-1 -q "SELECT 'client option', length(groupArray(k)) FROM t_explicit_setting"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&max_partitions_to_read=-1" --data-binary "SELECT 'HTTP parameter', length(groupArray(k)) FROM t_explicit_setting"
$CLICKHOUSE_CLIENT -q "SELECT 'remote', length(groupArray(k)) FROM remote('127.0.0.2', currentDatabase(), t_explicit_setting) SETTINGS max_partitions_to_read = -1"
$CLICKHOUSE_CLIENT -q "SELECT length(groupArray(k)) FROM t_explicit_setting" 2>&1 | grep -o -m1 'TOO_MANY_PARTITIONS'

# An explicit `skip_unavailable_shards = 0` reaches the second hop, where a table function sets it to 1. Port 1 is unused.
$CLICKHOUSE_CLIENT --skip_unavailable_shards=0 --prefer_localhost_replica=0 -q "
    SELECT * FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', view(
        SELECT * FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP},127.0.0.1:1', system.one, SETTINGS skip_unavailable_shards = 1)))
" 2>&1 | grep -o -m1 'ALL_CONNECTION_TRIES_FAILED'

# An HTTP parameter equal to a value derived by `compatibility` survives a reset of `compatibility`.
SESSION_URL="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_06057"
${CLICKHOUSE_CURL} -sS "${SESSION_URL}" --data-binary "SET compatibility = '25.12'"
${CLICKHOUSE_CURL} -sS "${SESSION_URL}&enable_join_runtime_filters=0" --data-binary "
    SELECT 'compatibility', value, changed FROM system.settings WHERE name = 'enable_join_runtime_filters' SETTINGS compatibility = ''"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_explicit_setting"
