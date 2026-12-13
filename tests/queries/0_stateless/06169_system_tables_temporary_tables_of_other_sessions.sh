#!/usr/bin/env bash

# The system tables that list parts, mutations and cache entries must not show the temporary tables of
# any session: all of them live in the database `_temporary_and_external_tables`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
session="${CLICKHOUSE_DATABASE}_victim"
cache_settings="use_columns_cache = 1, enable_writes_to_columns_cache = 1, enable_reads_from_columns_cache = 1"
views="parts parts_columns projection_parts projection_parts_columns detached_parts mutations columns_cache"

function victim()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${session}" -d "$1"
}

function attacker()
{
    $CLICKHOUSE_CLIENT --user "$user" -q "$1"
}

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password"
for view in $views graphite_retentions; do
    $CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.$view TO $user"
done

columns="(id UInt64, card String, v UInt64, PROJECTION p (SELECT card, count() GROUP BY card))"
engine="ENGINE = MergeTree PARTITION BY card ORDER BY id"
graphite="(Path String, Time DateTime, Value Float64, Version UInt32) ENGINE = GraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time)"

victim "CREATE TEMPORARY TABLE tmp $columns $engine"
victim "INSERT INTO tmp VALUES (1, 'secret-partition-a', 1), (2, 'secret-partition-b', 2)"
victim "ALTER TABLE tmp DETACH PARTITION 'secret-partition-b'"
victim "ALTER TABLE tmp DELETE WHERE card = 'secret-predicate' SETTINGS mutations_sync = 1"
victim "SELECT * FROM tmp FORMAT Null SETTINGS $cache_settings"
victim "CREATE TEMPORARY TABLE tmp_graphite $graphite"
uuid=$(victim "SELECT uuid FROM system.tables WHERE is_temporary AND name = 'tmp'")
graphite_uuid=$(victim "SELECT uuid FROM system.tables WHERE is_temporary AND name = 'tmp_graphite'")
[[ $uuid =~ ^[0-9a-f-]{36}$ && $graphite_uuid =~ ^[0-9a-f-]{36}$ ]] && echo "temporary tables created"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t_ordinary $columns $engine"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_ordinary VALUES (1, 'secret-partition-a', 1), (2, 'secret-partition-b', 2)"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ordinary DETACH PARTITION 'secret-partition-b'"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_ordinary DELETE WHERE card = 'secret-predicate' SETTINGS mutations_sync = 1"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_graphite $graphite"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_ordinary TO $user"

echo "direct read by another user"
attacker "SELECT * FROM tmp" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
attacker "SELECT * FROM _temporary_and_external_tables.\`_tmp_$uuid\`" 2>&1 | grep -o -m1 "DATABASE_ACCESS_DENIED"

echo "temporary tables seen by another user"
for view in $views; do
    echo "$view" \
        "$(attacker "SELECT count() FROM system.$view WHERE table = '_tmp_$uuid'")" \
        "$(attacker "SELECT count() FROM system.$view WHERE database = '_temporary_and_external_tables'")"
done
attacker "SELECT 'graphite_retentions', countIf(has(Tables.table, '_tmp_$graphite_uuid')),
    countIf(has(Tables.database, '_temporary_and_external_tables')) FROM system.graphite_retentions"

echo "ordinary tables seen by another user"
for view in $views; do
    for _ in {1..5}; do
        # Another test can evict the entries of the columns cache, so fill it again before each check.
        $CLICKHOUSE_CLIENT -q "SELECT * FROM t_ordinary FORMAT Null SETTINGS $cache_settings"
        visible=$(attacker "SELECT count() > 0 FROM system.$view WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't_ordinary'")
        [[ $visible = 1 || $view != columns_cache ]] && break
    done
    echo "$view $visible"
done
attacker "SELECT 'graphite_retentions', countIf(arrayExists((d, t) -> d = '${CLICKHOUSE_DATABASE}' AND t = 't_graphite',
    Tables.database, Tables.table)) > 0 FROM system.graphite_retentions"

echo "temporary tables seen by their own session"
victim "SELECT 'parts', count() FROM system.parts WHERE table = '_tmp_$uuid'"
victim "SELECT 'mutations', count() FROM system.mutations WHERE table = '_tmp_$uuid'"
victim "SELECT 'rows', count() FROM tmp"

victim "DROP TEMPORARY TABLE tmp"
victim "DROP TEMPORARY TABLE tmp_graphite"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_ordinary"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_graphite"
$CLICKHOUSE_CLIENT -q "DROP USER $user"
