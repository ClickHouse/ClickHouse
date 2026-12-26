#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A temporary table lives in `_temporary_and_external_tables` as `_tmp_<uuid>`, and every table-level
# privilege on that database is granted to everyone, because a query can only name the temporary tables
# of its own session. The system tables that walk the catalog or the process lists, and the hints in
# error messages, must therefore show that database only to the owning session: a user with SELECT on
# `system.parts` must not see the partition values, part names or mutation commands of the temporary
# tables of other sessions.

user="user_${CLICKHOUSE_DATABASE}"
session="${CLICKHOUSE_DATABASE}_owner"
owner() { ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${session}" -d "$1"; }

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password"
for t in parts parts_columns projection_parts projection_parts_columns detached_parts mutations merges moves graphite_retentions columns_cache; do
    $CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.$t TO $user"
done

owner "CREATE TEMPORARY TABLE t (id UInt64, card String, PROJECTION p (SELECT card, count() GROUP BY card)) ENGINE = MergeTree PARTITION BY card ORDER BY id"
owner "INSERT INTO t VALUES (1, 'secret-partition'), (2, 'other'), (3, 'detach-me')"
# Matches no row, so every part survives; the literal is what must stay hidden in system.mutations.
owner "ALTER TABLE t DELETE WHERE card = 'secret-literal' SETTINGS mutations_sync = 1"
owner "ALTER TABLE t DETACH PARTITION 'detach-me'"
owner "SELECT sum(id) FROM t FORMAT Null SETTINGS use_columns_cache = 1, enable_writes_to_columns_cache = 1"
owner "CREATE TEMPORARY TABLE g (Path String, Time DateTime, Value Float64, Version UInt32) ENGINE = GraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time)"
t_uuid=$(owner "SELECT uuid FROM system.tables WHERE is_temporary AND name = 't'")
g_name="_tmp_$(owner "SELECT uuid FROM system.tables WHERE is_temporary AND name = 'g'")"

echo "-- another user sees no temporary table of other sessions"
for t in parts parts_columns projection_parts projection_parts_columns detached_parts mutations merges moves columns_cache; do
    $CLICKHOUSE_CLIENT --user "$user" -q "SELECT '$t', count() FROM system.$t WHERE database = '_temporary_and_external_tables'"
done
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT 'graphite_retentions', count() FROM system.graphite_retentions WHERE has(Tables.database, '_temporary_and_external_tables')"
# A near miss of the real name must not be corrected to it by the hint in the error message.
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT * FROM \`_tmp_${t_uuid%?}z\`" 2>&1 | grep -c "$t_uuid" | sed 's/^/hint\t/'

echo "-- the session still sees its own temporary tables"
owner "SELECT 'parts', count() > 0 FROM system.parts WHERE database = '_temporary_and_external_tables' AND table = '_tmp_${t_uuid}' AND active"
owner "SELECT 'projection_parts', count() > 0 FROM system.projection_parts WHERE database = '_temporary_and_external_tables' AND table = '_tmp_${t_uuid}' AND active"
owner "SELECT 'mutations', count() FROM system.mutations WHERE database = '_temporary_and_external_tables' AND table = '_tmp_${t_uuid}'"
owner "SELECT 'detached_parts', count() FROM system.detached_parts WHERE database = '_temporary_and_external_tables' AND table = '_tmp_${t_uuid}'"
owner "SELECT 'graphite_retentions', count() > 0 FROM system.graphite_retentions WHERE has(Tables.table, '${g_name}')"

owner "DROP TEMPORARY TABLE t"
owner "DROP TEMPORARY TABLE g"
$CLICKHOUSE_CLIENT -q "DROP USER $user"
