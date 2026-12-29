#!/usr/bin/env bash
set -e

# `RESTORE` accepts a stored `TTL ... GROUP BY ... SET` that assigns only some arrays of a `Nested` structure with shared
# offsets. The table must still accept every `ALTER` that does not state a new TTL or make another rule partial, and a mutation
# must still apply such a TTL.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=${CLICKHOUSE_TMP}/06415_ttl_group_by_set_some_nested_arrays_restore_${CLICKHOUSE_DATABASE}
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}/backups"

CONFIG="${WORK_DIR}/config.xml"
cat > "${CONFIG}" <<EOF
<clickhouse>
    <backups>
        <allowed_path>${WORK_DIR}/backups</allowed_path>
    </backups>
</clickhouse>
EOF

# The first rule of `d.t` assigns only `n.a`, the second one assigns every array. `d.key` has the array that is not assigned in
# its sorting key.
${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/data" -q "
CREATE DATABASE d ENGINE = Atomic;
CREATE TABLE d.t (k UInt32, \`n.a\` Array(UInt64), \`n.b\` Array(UInt64), d UInt64)
ENGINE = MergeTree ORDER BY k
TTL toDateTime('2100-01-01 00:00:00', 'UTC') + k GROUP BY k SET \`n.a\` = groupArray(d),
    toDateTime('2100-01-01 00:00:00', 'UTC') + k + 1 GROUP BY k SET \`n.a\` = groupArray(d), \`n.b\` = groupArray(d)
SETTINGS share_nested_offsets = 0;
CREATE TABLE d.key (k UInt64, id UInt64, \`n.a\` Array(UInt64), \`n.b\` Array(UInt64), ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, n.a)
TTL ts GROUP BY k SET \`n.b\` = any(\`n.b\`), v = sum(v)
SETTINGS share_nested_offsets = 0;
BACKUP TABLE d.t, TABLE d.key TO File('${WORK_DIR}/backups/b1') FORMAT Null;
"

# `CREATE` refuses such a TTL with shared offsets, so turn the setting on in the backup. The size of the files stays the same.
for table in t key
do
    METADATA_FILE="${WORK_DIR}/backups/b1/metadata/d/${table}.sql"
    grep -q 'share_nested_offsets = 0' "${METADATA_FILE}"
    sed -i 's/share_nested_offsets = 0/share_nested_offsets = 1/' "${METADATA_FILE}"
done

${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/data_restored" -q "
CREATE DATABASE d ENGINE = Atomic;
RESTORE TABLE d.t, TABLE d.key FROM File('${WORK_DIR}/backups/b1') FORMAT Null;
SELECT name, 'shared', create_table_query LIKE '%share_nested_offsets = 1%' FROM system.tables WHERE database = 'd' ORDER BY name;

ALTER TABLE d.t ADD COLUMN x UInt8;
-- The rename also changes the text of the TTL.
ALTER TABLE d.t RENAME COLUMN d TO e;
-- The second rule would become partial.
ALTER TABLE d.t ADD COLUMN \`n.c\` Array(UInt64); -- { serverError BAD_TTL_EXPRESSION }
-- The same partial SET, but stated in a new TTL.
ALTER TABLE d.t MODIFY TTL toDateTime('2100-01-01 00:00:00', 'UTC') + k GROUP BY k SET \`n.a\` = groupArray(e); -- { serverError BAD_TTL_EXPRESSION }
SELECT name FROM system.columns WHERE database = 'd' AND table = 't' ORDER BY position;

-- A row removed by a lightweight delete is not aggregated and keeps its own values.
SET mutations_sync = 2, lightweight_deletes_sync = 2;
SYSTEM STOP TTL MERGES d.key;
INSERT INTO d.key VALUES (1, 1, [1], [11], '2099-01-01 00:00:00', 100), (1, 2, [2], [22], '2099-01-01 00:00:00', 5), (1, 3, [3], [33], '2099-01-01 00:00:00', 6);
DELETE FROM d.key WHERE id = 1;
ALTER TABLE d.key UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM d.key ORDER BY k;
SELECT k, id, n.a, n.b, v FROM d.key WHERE NOT _row_exists ORDER BY k, id SETTINGS apply_deleted_mask = 0;
"

rm -rf "${WORK_DIR}"
