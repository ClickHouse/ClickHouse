#!/usr/bin/env bash

# A table of an earlier version with a stored column `n` next to a stored array `n.a` still loads and can be restored,
# and an `ALTER` that adds no such array works on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=${CLICKHOUSE_TMP}/06564_refuse_column_next_to_nested_arrays_${CLICKHOUSE_DATABASE}
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}/backups"

CONFIG="${WORK_DIR}/config.xml"
cat > "${CONFIG}" <<EOL
<clickhouse>
    <backups>
        <allowed_path>${WORK_DIR}/backups</allowed_path>
    </backups>
</clickhouse>
EOL

${CLICKHOUSE_LOCAL} --path "${WORK_DIR}/data" --send_logs_level=warning -q "
CREATE DATABASE d ENGINE = Atomic;
ATTACH TABLE d.t UUID '00000000-0000-0000-0000-000000006564' (k UInt8, n UInt8, \`n.a\` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
" 2>&1 | grep -o "Column n cannot be in one table with the array \`n.a\`"

${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/data" -q "
CREATE TABLE d.copy AS d.t; -- { serverError BAD_ARGUMENTS }
ALTER TABLE d.t ADD COLUMN x UInt8;
ALTER TABLE d.t ADD COLUMN \`n.b\` Array(UInt8); -- { serverError BAD_ARGUMENTS }
BACKUP TABLE d.t TO File('${WORK_DIR}/backups/b') FORMAT Null;
RESTORE TABLE d.t AS d.restored FROM File('${WORK_DIR}/backups/b') FORMAT Null;
SELECT table, groupArray(name) FROM (SELECT * FROM system.columns WHERE database = 'd' ORDER BY position) GROUP BY table ORDER BY table;
ALTER TABLE d.t RENAME COLUMN n TO y;
INSERT INTO d.t VALUES (1, 2, [3], 4);
SELECT * FROM d.t;
"

rm -rf "${WORK_DIR}"
