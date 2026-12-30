#!/usr/bin/env bash
set -e

# A table whose `Nested` structure has a `SimpleAggregateFunction` array with other sizes than the other arrays cannot be
# created or attached with a full definition, but a table created by an older version stays restorable and accepts an `ALTER`
# that does not touch the structure.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=${CLICKHOUSE_TMP}/06414_simple_aggregate_function_array_in_nested_restore_${CLICKHOUSE_DATABASE}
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

${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/data" -q "
CREATE DATABASE d ENGINE = Atomic;
CREATE TABLE d.t (k UInt32, \`n.a\` SimpleAggregateFunction(any, Array(UInt64)), \`n.b\` SimpleAggregateFunction(any, Array(UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO d.t VALUES (1, [1, 2], [10, 20]);
BACKUP DATABASE d TO File('${WORK_DIR}/backups/b1') FORMAT Null;
"

# `max` has the length of `any`: the backup keeps the sizes of its files.
METADATA_FILE="${WORK_DIR}/backups/b1/metadata/d/t.sql"
sed -i 's/`n.a` SimpleAggregateFunction(any,/`n.a` SimpleAggregateFunction(max,/' "${METADATA_FILE}"
grep -c 'SimpleAggregateFunction(max,' "${METADATA_FILE}"

${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/data_restored" -q "
RESTORE DATABASE d FROM File('${WORK_DIR}/backups/b1') FORMAT Null;
DETACH TABLE d.t;
ATTACH TABLE d.t;
ALTER TABLE d.t ADD COLUMN x UInt8;
SELECT * FROM d.t;
ALTER TABLE d.t ADD COLUMN \`n.c\` SimpleAggregateFunction(any, Array(UInt64)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE d.t_copy AS d.t; -- { serverError BAD_ARGUMENTS }
ATTACH TABLE d.t_full UUID '00000000-0000-0000-0000-000000006414'
(k UInt32, \`n.a\` SimpleAggregateFunction(max, Array(UInt64)), \`n.b\` SimpleAggregateFunction(any, Array(UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
ALTER TABLE d.t DROP COLUMN \`n.b\`;
SELECT name, type FROM system.columns WHERE database = 'd' AND table = 't' ORDER BY position;
"

rm -rf "${WORK_DIR}"
