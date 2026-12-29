#!/usr/bin/env bash
set -e

# A projection whose columns have two streams with the same file name cannot be created, but a table that already has it is
# restored and loaded, and accepts an `ALTER` that does not add such a projection.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}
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
CREATE TABLE d.t (k UInt64,
    PROJECTION p (SELECT CAST((k, tuple(k)), 'Tuple(\`a.c\` UInt64, a Tuple(b UInt64))'), count() GROUP BY CAST((k, tuple(k)), 'Tuple(\`a.c\` UInt64, a Tuple(b UInt64))')))
ENGINE = MergeTree ORDER BY k;
BACKUP DATABASE d TO File('${WORK_DIR}/backups/b1') FORMAT Null;
"

# The new name has the length of the old one: the backup keeps the sizes of its files.
METADATA_FILE="${WORK_DIR}/backups/b1/metadata/d/t.sql"
sed -i 's/`a\.c`/`a.b`/g' "${METADATA_FILE}"
grep -o '`a\.b`' "${METADATA_FILE}" | wc -l

${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/data_restored" -q "
RESTORE DATABASE d FROM File('${WORK_DIR}/backups/b1') FORMAT Null;
DETACH TABLE d.t;
ATTACH TABLE d.t;
ALTER TABLE d.t ADD COLUMN x UInt8;
INSERT INTO d.t VALUES (1, 2); -- { serverError BAD_ARGUMENTS }
CREATE TABLE d.t_copy AS d.t; -- { serverError BAD_ARGUMENTS }
ALTER TABLE d.t DROP PROJECTION p;
INSERT INTO d.t VALUES (1, 2);
SELECT * FROM d.t;
"

rm -rf "${WORK_DIR}"
