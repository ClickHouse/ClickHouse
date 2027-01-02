#!/usr/bin/env bash
# `RESTORE` into an existing table with `allow_different_table_def` reads the types in the backup as stored
# definitions: a legacy `Nullable(SimpleAggregateFunction(min, UInt64))` is `SimpleAggregateFunction(min, Nullable(UInt64))`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${WORK_DIR}"' EXIT
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}/backups"

cat > "${WORK_DIR}/config.xml" <<XML
<clickhouse>
    <backups><allowed_path>${WORK_DIR}/backups</allowed_path></backups>
</clickhouse>
XML

${CLICKHOUSE_LOCAL} --config-file "${WORK_DIR}/config.xml" --path "${WORK_DIR}/source" -m -q "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t (k UInt64, v SimpleAggregateFunction(min, Nullable(UInt64))) ENGINE = MergeTree ORDER BY k;
    INSERT INTO db.t VALUES (1, 7);
    BACKUP TABLE db.t TO File('${WORK_DIR}/backups/b') FORMAT Null;
"

# Spell the type as an older server did.
METADATA=$(find "${WORK_DIR}/backups/b" -name 't.sql')
sed -i 's/SimpleAggregateFunction(min, Nullable(UInt64))/Nullable(SimpleAggregateFunction(min, UInt64))/' "${METADATA}"
grep -c 'Nullable(SimpleAggregateFunction(min, UInt64))' "${METADATA}"

${CLICKHOUSE_LOCAL} --config-file "${WORK_DIR}/config.xml" --path "${WORK_DIR}/target" -m -q "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t (k UInt64, v SimpleAggregateFunction(min, Nullable(UInt64))) ENGINE = MergeTree ORDER BY k;
    RESTORE TABLE db.t FROM File('${WORK_DIR}/backups/b') SETTINGS allow_different_table_def = 1 FORMAT Null;
    SELECT * FROM db.t;
"
