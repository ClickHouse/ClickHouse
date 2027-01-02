#!/usr/bin/env bash
# An incremental backup of a `Log` table on an encrypted disk stores only the appended suffix of a file
# and reads its beginning from the base backup. `RESTORE` must read that beginning still encrypted.
# https://github.com/ClickHouse/ClickHouse/issues/146286

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${WORK_DIR}"' EXIT
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}/disk" "${WORK_DIR}/backups"

cat > "${WORK_DIR}/config.xml" <<XML
<clickhouse>
    <storage_configuration>
        <disks>
            <local><type>local</type><path>${WORK_DIR}/disk/</path></local>
            <enc><type>encrypted</type><disk>local</disk><path>enc/</path><key>1234567812345678</key></enc>
        </disks>
        <policies>
            <encrypted><volumes><main><disk>enc</disk></main></volumes></encrypted>
        </policies>
    </storage_configuration>
    <backups><allowed_path>${WORK_DIR}/backups</allowed_path></backups>
</clickhouse>
XML

${CLICKHOUSE_LOCAL} --config-file "${WORK_DIR}/config.xml" --path "${WORK_DIR}/data" -m -q "
    CREATE TABLE t (s String) ENGINE = Log SETTINGS storage_policy = 'encrypted';
    INSERT INTO t SELECT toString(number) FROM numbers(100);
    BACKUP TABLE t TO File('${WORK_DIR}/backups/base') FORMAT Null;
    INSERT INTO t SELECT toString(number) FROM numbers(100, 100);
    BACKUP TABLE t TO File('${WORK_DIR}/backups/inc') SETTINGS base_backup = File('${WORK_DIR}/backups/base') FORMAT Null;
    RESTORE TABLE t AS t1 FROM File('${WORK_DIR}/backups/inc') FORMAT Null;
    SELECT count(), sum(toUInt64(s)) FROM t1;
"
