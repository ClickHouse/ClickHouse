#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A failed BACKUP to an archive removes the archive and its lock file. The directory the archive is in
# is not the backup's own, so its other entries, empty directories included, and the directory itself
# must stay. Only a directory the backup had to create for the archive goes again.

WORK_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}/backups/empty" "${WORK_DIR}/backups/filled/other/nested" "${WORK_DIR}/disk/filled/other"

cat > "${WORK_DIR}/config.xml" <<EOF
<clickhouse>
    <storage_configuration>
        <disks>
            <backups>
                <type>local</type>
                <path>${WORK_DIR}/disk/</path>
            </backups>
        </disks>
    </storage_configuration>
    <backups>
        <allowed_path>${WORK_DIR}/backups</allowed_path>
        <allowed_disk>backups</allowed_disk>
    </backups>
</clickhouse>
EOF

for destination in \
    "File('${WORK_DIR}/backups/empty/a.zip')" \
    "File('${WORK_DIR}/backups/filled/a.zip')" \
    "File('${WORK_DIR}/backups/created/a.zip')" \
    "Disk('backups', 'filled/a.zip')" \
    "Disk('backups', 'created/a.zip')"
do
    ${CLICKHOUSE_LOCAL} --config-file "${WORK_DIR}/config.xml" \
        -q "BACKUP DATABASE no_such_database TO ${destination}" 2>&1 | grep -o -m1 UNKNOWN_DATABASE
done

(cd "${WORK_DIR}" && find backups disk -mindepth 1 | LC_ALL=C sort)

rm -rf "${WORK_DIR}"
