#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An element of a disk definition that nothing reads is reported by its name. In a definition written in a query
# the name can contain a dot, a square bracket, or a backslash, which have a special meaning in a config key,
# so the keys of such elements are escaped (the backslash as well). The escaping is removed before reporting,
# by the exact inverse of what the keys were escaped with: the name is reported as it is written.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_disk"
rm -rf "${DIR}"
mkdir -p "${DIR}/disks"

cat > "${DIR}/config.xml" <<EOF
<clickhouse>
    <custom_local_disks_base_directory>${DIR}/disks/</custom_local_disks_base_directory>
</clickhouse>
EOF

for NAME in 'do.t' 'back\\slash' 'backslash\\.dot' 'bracket[x' 'all\\of.them[0]'
do
    ${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" -q "
        CREATE TABLE unknown_element (x UInt32) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = disk(type = local, path = '${DIR}/disks/unknown/', \`${NAME}\` = 1)
    " 2>&1 | grep -oE "Unknown element in the definition of the disk [^:]+: [^ ]+\." | head -n 1 | sed -E 's/of the disk [^:]+:/of the disk:/'
done

rm -rf "${DIR}"
