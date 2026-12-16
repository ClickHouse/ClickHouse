#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The argument `include = 'name'` of a dynamic disk adds the elements of the section `name` of the substitutions file
# of the server (`include_from`) to the configuration of the disk. It is allowed by the setting
# `dynamic_disk_allow_include`, which is checked for a query, but not when a table is loaded at startup.

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR}"
mkdir -p "${DIR}/disks"

cat > "${DIR}/substitutions.xml" <<EOF
<clickhouse>
    <blobs>
        <path>${DIR}/disks/blobs/</path>
    </blobs>
    <whole_disk>
        <type>local_blob_storage</type>
        <path>${DIR}/disks/whole/</path>
    </whole_disk>
    <outside>
        <path>${DIR}/outside/</path>
    </outside>
</clickhouse>
EOF

cat > "${DIR}/config.xml" <<EOF
<clickhouse>
    <include_from>${DIR}/substitutions.xml</include_from>
    <custom_local_disks_base_directory>${DIR}/disks/</custom_local_disks_base_directory>
</clickhouse>
EOF

# Prints the result of the queries, or the error code if they fail.
run()
{
    local out
    if out=$(${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" --path "${DIR}/data" "$@" 2>&1); then
        echo "${out}"
    else
        echo "${out}" | grep -oE '\([A-Z_]+\)' | head -n 1
    fi
}

ALLOW="--dynamic_disk_allow_include=1"

echo "disabled by default"
run -q "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local_blob_storage, include = 'blobs')"

echo "allowed by the setting"
run ${ALLOW} -q "
    CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local_blob_storage, include = 'blobs');
    INSERT INTO t VALUES (1), (2);
    SELECT count() FROM t"
echo "files in the path of the section: $(find "${DIR}/disks/blobs" -type f 2>/dev/null | head -n 1 | wc -l)"

echo "the table is loaded at startup without the setting"
run -q "SELECT count() FROM t"

echo "an ATTACH query is checked like a CREATE query"
run -q "DETACH TABLE t; ATTACH TABLE t"
run ${ALLOW} -q "DETACH TABLE t; ATTACH TABLE t; SELECT count() FROM t"

# The elements of the section stand in the place of `include`, and of the elements with the same name the first one is
# used, as in any configuration. So the section decides if `include` is written before the keys of the definition.
echo "the place of include"
run ${ALLOW} -q "
    CREATE TABLE include_first (x UInt8) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = disk(name = 'include_first', include = 'whole_disk', type = local, path = '${DIR}/disks/own_first/');
    CREATE TABLE include_last (x UInt8) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = disk(name = 'include_last', type = local, path = '${DIR}/disks/own_last/', include = 'whole_disk');
    INSERT INTO include_first VALUES (1);
    INSERT INTO include_last VALUES (1);
    SELECT name, type FROM system.disks WHERE name IN ('include_first', 'include_last') ORDER BY name"
echo "include_first: files in the path of the section: $(find "${DIR}/disks/whole" -type f 2>/dev/null | head -n 1 | wc -l), of the definition: $(find "${DIR}/disks/own_first" -type f 2>/dev/null | head -n 1 | wc -l)"
echo "include_last: files in the path of the definition: $(find "${DIR}/disks/own_last" -type f 2>/dev/null | head -n 1 | wc -l)"

echo "the values of the section are checked like the values of the definition"
run ${ALLOW} -q "CREATE TABLE outside (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local_blob_storage, include = 'outside')"

echo "a section that does not exist"
run ${ALLOW} -q "CREATE TABLE missing (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local_blob_storage, include = 'no_such_section')"

rm -rf "${DIR}"
