#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A disk whose section `locations` has no local location is rejected with a configuration error.

# A dynamic disk definition is a flat list, so `locations` there has no locations at all.
ERROR=$(${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE no_local_location (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(type = local_blob_storage, path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_DATABASE}_blobs/', locations = '')
" 2>&1)
echo "$ERROR" | grep -oF "INVALID_CONFIG_PARAMETER" | head -n 1
echo "$ERROR" | grep -oF "has no local location" | head -n 1

CONFIG="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_locations.xml"

write_config()
{
    cat > "${CONFIG}" <<XML
<clickhouse>
    <storage_configuration>
        <disks>
            <multiple_locations>
                <type>object_storage</type>
                <metadata_type>local</metadata_type>
                <metadata_path>${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_metadata/</metadata_path>
                <locations>$1</locations>
            </multiple_locations>
        </disks>
    </storage_configuration>
</clickhouse>
XML
}

location()
{
    echo "<$1><local>$2</local><enabled>true</enabled><object_storage_type>local</object_storage_type><path>${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_$1/</path></$1>"
}

query_disk()
{
    ${CLICKHOUSE_LOCAL} --config-file="${CONFIG}" --path="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_db" \
        -q "SELECT name FROM system.disks WHERE name = 'multiple_locations'" 2>&1
}

rm -rf "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_one"

# No locations.
write_config ""
ERROR=$(query_disk)
echo "$ERROR" | grep -oF "INVALID_CONFIG_PARAMETER" | head -n 1
echo "$ERROR" | grep -oF "has no local location" | head -n 1

# A single location that is not local.
write_config "$(location one false)"
ERROR=$(query_disk)
echo "$ERROR" | grep -oF "INVALID_CONFIG_PARAMETER" | head -n 1
echo "$ERROR" | grep -oF "has no local location" | head -n 1
# The definition is refused before its location is built: building a local location creates its directory.
[ -e "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_one" ] && echo "built" || echo "not built"

# A local location next to a non-local one passes the check, in both orders: both locations are built.
for LOCATIONS in "$(location one false)$(location two true)" "$(location two true)$(location one false)"; do
    rm -rf "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_one" "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_two"
    write_config "${LOCATIONS}"
    query_disk | grep -cF "has no local location"
    [ -e "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_one" ] && [ -e "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_two" ] && echo "built" || echo "not built"
done

# The same configuration with a local location works.
write_config "$(location one true)"
query_disk

rm -rf "${CONFIG}" "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_db" "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_one" "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_two" \
    "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_DATABASE}_metadata" "${CLICKHOUSE_DISKS_FILES:?}/${CLICKHOUSE_DATABASE}_blobs"
