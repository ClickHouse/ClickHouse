#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# min_free_disk_ratio_to_perform_insert asks that a share of the disk still be free after an insert
# reserves space for the new part. Documented in
# docs/reference/settings/merge-tree-settings/min-free.mdx: the ratio "is only checked if a positive
# (non-zero) ratio is specified", it "takes into account the keep_free_space_bytes setting", and when
# the disk cannot satisfy it "an exception is thrown and the insert is not executed".
# keep_free_space_bytes is documented in docs/reference/system-tables/disks.mdx as the space that
# ClickHouse keeps free on a disk; the disk then reports that much less free space.
#
# A local disk whose keep_free_space_bytes is larger than the whole partition therefore reports no
# free space at all, and the reservation of the new part is refused before any threshold is looked
# at, so the insert fails and the table stays empty. The same positive ratio, so small that the share
# of the disk it asks for rounds down to a handful of bytes, is satisfied on a normal disk, so there
# the same insert is performed. keep_free_space_bytes only exists in a disk configuration, which is
# why the disk is given to clickhouse-local in its own configuration file.

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_disk_local_reserve"
CONFIG="${WORK}/config.xml"
mkdir -p "${WORK}"

cat > "${CONFIG}" <<XML
<clickhouse>
    <storage_configuration>
        <disks>
            <no_free_space>
                <type>local</type>
                <path>${WORK}/no_free_space/</path>
                <keep_free_space_bytes>1000000000000000000</keep_free_space_bytes>
            </no_free_space>
        </disks>
        <policies>
            <no_free_space_policy>
                <volumes><main><disk>no_free_space</disk></main></volumes>
            </no_free_space_policy>
        </policies>
    </storage_configuration>
</clickhouse>
XML

local_query()
{
    ${CLICKHOUSE_LOCAL} --config-file="${CONFIG}" --path="${WORK}/db" -q "$1" 2>&1
}

# The whole free space of the partition is kept free, so the disk reports 0 free bytes and cannot
# even hold the new part: the insert is refused with NOT_ENOUGH_SPACE and no row is stored.
local_query "
    CREATE TABLE no_free (k UInt8) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'no_free_space_policy';
    INSERT INTO no_free SETTINGS min_free_disk_ratio_to_perform_insert = 0.0000000001 VALUES (1);
" | grep -oF 'NOT_ENOUGH_SPACE'

# The ratio is positive, so it is checked, but 0.0000000001 of the disk is a handful of bytes even on
# a very large one, so the normal disk satisfies it and that insert is performed.
local_query "
    SELECT count() FROM no_free;
    CREATE TABLE has_free (k UInt8) ENGINE = MergeTree ORDER BY k;
    INSERT INTO has_free SETTINGS min_free_disk_ratio_to_perform_insert = 0.0000000001 VALUES (1);
    SELECT count() FROM has_free;
"

rm -rf "${WORK:?}"
