#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# clickhouse-disks does not support `cache` disks, selecting one must throw instead of crashing.

base_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
config="${base_dir}/config.xml"
mkdir -p "${base_dir}/blobs"

cat > "${config}" <<XML
<clickhouse>
    <storage_configuration>
        <disks>
            <blob>
                <type>local_blob_storage</type>
                <path>${base_dir}/blobs/</path>
                <metadata_type>plain_rewritable</metadata_type>
                <skip_access_check>true</skip_access_check>
            </blob>
            <cached>
                <type>cache</type>
                <disk>blob</disk>
                <path>${base_dir}/cache/</path>
                <max_size>10000000</max_size>
                <skip_access_check>true</skip_access_check>
            </cached>
        </disks>
    </storage_configuration>
</clickhouse>
XML

clickhouse-disks -C "${config}" --disk cached --query "ls /" 2>&1 | grep -o -m1 "is not supported by clickhouse-disks"
clickhouse-disks -C "${config}" --disk local --query "switch-disk cached" 2>&1 | grep -o -m1 "is not supported by clickhouse-disks"

rm -rf "${base_dir:?}"
