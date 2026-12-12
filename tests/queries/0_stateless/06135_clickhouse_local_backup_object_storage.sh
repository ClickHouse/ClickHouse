#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3 and Azure
# BACKUP and RESTORE to S3 and AzureBlobStorage in clickhouse-local. RESTORE goes to an object storage
# disk of the same kind, so the data is copied natively, as BACKUP does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

s3_location="'http://localhost:11111/test/backups/${CLICKHOUSE_TEST_UNIQUE_NAME}/b', 'test', 'testtest'"

azure_conn="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;"
# Azure container names allow only lowercase letters, digits and hyphens.
db_suffix="${CLICKHOUSE_DATABASE//_/-}"
azure_container="cont-${db_suffix,,}"
azure_location="'${azure_conn}', '${azure_container}', 'b'"

CONFIG="${WORK_DIR}/config.xml"
cat > "${CONFIG}" <<EOF
<clickhouse>
    <storage_configuration>
        <disks>
            <s3_disk>
                <type>s3</type>
                <endpoint>http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/disk/</endpoint>
                <access_key_id>test</access_key_id>
                <secret_access_key>testtest</secret_access_key>
            </s3_disk>
            <azure_disk>
                <type>azure_blob_storage</type>
                <connection_string>${azure_conn}</connection_string>
                <container_name>${azure_container}</container_name>
            </azure_disk>
        </disks>
        <policies>
            <s3_policy><volumes><main><disk>s3_disk</disk></main></volumes></s3_policy>
            <azure_policy><volumes><main><disk>azure_disk</disk></main></volumes></azure_policy>
        </policies>
    </storage_configuration>
</clickhouse>
EOF

backup()
{
    ${CLICKHOUSE_LOCAL} --path "${WORK_DIR}/$1_src" -q "
        CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
        INSERT INTO t SELECT number FROM numbers(1000);
        BACKUP TABLE t TO $2 FORMAT Null;
        SELECT '$1 backup';
    " < /dev/null
}

restore()
{
    ${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${WORK_DIR}/$1_dst" -q "
        RESTORE TABLE t FROM $2 SETTINGS storage_policy = '$1_policy' FORMAT Null;
        SELECT '$1 restore', count(), sum(k), any(_disk_name) FROM t;
    " < /dev/null
}

backup s3 "S3(${s3_location})"
restore s3 "S3(${s3_location})"
backup azure "AzureBlobStorage(${azure_location})"
restore azure "AzureBlobStorage(${azure_location})"
