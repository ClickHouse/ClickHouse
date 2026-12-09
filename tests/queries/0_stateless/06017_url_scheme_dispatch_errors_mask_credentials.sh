#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

nc_s3="${CLICKHOUSE_TEST_UNIQUE_NAME}_s3"
nc_az="${CLICKHOUSE_TEST_UNIQUE_NAME}_az"
nc_az_host="${CLICKHOUSE_TEST_UNIQUE_NAME}_az_host"
nc_abfss="${CLICKHOUSE_TEST_UNIQUE_NAME}_abfss"
nc_multi="${CLICKHOUSE_TEST_UNIQUE_NAME}_multi"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP NAMED COLLECTION IF EXISTS $nc_s3;
        DROP NAMED COLLECTION IF EXISTS $nc_az;
        DROP NAMED COLLECTION IF EXISTS $nc_az_host;
        DROP NAMED COLLECTION IF EXISTS $nc_abfss;
        DROP NAMED COLLECTION IF EXISTS $nc_multi;
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION $nc_s3 AS url = 's3://user:c06017password@bucket/data.csv?X-Amz-Signature=c06017signature' NOT OVERRIDABLE, format = 'CSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION $nc_az AS url = 'az://account.blob.core.windows.net/?sv=1&sig=c06017signature' NOT OVERRIDABLE, format = 'CSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION $nc_az_host AS url = 'az://account/container/data.csv?sv=1&sig=c06017signature' NOT OVERRIDABLE, format = 'CSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION $nc_abfss AS url = 'abfss://container/data.csv?sv=1&sig=c06017signature' NOT OVERRIDABLE, format = 'CSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION $nc_multi AS url = 's3://u:c06017password@bucket/a.csv|s3://v:c06017password2@bucket/b.csv' NOT OVERRIDABLE, format = 'CSV', structure = 'x UInt8';
"

while read -r query; do
    $CLICKHOUSE_CLIENT -q "$query" 2>&1 | grep -o -E "[a-z0-9]+://[^<' ]*[^<.' ]" | sort -u
done <<QUERIES
SELECT * FROM url($nc_s3, headers('X-Test' = '1'))
SELECT * FROM urlCluster('test_shard_localhost', $nc_s3)
CREATE TABLE t_06017 (x UInt8) ENGINE = URL($nc_s3, headers('X-Test' = '1'))
SELECT * FROM url($nc_az)
CREATE TABLE t_06017 (x UInt8) ENGINE = URL($nc_az)
SELECT * FROM url($nc_az_host)
SELECT * FROM url($nc_abfss)
SELECT * FROM url($nc_multi, headers('X-Test' = '1'))
CREATE TABLE t_06017 (x UInt8) ENGINE = URL($nc_multi, headers('X-Test' = '1'))
QUERIES
