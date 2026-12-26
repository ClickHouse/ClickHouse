#!/usr/bin/env bash
# Tags: no-fasttest
# Regression test for https://github.com/ClickHouse/ClickHouse/issues/143445
# A queue table of an older version can have no `SETTINGS` clause in its stored definition.
# It is loaded with the default settings, which are shown as not changed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/06337_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
echo "<clickhouse><zookeeper><implementation>testkeeper</implementation></zookeeper></clickhouse>" > "${dir}/config.xml"

$CLICKHOUSE_LOCAL --path "${dir}/data" --config-file "${dir}/config.xml" -q "
    CREATE DATABASE q ENGINE = Atomic;
    CREATE TABLE q.t (x UInt64) ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/t/', NOSIGN, 'CSV') SETTINGS mode = 'ordered';"

# The stored definition of an older version.
grep -v '^SETTINGS ' "${dir}/data/metadata/q/t.sql" > "${dir}/t.sql"
mv "${dir}/t.sql" "${dir}/data/metadata/q/t.sql"

$CLICKHOUSE_LOCAL --path "${dir}/data" --config-file "${dir}/config.xml" -q "
    SELECT count() > 0, countIf(changed) FROM system.s3_queue_settings WHERE database = 'q' AND table = 't';
    DROP TABLE q.t SYNC;"

rm -rf "${dir:?}"
