#!/usr/bin/env bash
# Tags: no-fasttest, no-distributed-cache, no-replicated-database
# Tag no-fasttest: requires S3 and Azure
# Tag no-distributed-cache: Not supported auth type
# Tag no-replicated-database: plain rewritable should not be shared between replicas

# `ALTER` replaces the metadata file of a table under the same object key, so a concurrent query can know the size
# of the old object and read the new one. Here the object is replaced without the server, which gives the same state
# without a race. The query must return the whole new definition.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="cont-${CLICKHOUSE_DATABASE//_/-}"
azure_account="'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='"

function disk_definition()
{
    case $1 in
        s3) echo "disk(name = '${name}-s3', type = s3_plain_rewritable,
            endpoint = 'http://localhost:11111/test/${name}/', access_key_id = clickhouse, secret_access_key = clickhouse)" ;;
        azure) echo "disk(name = '${name}-azure', type = object_storage, metadata_type = plain_rewritable, object_storage_type = azure_blob_storage,
            endpoint = 'http://localhost:10000/devstoreaccount1/${name}/db', account_name = ${azure_account/, /, account_key = })" ;;
    esac
}

function table_function()
{
    local storage=$1 path=$2
    case $storage in
        s3) echo "s3('http://localhost:11111/test/${path}', 'clickhouse', 'clickhouse', 'RawBLOB', 'text String')" ;;
        azure) echo "azureBlobStorage('http://localhost:10000/devstoreaccount1', '${name}', '${path}', ${azure_account}, 'RawBLOB', 'none', 'text String')" ;;
    esac
}

short_comment="short"
long_comment=$(printf 'long%.0s' {1..100})

function check()
{
    local storage=$1 old_comment=$2 new_comment=$3
    local db="${CLICKHOUSE_DATABASE}_${storage}"

    $CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.t (x UInt8) ENGINE = Null COMMENT '${old_comment}'"

    local prefix path file
    [ "$storage" = s3 ] && prefix="${name}" || prefix="db"
    path=$($CLICKHOUSE_CLIENT -q "SELECT _path FROM $(table_function "$storage" "${prefix}/**/t.sql")")
    # `_path` starts with the bucket or the container.
    file=$(table_function "$storage" "${path#*/}")
    $CLICKHOUSE_CLIENT --s3_truncate_on_insert 1 --azure_truncate_on_insert 1 -q "
        INSERT INTO FUNCTION ${file} SELECT replaceOne(text, '${old_comment}', '${new_comment}') FROM ${file}"

    for use_reader_executor in 0 1; do
        $CLICKHOUSE_CLIENT --use_reader_executor "$use_reader_executor" -q "SHOW CREATE TABLE ${db}.t FORMAT TSVRaw" | grep -cF "COMMENT '${new_comment}'"
    done

    $CLICKHOUSE_CLIENT -q "DROP TABLE ${db}.t SYNC"
}

for storage in azure s3; do
    $CLICKHOUSE_CLIENT -q "CREATE DATABASE ${CLICKHOUSE_DATABASE}_${storage} ENGINE = Atomic SETTINGS disk = $(disk_definition $storage)"

    echo "${storage}, longer"
    check $storage "$short_comment" "$long_comment"
    echo "${storage}, shorter"
    check $storage "$long_comment" "$short_comment"

    $CLICKHOUSE_CLIENT -q "DROP DATABASE ${CLICKHOUSE_DATABASE}_${storage} SYNC"
done
