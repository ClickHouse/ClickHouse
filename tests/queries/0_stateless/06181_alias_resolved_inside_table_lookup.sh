#!/usr/bin/env bash

# A table of a `Remote` database over this server is built from the local table of the same name, inside the lookup
# of the table in the catalog. If the local table is an `Alias`, its target is looked up there as well: a lookup
# inside a lookup. A query keeps the tables it has found, and the inner lookup must not wait for the outer one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

remote_database="${CLICKHOUSE_DATABASE}_remote"

function cleanup()
{
    local drop="DROP DATABASE IF EXISTS ${remote_database};"
    for i in $(seq 1 40)
    do
        drop="${drop} DROP TABLE IF EXISTS alias_${i};"
    done
    $CLICKHOUSE_CLIENT -q "${drop} DROP TABLE IF EXISTS target;"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE target (x UInt8, s String) ENGINE = MergeTree ORDER BY x;
    CREATE DATABASE ${remote_database} ENGINE = Remote('127.0.0.1', '${CLICKHOUSE_DATABASE}', 'default', '');
"

# The tables a query has found are kept in a few buckets by the name of the table, and the two lookups have to
# get into one bucket to meet. Many names are tried, so that some of them do.
create=""
describe=""
for i in $(seq 1 40)
do
    create="${create} CREATE TABLE alias_${i} ENGINE = Alias('${CLICKHOUSE_DATABASE}', 'target');"
    describe="${describe} DESCRIBE TABLE ${remote_database}.alias_${i};"
done
$CLICKHOUSE_CLIENT -q "${create}"

timeout 300 $CLICKHOUSE_CLIENT -q "${describe}" | wc -l
