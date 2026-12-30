#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-replicated-database
# Tag no-fasttest: needs S3 (MinIO) and Delta Lake.
# Tag no-msan: Delta Lake is not built with MSan.
# Tag no-replicated-database: without enable_read_write_grants, replicated access storage drops grant filters

# A user allowed only by a source grant with a filter, such as READ ON S3('<dir>/.*'), is refused deltaLakeCluster on a
# cluster whose nodes run as the cluster user, and allowed through one with an interserver secret, whose nodes run as the user.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
URL="http://localhost:11111/test/$DIR"
user="u_06076_${CLICKHOUSE_DATABASE}"

# Prints the result of a query, or the name of its error.
run()
{
    local out
    if out=$($CLICKHOUSE_CLIENT "$@" 2>&1); then
        if [ -n "$out" ]; then echo "$out"; fi
    else
        local name
        name=$(grep -m1 '^Code: ' <<< "$out" | grep -oE '\([A-Z][A-Z0-9_]+\)' | tail -1 | tr -d '()')
        echo "${name:-unknown error}"
    fi
}

write_object()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '$DIR/$1', format = RawBLOB)
        SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB"
}

for file in _delta_log/00000000000000000000.json data.parquet; do
    write_object "mine/delta/$file" < "$CUR_DIR/data_delta_lake/struct_column_mapping/$file"
done

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT -q "
    CREATE USER $user;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT READ ON S3('$URL/mine/.*') TO $user;"
as_user() { run --user "$user" "$@"; }

echo '-- Delta Lake through a cluster whose nodes run as the cluster user, and through one whose nodes run as the user'
as_user -q "SELECT c1.id FROM deltaLakeCluster('test_shard_localhost', '$URL/mine/delta/', 'test', 'testtest') ORDER BY 1"
as_user -q "SELECT c1.id FROM deltaLakeCluster('test_cluster_interserver_secret', '$URL/mine/delta/', 'test', 'testtest') ORDER BY 1"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
