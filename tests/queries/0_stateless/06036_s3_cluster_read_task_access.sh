#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on AWS

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Any native client can declare a secondary query and answer the read task request of `s3Cluster` itself,
# so `READ ON S3` must be checked for the object of the task, not only for the URI of the query.

user="u_${CLICKHOUSE_DATABASE}"
allowed="http://localhost:11111/test/a.tsv"
query="SELECT * FROM s3Cluster('test_shard_localhost', '$allowed', 'TSV', 'c1 UInt64, c2 UInt64, c3 UInt64')"

$CLICKHOUSE_CLIENT -m -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT READ ON S3('$allowed') TO $user;
"

python3 "$CUR_DIR"/06036_s3_cluster_read_task_access.python "$user" "$query" "a.tsv"
python3 "$CUR_DIR"/06036_s3_cluster_read_task_access.python "$user" "$query" "b.tsv"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
