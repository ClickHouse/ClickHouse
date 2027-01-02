#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

# Like `06506_cpu_lease_park_read_task`, but with object storage: there a thread of a pool asks the initiator for the next file,
# and the thread of the secondary query that waits for this one must give its slot back.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
        DROP WORKLOAD IF EXISTS 06508_object_storage_wl;
        DROP RESOURCE IF EXISTS 06508_object_storage_cpu;
    "
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
CREATE RESOURCE 06508_object_storage_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 06508_object_storage_wl SETTINGS max_concurrent_threads = 2;

-- A replica first asks for one file per thread and only then for the next ones, hence many files.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/f_{_partition_id}.tsv', format = 'TSV', structure = 'x UInt64')
PARTITION BY x % 100 SELECT number FROM numbers(50000) SETTINGS s3_truncate_on_insert = 1;

SET workload = '06508_object_storage_wl', use_concurrency_control = 1, max_threads = 4, max_execution_time = 60;

SELECT 's3Cluster', count()
FROM
(
    SELECT x
    FROM s3Cluster('test_cluster_one_shard_three_replicas_localhost', s3_conn, filename = currentDatabase() || '/f_{0..99}.tsv', format = 'TSV', structure = 'x UInt64')
    LIMIT 1000000
)
WHERE NOT ignore(cityHash64(repeat(toString(x), 5000) AS s, s, s, s));
"
