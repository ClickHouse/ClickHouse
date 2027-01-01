#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Queries release their CPU slots while their workload is dropped. ThreadSanitizer checks this for data races.

resource=r_$CLICKHOUSE_TEST_UNIQUE_NAME
workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME

function run()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" --max-time 60 -d "$1"
}

function cleanup()
{
    wait
    run "DROP WORKLOAD IF EXISTS $workload"
    run "DROP RESOURCE IF EXISTS $resource"
}
trap cleanup EXIT

run "CREATE RESOURCE $resource (MASTER THREAD, WORKER THREAD)"

for _ in {1..10}; do
    run "CREATE WORKLOAD $workload SETTINGS max_concurrent_threads = 100"
    # ThreadSanitizer sees the race only if a query ends at about the same time as the DROP
    for seconds in 0.2 0.22 0.24 0.26; do
        run "SELECT sleep($seconds) SETTINGS workload = '$workload', max_threads = 1, use_concurrency_control = 1 FORMAT Null" >& /dev/null &
    done
    sleep 0.2
    run "DROP WORKLOAD $workload"
    wait
done

run "SELECT 1"
