#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the AWS SDK

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The first S3 client of a process initializes the AWS SDK, so the queries run in a new process. The memory limit
# grows in steps smaller than what the initialization allocates, so one of the queries exceeds its limit there.
# The queries after it must still be able to create an S3 client.
# `DESCRIBE` creates no client. It builds static data that would otherwise be charged to one of the queries: the next
# query would need less memory, and the growing limit could skip the initialization.
TABLE="s3('http://localhost:1/bucket/x.csv', NOSIGN, 'CSV', 'a Int32')"
{
    echo "DESCRIBE TABLE $TABLE FORMAT Null;"
    for ((limit = 4096; limit <= 1048576; limit += 4096)); do
        echo "EXPLAIN SELECT * FROM $TABLE SETTINGS max_memory_usage = $limit;"
    done
    echo "SELECT DISTINCT 'S3 client created' FROM (EXPLAIN SELECT * FROM $TABLE);"
} | $CLICKHOUSE_LOCAL --ignore-error --max_untracked_memory=0 --calculate_text_stack_trace=0 2>/dev/null | grep 'S3 client created'
