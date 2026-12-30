#!/usr/bin/env bash
# Tags: distributed

# While a retry of a distributed query is possible, the progress of the remote server is deferred on the initiator.
# The quota on the rows to read is charged on the initiator against that progress, summed over all shards, so the query
# of a user with such a quota must not defer the progress (and is not retried): otherwise every shard would read all of
# its rows before the initiator could notice that their sum exceeds the quota.
# `prefer_localhost_replica = 0`: a local shard would be read by the threads of the initiator, which would not poll
# the remote server until the local shard is finished. Each shard reads for 10 seconds, which leaves a wide margin
# for the initiator to notice the progress of the remote servers even on a loaded machine.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
quota="quota_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${user};
    DROP QUOTA IF EXISTS ${quota};
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT SELECT, REMOTE, CREATE TEMPORARY TABLE ON *.* TO ${user};
    CREATE QUOTA ${quota} FOR INTERVAL 1 hour MAX read_rows = 1200 TO ${user};
"

$CLICKHOUSE_CLIENT --user "${user}" --log_comment "06501_read_quota_${CLICKHOUSE_DATABASE}" -q "
    SELECT sum(total)
    FROM remote('127.0.0.{1,2}', view(SELECT sum(number + sleepEachRow(0.01)) AS total FROM numbers(1000)))
    SETTINGS max_block_size = 1, max_threads = 2, interactive_delay = 1000,
        use_hedged_requests = 0, prefer_localhost_replica = 0, distributed_query_retries = 1
" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;

    -- Both shards together have 2000 rows: they must be stopped before they read all of them.
    SELECT read_rows < 2000
    FROM system.query_log
    WHERE current_database = currentDatabase() AND log_comment = '06501_read_quota_${CLICKHOUSE_DATABASE}' AND type = 'ExceptionWhileProcessing' AND is_initial_query;

    DROP QUOTA ${quota};
    DROP USER ${user};
"
