#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# We should have correct env vars from shell_config.sh to run this test
python3 "$CUR_DIR"/06314_native_client_zero_version_distributed.python

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# The `Insert` row is the query the crafted client sent; the `Select` rows of the same `log_comment`
# are the queries this server sent to `127.0.0.2`.
$CLICKHOUSE_CLIENT -q "
    SELECT log_comment, client_version_major, client_version_minor, client_version_patch, client_revision
    FROM system.query_log
    WHERE current_database = currentDatabase()
      AND log_comment = 'client_version_24_9_1'
      AND query_kind = 'Insert'
      AND type = 'QueryFinish'
"

# A client that reports version 0.0.0 gets this server's version, and keeps the protocol revision it
# reported: in `ClientInfo`, else in `Hello`.
$CLICKHOUSE_CLIENT -q "
    WITH splitByChar('.', version()) AS server_version
    SELECT
        log_comment,
        (client_version_major, client_version_minor, client_version_patch)
            = (toUInt64(server_version[1]), toUInt64(server_version[2]), toUInt64(server_version[3])),
        client_revision
    FROM system.query_log
    WHERE current_database = currentDatabase()
      AND log_comment IN ('client_version_zero_initial', 'client_version_zero_secondary', 'client_version_zero_revision_zero')
      AND query_kind = 'Insert'
      AND type = 'QueryFinish'
    ORDER BY log_comment
"
