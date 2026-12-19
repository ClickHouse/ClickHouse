#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: an ATTACH with an explicit UUID needs an Atomic database
# no-replicated-database: ON CLUSTER is not allowed for a Replicated database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server refuses a full-definition ATTACH ON CLUSTER, here with the UUID of a dropped table whose
# verdicts the query condition cache holds.

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT --send_logs_level=error -m -q "
    SET database_replicated_allow_explicit_uuid = 3;
    SET distributed_ddl_output_mode = 'none';
    SET use_query_condition_cache = 1;

    CREATE TABLE tab UUID '$uuid' (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO tab VALUES (1, 'pear');
    SELECT sum(k) FROM tab WHERE length(s) = 5;
    DROP TABLE tab SYNC;

    ATTACH TABLE tab UUID '$uuid' ON CLUSTER test_shard_localhost (k UInt64, s String) ENGINE = MergeTree ORDER BY k; -- { serverError SUPPORT_IS_DISABLED }"
