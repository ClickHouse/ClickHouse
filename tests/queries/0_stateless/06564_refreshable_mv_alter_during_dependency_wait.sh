#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-ordinary-database
# no-shared-merge-tree: uses SYSTEM STOP REPLICATION QUEUES.
# no-replicated-database: creates its own Replicated database, a refresh waits for its dependencies only there.

# A refresh waits until the data of the view in DEPENDS ON is visible on this replica. An ALTER can replace the
# definer and the query of the refreshed view during that wait. The new query must not run as the old definer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_r"
user1="user1_${CLICKHOUSE_DATABASE}"
user2="user2_${CLICKHOUSE_DATABASE}"
client="${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none"

trap '$client -q "DROP DATABASE IF EXISTS ${db} SYNC; DROP USER IF EXISTS ${user1}, ${user2}"' EXIT

$client -q "
    CREATE DATABASE ${db} ENGINE = Replicated('/test/{database}/refreshable_mv_alter_during_dependency_wait', 's1', 'r1');
    CREATE TABLE ${db}.dep_target (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x;
    CREATE TABLE ${db}.target (query String, definer String) ENGINE = ReplicatedMergeTree ORDER BY query;

    DROP USER IF EXISTS ${user1}, ${user2};
    CREATE USER ${user1}, ${user2};
    GRANT INSERT ON ${db}.target TO ${user1}, ${user2};

    CREATE MATERIALIZED VIEW ${db}.dep REFRESH EVERY 1 YEAR APPEND TO ${db}.dep_target EMPTY
        AS SELECT 1::UInt8 AS x;
    CREATE MATERIALIZED VIEW ${db}.mv REFRESH EVERY 1 YEAR DEPENDS ON ${db}.dep APPEND TO ${db}.target EMPTY
        DEFINER = ${user1} SQL SECURITY DEFINER
        AS SELECT 'old' AS query, currentUser() AS definer;

    SYSTEM STOP REPLICATION QUEUES ${db}.dep_target;
    SYSTEM REFRESH VIEW ${db}.dep;
    SYSTEM WAIT VIEW ${db}.dep;
    SYSTEM REFRESH VIEW ${db}.mv;
"

while clickhouse_test_time_left; do
    [[ $($client -q "
        SELECT count() FROM system.background_schedule_pool
        WHERE database = '${db}' AND table = 'mv' AND log_name = 'RefreshExec' AND executing AND elapsed_ms > 100
    ") -gt 0 ]] && break
    sleep 0.1
done

$client -q "
    ALTER TABLE ${db}.mv
        MODIFY SQL SECURITY DEFINER DEFINER = ${user2},
        MODIFY QUERY SELECT 'new' AS query, currentUser() AS definer;
    SYSTEM START REPLICATION QUEUES ${db}.dep_target;
    SYSTEM WAIT VIEW ${db}.mv;
    SELECT count() > 0, countIf((query = 'old') != (definer = '${user1}')) FROM ${db}.target;
"
