#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time

# A processor can run a nested pipeline on a thread of the outer executor, which already runs on a CPU lease:
# the writer of a materialized CTE, or `dictGet` on a `direct` dictionary. The nested executor must not take a CPU slot
# of its own: in a workload with one slot it would wait for the slot that this thread holds.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKLOAD="${CLICKHOUSE_DATABASE}_one_slot"
# Not per database: `CREATE OR REPLACE` then also replaces the resource of a killed run
RESOURCE="test_05978_cpu"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id LIKE '${CLICKHOUSE_DATABASE}_nested_%' FORMAT Null" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS d" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS d_distributed" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS ${WORKLOAD}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS ${RESOURCE}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS ${RESOURCE}_worker" 2>/dev/null
}
trap cleanup EXIT

# The aggregation in the view makes one lookup of the dictionary take several CPU quanta.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t SELECT number FROM numbers(100000);
    CREATE VIEW v AS SELECT number % 10 AS k, sum(cityHash64(number)) AS v FROM numbers(10000000) GROUP BY k;
    CREATE DICTIONARY d (k UInt64, v UInt64) PRIMARY KEY k
        SOURCE(CLICKHOUSE(TABLE 'v' DB '${CLICKHOUSE_DATABASE}')) LAYOUT(DIRECT());
    -- The same dictionary, its query a distributed plan run by the stateless workers of the test config.
    -- The GROUP BY limit of the CI profile would keep the plan local.
    CREATE DICTIONARY d_distributed (k UInt64, v UInt64) PRIMARY KEY k
        SOURCE(CLICKHOUSE(TABLE 'v' DB '${CLICKHOUSE_DATABASE}')) LAYOUT(DIRECT())
        SETTINGS(make_distributed_plan = 1, max_rows_to_group_by = 0);

    DROP RESOURCE IF EXISTS ${RESOURCE}_worker;
    CREATE OR REPLACE RESOURCE ${RESOURCE} (MASTER THREAD, WORKER THREAD);
    CREATE WORKLOAD ${WORKLOAD} SETTINGS max_concurrent_threads = 1;
"

run()
{
    timeout 60 $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_nested_$1" -q "$2
        SETTINGS workload = '${WORKLOAD}', use_concurrency_control = 1, max_threads = $3, enable_materialized_cte = 1${4:+, $4}" \
        || echo "The query has failed or has not finished"
}

queries()
{
    echo "materialized CTE"
    # A CTE referenced once is inlined, so it is referenced twice to be materialized.
    run "cte_$1" "
        WITH c AS MATERIALIZED (SELECT number FROM numbers(10000000))
        SELECT count(), any(b.m) FROM c AS a, (SELECT max(number) AS m FROM c) AS b" 8

    echo "materialized CTE built for the primary key analysis"
    # The sets for the primary key are built at planning time, by a pipeline that materializes the CTE.
    run "cte_planning_$1" "
        WITH c AS MATERIALIZED (SELECT number AS k, repeat(toString(number), 20) AS w FROM numbers(2000000))
        SELECT count() FROM t WHERE k IN (SELECT k FROM c WHERE length(w) > 0) AND k NOT IN (SELECT k FROM c WHERE k < 10)" 8

    echo "dictGet on a direct dictionary"
    run "dict_$1" "SELECT countIf(dictGet('d', 'v', number) != 0) FROM numbers(10)" 1

    echo "dictGet on a direct dictionary with a distributed plan"
    # A distributed outer query runs without concurrency control, so with no CPU lease: keep it local.
    run "dict_distributed_$1" "SELECT countIf(dictGet('d_distributed', 'v', number) != 0) FROM numbers(10)" 1 "make_distributed_plan = 0"
}

echo "A lease that can be parked"
queries parkable

# Separate resources for the master thread and for the worker threads make the leases not parkable.
$CLICKHOUSE_CLIENT -m -q "
    DROP WORKLOAD ${WORKLOAD};
    DROP RESOURCE ${RESOURCE};
    CREATE RESOURCE ${RESOURCE} (MASTER THREAD);
    CREATE RESOURCE ${RESOURCE}_worker (WORKER THREAD);
    CREATE WORKLOAD ${WORKLOAD} SETTINGS max_concurrent_threads = 1;
"

echo "A lease that cannot be parked"
queries not_parkable

echo "The dictionary's plan dispatched remote tasks"
$CLICKHOUSE_CLIENT -m -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(query_id, '${CLICKHOUSE_DATABASE}_nested_', '') AS q,
        argMax(ProfileEvents['DistributedPlanRemoteTasks'], event_time_microseconds) > 0 AS distributed
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
        AND query_id IN ('${CLICKHOUSE_DATABASE}_nested_dict_distributed_parkable', '${CLICKHOUSE_DATABASE}_nested_dict_distributed_not_parkable')
    GROUP BY q ORDER BY q"
