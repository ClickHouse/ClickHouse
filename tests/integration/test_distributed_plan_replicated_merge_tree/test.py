"""
Distributed query execution against ReplicatedMergeTree tables.

Spins up a 3-node cluster, creates several ReplicatedMergeTree tables (filled
with multiple parts on each replica), and exercises:
  - parallel read of an RMT table,
  - shuffle hash join,
  - broadcast join,
  - shuffle aggregation,
  - distributed sort,
  - aggregation feeding a join.

Each distributed-plan query is compared against the same query without
make_distributed_plan to confirm the distributed path produces matching results.
The EXPLAIN PLAN of the distributed query is also compared against a baked-in
reference; if optimizer changes reshape a plan the test fails with a diff so
the reference can be updated deliberately.
"""

import logging
import textwrap
import uuid
from typing import Optional

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition

pytestmark = pytest.mark.timeout(300)

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.d/stateless_worker.xml"],
    with_zookeeper=True,
    with_minio=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 1},
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.d/stateless_worker.xml"],
    with_zookeeper=True,
    with_minio=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 2},
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/config.d/stateless_worker.xml"],
    with_zookeeper=True,
    with_minio=True,
    stay_alive=True,
    macros={"shard": 1, "replica": 3},
)

NODES = [node1, node2, node3]
INITIATOR = node1

# Settings common to all distributed-plan queries in this test. The 3 buckets
# match the 3-node cluster size. distributed_plan_max_rows_to_broadcast = 0
# prevents the optimizer from broadcasting the join's right side by default;
# individual tests override it when broadcast is the path under test.
#
# Several settings are pinned to keep the EXPLAIN snapshot stable against
# unrelated default-value changes elsewhere in the codebase: anything that
# can swap join sides, change join-side conversion, or fuse/split exchange
# steps would otherwise produce a different plan shape from one ClickHouse
# version to the next without indicating a real regression in this feature.
DISTRIBUTED_SETTINGS = ", ".join([
    "make_distributed_plan = 1",
    "enable_parallel_replicas = 0",
    "distributed_plan_default_shuffle_join_bucket_count = 3",
    "distributed_plan_default_reader_bucket_count = 3",
    "distributed_plan_max_rows_to_broadcast = 0",
    "distributed_plan_optimize_exchanges = 1",
    "query_plan_join_swap_table = 'false'",
    "query_plan_optimize_join_order_limit = 0",
    "query_plan_convert_join_to_in = 0",
    "query_plan_convert_outer_join_to_inner_join = 0",
    "query_plan_convert_any_join_to_semi_or_anti_join = 0",
    # Off by default here; `test_join_runtime_filters` turns them on.
    "enable_join_runtime_filters = 0",
    # To support old explain format
    "explain_query_plan_default = 'legacy'",
])


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        _create_tables_and_load_data()
        yield cluster
    finally:
        cluster.shutdown()


def _create_tables_and_load_data():
    """Create RMT tables on every node and insert data in multiple batches so
    each replica ends up with several data parts."""
    for node in NODES:
        node.query(
            """
            CREATE TABLE big (id UInt64, group_key UInt32, payload String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/big', '{replica}')
            ORDER BY id
            """
        )
        node.query(
            """
            CREATE TABLE small (id UInt64, label String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/small', '{replica}')
            ORDER BY id
            """
        )

    # Stop background merges so the inserted parts are not collapsed before the
    # sanity check below — that check expects each replica to see > 1 part.
    for node in NODES:
        node.query("SYSTEM STOP MERGES big")
        node.query("SYSTEM STOP MERGES small")

    # Load data on a single replica; replication propagates it to the others.
    # Multiple inserts produce multiple data parts so the parallel read path
    # has more than one part to split per worker bucket.
    for batch in range(4):
        offset = batch * 25_000
        INITIATOR.query(
            f"""
            INSERT INTO big
            SELECT
                number + {offset} AS id,
                (number + {offset}) % 100 AS group_key,
                concat('p_', toString(number + {offset})) AS payload
            FROM numbers(25000)
            """
        )

    INITIATOR.query(
        """
        INSERT INTO small
        SELECT number AS id, concat('lbl_', toString(number)) AS label
        FROM numbers(500)
        """
    )

    # Wait for replication so all replicas see the full data set.
    for node in NODES:
        node.query("SYSTEM SYNC REPLICA big")
        node.query("SYSTEM SYNC REPLICA small")

    # Sanity-check: every replica sees all rows and more than one part on big.
    for node in NODES:
        assert int(node.query("SELECT count() FROM big").strip()) == 100_000
        assert int(node.query("SELECT count() FROM small").strip()) == 500
        parts_count = int(
            node.query(
                "SELECT count() FROM system.parts "
                "WHERE table = 'big' AND active = 1"
            ).strip()
        )
        assert parts_count >= 2, (
            f"expected >= 2 active parts on {node.name}, got {parts_count}"
        )

    # ReplacingMergeTree table for the parallel FINAL path: two overlapping batches (same ids, higher
    # version wins) leave duplicate keys across two parts, so FINAL must deduplicate and the distributed
    # read must split into primary-key-range layers across the workers.
    for node in NODES:
        node.query(
            """
            CREATE TABLE final_rep (id UInt64, v UInt64, ver UInt64)
            ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/final_rep', '{replica}', ver)
            ORDER BY id SETTINGS index_granularity = 256
            """
        )
        node.query("SYSTEM STOP MERGES final_rep")

    INITIATOR.query("INSERT INTO final_rep SELECT number, number, 1 FROM numbers(60000)")
    INITIATOR.query("INSERT INTO final_rep SELECT number, number + 7, 2 FROM numbers(60000)")
    for node in NODES:
        node.query("SYSTEM SYNC REPLICA final_rep")
        assert int(node.query("SELECT count() FROM final_rep").strip()) == 120_000


def _explain_and_check(query: str, settings: str, expected_plan: str):
    """Run EXPLAIN PLAN on the query and compare its output to the expected
    plan, line-by-line after stripping the common indentation. On mismatch
    the failure message includes both plans so the test author can update
    the reference.
    """
    actual = INITIATOR.query(f"EXPLAIN PLAN {query} SETTINGS {settings}").strip("\n")
    expected = textwrap.dedent(expected_plan).strip("\n")
    if actual != expected:
        pytest.fail(
            "distributed plan does not match the expected reference\n"
            "--- ACTUAL PLAN ---\n" + actual
            + "\n--- EXPECTED PLAN ---\n" + expected
        )
    return actual


def _run_both_ways(
    query: str,
    settings_override: str = "",
    expected_plan: Optional[str] = None,
):
    """Run the query in distributed and non-distributed modes and return both
    results for the caller to compare. If expected_plan is provided, also
    EXPLAIN PLAN the distributed query and assert the dumped plan matches.
    """
    settings = DISTRIBUTED_SETTINGS
    if settings_override:
        settings = settings + ", " + settings_override
    if expected_plan is not None:
        _explain_and_check(query, settings, expected_plan)
    distributed = INITIATOR.query(f"{query} SETTINGS {settings}")
    baseline = INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")
    logging.info("distributed result:\n%s", distributed)
    logging.info("baseline result:\n%s", baseline)
    return distributed, baseline


EXCHANGE_KINDS = pytest.mark.parametrize("exchange_kind", ["Streaming", "Persisted"])


# The distributed read-in-order path is off by default (distributed_plan_read_in_order); the tests below
# that are about it have to turn it on, or they would pass against an ordinary full sort.
READ_IN_ORDER = "distributed_plan_read_in_order = 1"


def _override(exchange_kind: str, *extra: str) -> str:
    parts = [f"distributed_plan_force_exchange_kind = '{exchange_kind}'"]
    parts.extend(extra)
    return ", ".join(parts)


@EXCHANGE_KINDS
def test_parallel_read(started_cluster, exchange_kind):
    """A scan of the RMT table goes through the distributed-read path with
    one task per reader bucket and a GatherExchange feeding the initiator."""
    distributed, baseline = _run_both_ways(
        "SELECT count(), sum(id), sum(group_key) FROM big",
        settings_override=_override(exchange_kind),
        expected_plan="""\
            Expression ((Project names + Projection))
              MergingAggregated (merge)
                GatherExchange
                  Aggregating (partial)
                    Expression ((Before GROUP BY + Change column names to column identifiers))
                      ReadFromMergeTree (default.big)
        """,
    )
    assert distributed == baseline


def test_parallel_read_missing_part_on_worker_errors(started_cluster):
    """A distributed read buckets over the parts the coordinator selected. If a
    worker replica is missing one of those parts (replication lag), the read must
    fail cleanly instead of silently returning a divergent slice of the data.

    Stop fetches on node2/node3 and add a new part only on the coordinator
    (node1); the read assigns a bucket to a lagging replica, which cannot find
    the coordinator-selected part and raises NO_SUCH_DATA_PART."""
    table = "big_lagging"
    for node in NODES:
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"""
            CREATE TABLE {table} (id UInt64, group_key UInt32, payload String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{shard}}/{table}', '{{replica}}')
            ORDER BY id
            """
        )
        node.query(f"SYSTEM STOP MERGES {table}")

    # Initial data, replicated to every node (multiple parts).
    for batch in range(2):
        offset = batch * 25_000
        INITIATOR.query(
            f"INSERT INTO {table} SELECT number + {offset}, (number + {offset}) % 100, "
            f"concat('p_', toString(number + {offset})) FROM numbers(25000)"
        )
    for node in NODES:
        node.query(f"SYSTEM SYNC REPLICA {table}")

    node2.query(f"SYSTEM STOP FETCHES {table}")
    node3.query(f"SYSTEM STOP FETCHES {table}")
    try:
        # New part lands only on the coordinator; node2/node3 stay behind.
        INITIATOR.query(
            f"INSERT INTO {table} SELECT number + 50000, (number + 50000) % 100, "
            f"concat('p_', toString(number + 50000)) FROM numbers(25000)"
        )
        assert int(INITIATOR.query(f"SELECT count() FROM {table}").strip()) == 75_000
        assert int(node2.query(f"SELECT count() FROM {table}").strip()) == 50_000
        assert int(node3.query(f"SELECT count() FROM {table}").strip()) == 50_000

        settings = (
            DISTRIBUTED_SETTINGS
            + ", distributed_plan_force_exchange_kind = 'Persisted'"
            + ", distributed_plan_prefer_replicas_over_workers = 1"
        )
        with pytest.raises(QueryRuntimeException) as exc:
            INITIATOR.query(f"SELECT count(), sum(id) FROM {table} SETTINGS {settings}")
        assert "is not available on this replica" in str(exc.value)
    finally:
        node2.query(f"SYSTEM START FETCHES {table}")
        node3.query(f"SYSTEM START FETCHES {table}")
        for node in NODES:
            node.query(f"SYSTEM SYNC REPLICA {table}")
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")


@EXCHANGE_KINDS
def test_final_parallel_read(started_cluster, exchange_kind):
    """A FINAL scan of a ReplacingMergeTree splits into primary-key-range layers (one per worker bucket),
    each deduplicated independently on its replica, then gathered on the initiator. The result must equal
    local FINAL, and the read must distribute rather than fall back to a serial read."""
    distributed, baseline = _run_both_ways(
        "SELECT count(), sum(v) FROM final_rep FINAL",
        settings_override=_override(exchange_kind),
    )
    assert distributed == baseline

    pipeline = INITIATOR.query(
        "EXPLAIN PIPELINE SELECT id, v FROM final_rep FINAL "
        f"SETTINGS {DISTRIBUTED_SETTINGS}, {_override(exchange_kind)}"
    )
    assert "ReadFromDistributedPlanSource" in pipeline


def test_final_missing_part_on_worker_errors(started_cluster):
    """The parallel FINAL read ships each worker the marks (by part name) of its primary-key-range layer.
    A layer spans every part, so a worker replica missing a coordinator-selected part (replication lag)
    cannot read its layer and the query must fail closed instead of silently dropping rows.

    Stop fetches on node2/node3 and add a new overlapping part only on the coordinator (node1). Every layer
    references the new part, so both lagging workers raise NO_SUCH_DATA_PART at once; the initiator surfaces
    either that error directly or a cancellation triggered by it -- both prove no rows were dropped."""
    table = "final_lagging"
    for node in NODES:
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"""
            CREATE TABLE {table} (id UInt64, v UInt64, ver UInt64)
            ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{{shard}}/{table}', '{{replica}}', ver)
            ORDER BY id SETTINGS index_granularity = 256
            """
        )
        node.query(f"SYSTEM STOP MERGES {table}")

    for batch in range(2):
        offset = batch * 25_000
        INITIATOR.query(
            f"INSERT INTO {table} SELECT number + {offset}, number + {offset}, 1 FROM numbers(25000)"
        )
    for node in NODES:
        node.query(f"SYSTEM SYNC REPLICA {table}")

    node2.query(f"SYSTEM STOP FETCHES {table}")
    node3.query(f"SYSTEM STOP FETCHES {table}")
    try:
        # A new overlapping part (higher version) lands only on the coordinator; node2/node3 stay behind.
        INITIATOR.query(
            f"INSERT INTO {table} SELECT number, number + 7, 2 FROM numbers(50000)"
        )
        settings = (
            DISTRIBUTED_SETTINGS
            + ", distributed_plan_force_exchange_kind = 'Persisted'"
            + ", distributed_plan_prefer_replicas_over_workers = 1"
        )
        with pytest.raises(QueryRuntimeException) as exc:
            INITIATOR.query(f"SELECT count(), sum(v) FROM {table} FINAL SETTINGS {settings}")
        # Fail-closed: the missing part surfaces directly, or as a cancellation when another worker's
        # identical failure reaches the initiator first. Both mean the read did not return a short result.
        message = str(exc.value)
        assert "is not available on this replica" in message or "QUERY_WAS_CANCELLED" in message
    finally:
        node2.query(f"SYSTEM START FETCHES {table}")
        node3.query(f"SYSTEM START FETCHES {table}")
        for node in NODES:
            node.query(f"SYSTEM SYNC REPLICA {table}")
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")


@EXCHANGE_KINDS
def test_shuffle_hash_join(started_cluster, exchange_kind):
    """Self-join on a non-key expression so the optimizer cannot reuse the
    primary-key sort order and must shuffle both inputs by the join key."""
    distributed, baseline = _run_both_ways(
        """
        SELECT count()
        FROM big AS a
        INNER JOIN big AS b ON a.id = b.id + 1
        WHERE a.group_key < 5
        """,
        settings_override=_override(exchange_kind),
        expected_plan="""\
            Expression ((Project names + Projection))
              MergingAggregated (merge)
                GatherExchange
                  Aggregating (partial)
                    Expression ((Before GROUP BY + WHERE))
                      JoinLogical
                        ShuffleExchange (by hash([__table1.id]))
                          Expression ((WHERE + Change column names to column identifiers))
                            ReadFromMergeTree (default.big)
                        ShuffleExchange (by hash([plus(__table2.id, 1_UInt8)]))
                          Expression ((Calculate right join keys + Change column names to column identifiers))
                            ReadFromMergeTree (default.big)
        """,
    )
    assert distributed == baseline


@EXCHANGE_KINDS
def test_broadcast_join(started_cluster, exchange_kind):
    """Join a large left side with a small right side; the small side is
    broadcast to every worker when the estimator returns its row count."""
    distributed, baseline = _run_both_ways(
        """
        SELECT count(), sum(b.id)
        FROM big AS b
        INNER JOIN small AS s ON b.id = s.id
        """,
        # Raise the broadcast threshold high enough to include `small`.
        settings_override=_override(
            exchange_kind,
            "distributed_plan_max_rows_to_broadcast = 10000",
        ),
        expected_plan="""\
            Expression ((Project names + Projection))
              MergingAggregated (merge)
                GatherExchange
                  Aggregating (partial)
                    Expression (Before GROUP BY)
                      JoinLogical
                        Expression (Change column names to column identifiers)
                          ReadFromMergeTree (default.big)
                        BroadcastExchange
                          Expression (Change column names to column identifiers)
                            ReadFromMergeTree (default.small)
        """,
    )
    assert distributed == baseline


@EXCHANGE_KINDS
def test_shuffle_aggregation(started_cluster, exchange_kind):
    """GROUP BY with a moderate number of groups so the optimizer picks the
    one-stage shuffle path (scatter by hash → aggregate → gather)."""
    distributed, baseline = _run_both_ways(
        """
        SELECT group_key, count(), sum(id)
        FROM big
        GROUP BY group_key
        ORDER BY group_key
        """,
        settings_override=_override(
            exchange_kind,
            "distributed_plan_force_shuffle_aggregation = 1",
        ),
        expected_plan="""\
            Expression (Project names)
              GatherExchange (sorted by (__table1.group_key ASC))
                Sorting (Sorting for ORDER BY)
                  Expression ((Before ORDER BY + Projection))
                    Aggregating
                      ShuffleExchange (by hash([__table1.group_key]))
                        Expression ((Before GROUP BY + Change column names to column identifiers))
                          ReadFromMergeTree (default.big)
        """,
    )
    assert distributed == baseline


@EXCHANGE_KINDS
def test_distributed_sort(started_cluster, exchange_kind):
    """ORDER BY ... LIMIT exercises the distributed sort path: each worker
    performs a partial sort, results are gathered and merged on the initiator."""
    distributed, baseline = _run_both_ways(
        """
        SELECT id, group_key
        FROM big
        WHERE group_key > 10
        ORDER BY id DESC, group_key ASC
        LIMIT 50
        """,
        settings_override=_override(exchange_kind),
        expected_plan="""\
            Expression (Project names)
              Limit (preliminary LIMIT)
                GatherExchange (sorted by (__table1.id DESC, __table1.group_key ASC))
                  Limit (local top-N)
                    Sorting (Sorting for ORDER BY)
                      Expression (((Before ORDER BY + Projection) + (WHERE + Change column names to column identifiers)))
                        ReadFromMergeTree (default.big)
        """,
    )
    assert distributed == baseline


def _distributed_profile_events(query_id: str) -> dict:
    """Read the make_distributed_plan ProfileEvents for a finished query from the
    initiator's query_log.

    Deterministic by construction (no reliance on async-flush timing): the query
    is run synchronously with an explicit query_id, then SYSTEM FLUSH LOGS forces
    the QueryFinish row out before it is read. The events are incremented on the
    initiator inside the query's thread group, so they are aggregated into the
    initial query's ProfileEvents. A missing event key reads as 0 via Map access.
    """
    INITIATOR.query("SYSTEM FLUSH LOGS query_log")
    row = (
        INITIATOR.query(
            f"""
            SELECT
                count(),
                sum(ProfileEvents['DistributedPlanRemoteTasks']),
                sum(ProfileEvents['DistributedPlanHostsUsed']),
                sum(ProfileEvents['DistributedPlanLocalExecution'])
            FROM system.query_log
            WHERE query_id = '{query_id}'
              AND type = 'QueryFinish'
              AND is_initial_query
            """
        )
        .strip()
        .split("\t")
    )
    rows_found = int(row[0])
    assert rows_found > 0, f"no QueryFinish row found for query_id {query_id}"
    return {
        "remote_tasks": int(row[1]),
        "hosts_used": int(row[2]),
        "local_execution": int(row[3]),
    }


def test_profile_events_remote_execution(started_cluster):
    """A distributed query run with the default (remote) executor emits:
      - DistributedPlanRemoteTasks  > 0  : tasks were dispatched to workers, so
                                           the query really executed distributedly,
      - DistributedPlanHostsUsed   >= 2  : work spread across multiple replicas,
      - DistributedPlanLocalExecution == 0 : the remote executor ran, not the
                                             in-process local one.

    All three are deterministic for this fixed 3-host worker cluster and reader
    bucket count of 3 (the read stage alone produces 3 tasks round-robined onto
    3 distinct hosts), so the assertions carry no timing/race component.
    """
    query = "SELECT count(), sum(id), sum(group_key) FROM big"
    query_id = f"dist_profile_remote_{uuid.uuid4().hex}"

    distributed = INITIATOR.query(
        f"{query} SETTINGS {DISTRIBUTED_SETTINGS}", query_id=query_id
    )
    # Confirm the distributed run is also correct, not just instrumented.
    assert distributed == INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")

    events = _distributed_profile_events(query_id)
    assert events["remote_tasks"] > 0, (
        f"expected the query to run distributed, got events={events}"
    )
    assert events["hosts_used"] >= 2, (
        f"expected work to spread across multiple replicas, got events={events}"
    )
    assert events["local_execution"] == 0, (
        f"expected remote execution, got events={events}"
    )


def test_profile_events_local_execution(started_cluster):
    """The same query with distributed_plan_execute_locally = 1 runs every stage
    in-process via the local executor. It emits DistributedPlanLocalExecution and
    dispatches nothing to remote workers, so the remote counters stay at 0."""
    query = "SELECT count(), sum(id), sum(group_key) FROM big"
    query_id = f"dist_profile_local_{uuid.uuid4().hex}"

    distributed = INITIATOR.query(
        f"{query} SETTINGS {DISTRIBUTED_SETTINGS}, distributed_plan_execute_locally = 1",
        query_id=query_id,
    )
    assert distributed == INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")

    events = _distributed_profile_events(query_id)
    assert events["local_execution"] > 0, (
        f"expected local execution to be recorded, got events={events}"
    )
    assert events["remote_tasks"] == 0, (
        f"expected no remote tasks for local execution, got events={events}"
    )
    assert events["hosts_used"] == 0, (
        f"expected no host assignment for local execution, got events={events}"
    )


@EXCHANGE_KINDS
def test_join_runtime_filters(started_cluster, exchange_kind):
    """A shuffle join sends the runtime filter states of its build tasks through one `rf_merge_*`
    task to the probe tasks. The result must match the non-distributed query, and no worker task
    may keep running after the query ends."""
    buckets = 3
    query = "SELECT count(), sum(b.id) FROM big AS b INNER JOIN small AS s ON b.id = s.id"
    query_id = f"dist_join_rf_{uuid.uuid4().hex}"
    distributed = INITIATOR.query(
        f"{query} SETTINGS {DISTRIBUTED_SETTINGS}, " + _override(
            exchange_kind,
            "enable_join_runtime_filters = 1",
            "distributed_plan_join_runtime_filters = 1",
            "join_runtime_filter_min_probe_rows = 0",
        ),
        query_id=query_id,
    )
    assert distributed == INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")

    # Worker tasks carry the initiator query id as `initial_query_id` and the task id as `query`.
    tasks = []
    for node in NODES:
        node.query("SYSTEM FLUSH LOGS query_log")
        result = node.query(
            f"""
            SELECT query, ProfileEvents['RuntimeFilterStatesSent'],
                ProfileEvents['StreamingExchangeSendBytes'] + ProfileEvents['StreamingExchangeReceiveBytes'],
                ProfileEvents['WriteBufferFromS3Bytes'], ProfileEvents['ReadBufferFromS3Bytes']
            FROM system.query_log
            WHERE type = 'QueryFinish' AND initial_query_id = '{query_id}' AND query_id != initial_query_id
            """
        )
        tasks += [line.split("\t") for line in result.strip().splitlines()]

    merge_tasks = [task for task in tasks if task[0].startswith("rf_merge_")]
    assert len(merge_tasks) == 1, tasks
    # Each build task sends its partial state once, to the merge task.
    assert sum(int(task[1]) for task in tasks if task not in merge_tasks) == buckets, tasks
    if exchange_kind == "Persisted":
        # On a persisted chain the merge task reads and writes the states as files in MinIO.
        streaming_bytes, s3_written, s3_read = (int(field) for field in merge_tasks[0][2:])
        assert streaming_bytes == 0 and s3_read > 0 and s3_written > 0, merge_tasks

    for node in NODES:
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM system.processes WHERE initial_query_id = '{query_id}'",
            "0",
            retry_count=120,
        )


@EXCHANGE_KINDS
def test_join_with_aggregation(started_cluster, exchange_kind):
    """Combined shuffle: aggregate one side, broadcast the small side, then
    join. Verifies that exchanges around aggregation and join compose."""
    distributed, baseline = _run_both_ways(
        """
        SELECT g.group_key, g.cnt, s.label
        FROM (
            SELECT group_key, count() AS cnt FROM big GROUP BY group_key
        ) AS g
        INNER JOIN small AS s ON g.group_key = s.id
        ORDER BY g.group_key
        """,
        settings_override=_override(
            exchange_kind,
            "distributed_plan_max_rows_to_broadcast = 10000",
            "distributed_plan_force_shuffle_aggregation = 1",
        ),
        expected_plan="""\
            Expression (Project names)
              GatherExchange (sorted by (__table1.group_key ASC))
                Sorting (Sorting for ORDER BY)
                  Expression ((Before ORDER BY + Projection))
                    JoinLogical
                      Expression ((Change column names to column identifiers + (Project names + Projection)))
                        Aggregating
                          ShuffleExchange (by hash([__table2.group_key]))
                            Expression ((Before GROUP BY + Change column names to column identifiers))
                              ReadFromMergeTree (default.big)
                      BroadcastExchange
                        Expression (Change column names to column identifiers)
                          ReadFromMergeTree (default.small)
        """,
    )
    assert distributed == baseline


def _read_rows_all_nodes(query_id: str) -> int:
    """Rows read by a query across the whole cluster. The fragments run as secondary queries on the
    nodes that own the buckets and their reads are not accounted on the initiator, so the initial
    query alone only shows the rows it received - every node has to be summed by initial_query_id."""
    for node in NODES:
        node.query("SYSTEM FLUSH LOGS query_log")
    total = 0
    for node in NODES:
        total += int(
            node.query(
                f"""
                SELECT sum(read_rows) FROM system.query_log
                WHERE initial_query_id = '{query_id}' AND type = 'QueryFinish'
                """
            ).strip()
            or "0"
        )
    return total


@EXCHANGE_KINDS
def test_read_in_order(started_cluster, exchange_kind):
    """ORDER BY the table's sorting key reads each part in key order instead of scanning and sorting.
    A bucketed read is pinned to the coordinator's marks and cannot re-derive that, so the contract
    travels with the read; before it did, such a query was rejected outright."""
    for order in ("ASC", "DESC"):
        distributed, baseline = _run_both_ways(
            f"""
            SELECT id, group_key
            FROM big
            ORDER BY id {order}
            LIMIT 50
            """,
            settings_override=_override(exchange_kind, READ_IN_ORDER),
        )
        assert distributed == baseline

    # A window straddling a part boundary: every part holds a disjoint id range, so a stream ordered
    # only within its own part is wrong here even when the head of the stream is right.
    distributed, baseline = _run_both_ways(
        """
        SELECT id
        FROM big
        ORDER BY id
        LIMIT 20 OFFSET 24990
        """,
        settings_override=_override(exchange_kind, READ_IN_ORDER),
    )
    assert distributed == baseline


def test_distributed_order_by_without_distributed_read(started_cluster):
    """With the table under distributed_plan_max_rows_to_broadcast the read is never made distributed, so
    the scatter under the sorting has no gather to cancel it and survives. Nothing may rely on the read's
    order across it, so this shape keeps its full sort - the point of the case is that the rows are right
    anyway, since an ordered read wrongly assumed here returned rows from elsewhere in the table."""
    # Above the 100k rows of `big`, so tryMakeDistributedRead leaves the read alone. Last value wins over
    # the 0 in DISTRIBUTED_SETTINGS.
    no_distributed_read = "distributed_plan_max_rows_to_broadcast = 1000000, " + READ_IN_ORDER

    # A ScatterExchange (rather than the ShuffleExchange a bucketed read's gather collapses into) is what
    # says the read was left non-distributed, so the case cannot quietly go back to testing the bucketed
    # path if that threshold ever stops applying.
    plan = INITIATOR.query(
        f"EXPLAIN PLAN SELECT id FROM big ORDER BY id LIMIT 5 "
        f"SETTINGS {DISTRIBUTED_SETTINGS}, {no_distributed_read}"
    )
    assert "ScatterExchange" in plan and "ShuffleExchange" not in plan, plan

    for order in ("ASC", "DESC"):
        # OFFSET lands the window across a part boundary, where a stream ordered only within its own
        # part is wrong even though the head of the stream looks right.
        distributed, baseline = _run_both_ways(
            f"""
            SELECT id
            FROM big
            ORDER BY id {order}
            LIMIT 20 OFFSET 24990
            """,
            settings_override=no_distributed_read,
        )
        assert distributed == baseline


def test_read_in_order_with_reader_buckets_unlike_scatter(started_cluster):
    """The scatter under the sorting takes the bucket count of the distributed read below it, not
    `distributed_plan_default_shuffle_join_bucket_count`, so even with the two settings different the pair
    collapses and the ordered read feeds the sorting directly. The window straddles a part boundary, where
    a stream ordered only within its own part would be wrong; the repeats catch an intermittent order."""
    query = "SELECT id FROM big ORDER BY id ASC LIMIT 20 OFFSET 24990"
    baseline = INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")

    # 2 reader buckets against the 3 of `distributed_plan_default_shuffle_join_bucket_count`.
    reader_buckets = "distributed_plan_default_reader_bucket_count = 2, " + READ_IN_ORDER
    plan = INITIATOR.query(
        f"EXPLAIN PLAN {query} SETTINGS {DISTRIBUTED_SETTINGS}, {reader_buckets}"
    )
    assert "ShuffleExchange" not in plan and "ScatterExchange" not in plan, plan

    for _ in range(5):
        distributed = INITIATOR.query(
            f"{query} SETTINGS {DISTRIBUTED_SETTINGS}, {reader_buckets}"
        )
        assert distributed == baseline


def test_read_in_order_stops_early(started_cluster):
    """The optimization must actually engage in a distributed plan, not merely return correct rows:
    reading in key order lets the read stop once the limit is met, so it touches far fewer rows than
    the same distributed query with the optimization switched off."""
    query = """
        SELECT id
        FROM big
        ORDER BY id
        LIMIT 50
        """

    in_order_id = f"read_in_order_on_{uuid.uuid4().hex}"
    scan_id = f"read_in_order_off_{uuid.uuid4().hex}"

    # Pin the optimization on rather than relying on its default, so the comparison keeps its meaning
    # if that default ever changes; the second run turns exactly that one setting off. Top-K filtering
    # also stops a sorted read early, by skipping granules past its threshold, so it is off in both runs.
    no_top_k = "use_top_k_dynamic_filtering = 0, use_skip_indexes_for_top_k = 0"
    in_order = INITIATOR.query(
        f"{query} SETTINGS {DISTRIBUTED_SETTINGS}, {READ_IN_ORDER}, {no_top_k}, optimize_read_in_order = 1", query_id=in_order_id
    )
    scan = INITIATOR.query(
        f"{query} SETTINGS {DISTRIBUTED_SETTINGS}, {READ_IN_ORDER}, {no_top_k}, optimize_read_in_order = 0", query_id=scan_id
    )

    # Same answer either way; only the amount of data read differs.
    assert in_order == scan
    assert in_order == INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")

    in_order_rows = _read_rows_all_nodes(in_order_id)
    scan_rows = _read_rows_all_nodes(scan_id)
    logging.info("read_rows in order: %s, scanning: %s", in_order_rows, scan_rows)

    # The table holds 100_000 rows, so a scan must account for far more than the 50 returned. A value
    # near the result size means the fragments' reads were not captured and the comparison is void.
    assert scan_rows > 10_000, (
        f"only {scan_rows} rows accounted for a full scan, so the measurement is not capturing the "
        f"fragment reads and the comparison below would be meaningless"
    )
    assert in_order_rows < scan_rows, (
        f"read-in-order did not reduce the rows read in a distributed plan "
        f"(in order {in_order_rows}, scanning {scan_rows})"
    )


def test_stopped_replica_is_not_a_worker(started_cluster):
    """The cluster of a `Replicated` database knows which of its replicas are active. When it is the
    worker cluster, a replica that is stopped but still registered must not get tasks: the query runs
    on the other replicas. After its restart the replica gets tasks again."""
    for node in NODES:
        node.query(
            "CREATE DATABASE workers_db "
            "ENGINE = Replicated('/clickhouse/databases/workers_db', '{shard}', '{replica}')"
        )

    query = "SELECT count(), sum(id), sum(group_key) FROM big"
    settings = f"{DISTRIBUTED_SETTINGS}, distributed_plan_worker_cluster = 'replicated_database'"
    expected = INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")
    try:
        query_id = f"cluster_in_query_log_{uuid.uuid4().hex}"
        assert INITIATOR.query(f"{query} SETTINGS {settings}", query_id=query_id) == expected
        INITIATOR.query("SYSTEM FLUSH LOGS query_log")
        assert (
            INITIATOR.query(
                f"SELECT stateless_worker_cluster FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
            ).strip()
            == "replicated_database"
        )

        # The shutdown of `node3` waits for the idle keep-alive connections from the other nodes
        # (up to `keep_alive_timeout`), so close them first.
        for node in (node1, node2):
            node.query("SYSTEM DROP CONNECTIONS CACHE")
        node3.stop_clickhouse()
        assert_eq_with_retry(
            INITIATOR,
            "SELECT count() FROM system.clusters WHERE cluster = 'workers_db' AND is_active = 0",
            "1",
        )

        # A task sent to the stopped replica would fail the query. The initiator can use the
        # liveness that it read before for a short time, so retry.
        assert_eq_with_retry(
            INITIATOR,
            f"{query} SETTINGS {settings}",
            expected,
            retry_count=10,
            ignore_error=True,
        )

        # The replica gets tasks again when it is active again.
        node3.start_clickhouse()
        assert_eq_with_retry(
            INITIATOR,
            "SELECT count() FROM system.clusters WHERE cluster = 'workers_db' AND is_active = 0",
            "0",
        )

        def count_tasks_on_restarted_replica():
            query_id = f"workers_after_restart_{uuid.uuid4().hex}"
            assert INITIATOR.query(f"{query} SETTINGS {settings}", query_id=query_id) == expected
            node3.query("SYSTEM FLUSH LOGS query_log")
            return int(
                node3.query(
                    f"SELECT count() FROM system.query_log WHERE initial_query_id = '{query_id}' AND type = 'QueryFinish'"
                )
            )

        wait_condition(count_tasks_on_restarted_replica, lambda count: count > 0, max_attempts=10, delay=0.5)
    finally:
        node3.start_clickhouse()
        for node in NODES:
            node.query("DROP DATABASE IF EXISTS workers_db SYNC")


def _read_bytes_all_nodes(query_id: str) -> int:
    """Bytes read by a query across the whole cluster, see `_read_rows_all_nodes`."""
    for node in NODES:
        node.query("SYSTEM FLUSH LOGS query_log")
    return sum(
        int(
            node.query(
                f"""
                SELECT sum(read_bytes) FROM system.query_log
                WHERE initial_query_id = '{query_id}' AND type = 'QueryFinish'
                """
            ).strip()
            or "0"
        )
        for node in NODES
    )


def test_global_lazy_materialization_numbers_rows_like_initiator(started_cluster):
    """A distributed read of `_part_starting_offset` numbers the rows of the parts of a replica with the starting
    offsets of the parts of the initiator, even when the replica has a part the initiator does not have yet and that
    comes first in its snapshot. Global lazy materialization of `ORDER BY ... LIMIT` relies on it: the build side
    selects the global row indexes `_part_starting_offset + _part_offset` that the probe side reads, on other nodes."""
    table = "glm_lagging"
    for node in NODES:
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"""
            CREATE TABLE {table} (id UInt64, k UInt64, payload String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{shard}}/{table}', '{{replica}}')
            PARTITION BY intDiv(id, 1000000) ORDER BY id
            SETTINGS index_granularity = 256, min_bytes_for_wide_part = 0
            """
        )
        node.query(f"SYSTEM STOP MERGES {table}")

    for batch in range(3):
        INITIATOR.query(
            f"INSERT INTO {table} SELECT 1000000 + number * 3 + {batch}, (number * 7919 + {batch} * 13) % 1000003, "
            f"repeat('x', 200) FROM numbers(20000)"
        )
    for node in NODES:
        node.query(f"SYSTEM SYNC REPLICA {table}")

    INITIATOR.query(f"SYSTEM STOP FETCHES {table}")
    try:
        # A part of the first partition, which the initiator does not have: it comes before the other parts on the
        # other replicas, and shifts the starting offsets of their parts.
        node2.query(f"INSERT INTO {table} SELECT number, number, repeat('w', 200) FROM numbers(20000)")
        node3.query(f"SYSTEM SYNC REPLICA {table}")
        assert int(INITIATOR.query(f"SELECT count() FROM {table}").strip()) == 60_000
        assert int(node3.query(f"SELECT count() FROM {table}").strip()) == 80_000

        settings = DISTRIBUTED_SETTINGS + ", distributed_plan_fallback_to_local_execution = 0"
        query = f"SELECT count(), sum(cityHash64(_part_starting_offset + _part_offset, id)) FROM {table}"
        assert INITIATOR.query(f"{query} SETTINGS {settings}") == INITIATOR.query(
            f"{query} SETTINGS make_distributed_plan = 0"
        )

        lazy_settings = settings + ", " + ", ".join([
            "enable_join_runtime_filters = 1",
            "enable_join_runtime_filters_index_analysis = 1",
            "use_skip_indexes_on_data_read = 1",
            "join_runtime_filter_min_probe_rows = 0",
            # The lazy materialization of a read would hide the bytes the second pass saves.
            "query_plan_optimize_lazy_materialization = 0",
            "query_plan_max_limit_for_lazy_materialization = 1000",
            "distributed_plan_global_lazy_materialization = 1",
        ])
        query = f"SELECT id, k, payload FROM {table} ORDER BY k, id LIMIT 10"
        plan = INITIATOR.query(f"EXPLAIN {query} SETTINGS {lazy_settings}")
        assert "Rows of the global lazy materialization" in plan, plan

        lazy_id = f"glm_lazy_{uuid.uuid4().hex}"
        plain_id = f"glm_plain_{uuid.uuid4().hex}"
        lazy = INITIATOR.query(f"{query} SETTINGS {lazy_settings}", query_id=lazy_id)
        plain = INITIATOR.query(
            f"{query} SETTINGS {lazy_settings}, distributed_plan_global_lazy_materialization = 0", query_id=plain_id
        )
        assert lazy == INITIATOR.query(f"{query} SETTINGS make_distributed_plan = 0")
        assert plain == lazy

        # The second pass reads the wide column of a few granules, the plain read the wide column of all rows.
        lazy_bytes = _read_bytes_all_nodes(lazy_id)
        plain_bytes = _read_bytes_all_nodes(plain_id)
        assert 0 < lazy_bytes * 2 < plain_bytes, f"lazy={lazy_bytes} plain={plain_bytes}"

        # The lazy materialization of a read on a replica finds the rows by the numbering of the initiator too.
        query = f"SELECT id, k, _part_starting_offset, payload FROM {table} ORDER BY k, id LIMIT 10"
        read_lazy_settings = (
            settings + ", query_plan_optimize_lazy_materialization = 1, distributed_plan_global_lazy_materialization = 0"
        )
        assert INITIATOR.query(f"{query} SETTINGS {read_lazy_settings}") == INITIATOR.query(
            f"{query} SETTINGS make_distributed_plan = 0"
        )
    finally:
        INITIATOR.query(f"SYSTEM START FETCHES {table}")
        for node in NODES:
            node.query(f"SYSTEM SYNC REPLICA {table}")
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")
