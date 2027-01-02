import json
import re
import time

import pytest

from helpers.cluster import ClickHouseCluster
import helpers.kafka.common as k
from helpers.keeper_utils import KeeperClient


cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/kafka_and_keeper.xml"],
    user_configs=["configs/users.xml"],
    with_kafka=True,
    with_zookeeper=True,
    macros={
        "kafka_broker": "kafka1",
        "kafka_topic_new": "mc_quota_topic",
        "kafka_group_name_new": "mc_quota_group",
        "kafka_client_id": "instance",
        "kafka_format_json_each_row": "JSONEachRow",
    },
)


@pytest.fixture(scope="module")
def kafka_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def kafka_setup_teardown():
    k.clean_test_database_and_topics(instance, cluster)
    yield


def create_kafka_table(table_name, topic_name, keeper_path,
                       replica_name, consumer_group=None, settings=None):
    """
    Return SQL that creates ONLY the Kafka table -- no destination, no materialized view.

    The StorageKafka2 constructor writes /replicas/<replica_name> at CREATE TABLE time
    (StorageKafka2.cpp:217), but `threadFunc` only streams once a materialized view is
    attached. Creating the tables first therefore registers every replica without any of
    them consuming yet, which is what `attach_materialized_view` below relies on.
    """
    query = k.generate_new_create_table_query(
        table_name=table_name,
        columns_def="key UInt64, value UInt64",
        database="test",
        topic_list=topic_name,
        consumer_group=consumer_group or topic_name,
        keeper_path=keeper_path,
        replica_name=replica_name,
        settings=settings,
    )
    return (
        f"DROP TABLE IF EXISTS test.mv_{table_name};"
        f"DROP TABLE IF EXISTS test.dst_{table_name};"
        f"DROP TABLE IF EXISTS test.{table_name};"
        f"{query};"
    )


def attach_materialized_view(table_name):
    """
    Return SQL that attaches the destination table and materialized view, which is what
    actually starts consumption for `table_name`.
    """
    return (
        f"CREATE TABLE test.dst_{table_name} (key UInt64, value UInt64)"
        f" ENGINE = MergeTree() ORDER BY key;"
        f"CREATE MATERIALIZED VIEW test.mv_{table_name} TO test.dst_{table_name}"
        f" AS SELECT * FROM test.{table_name};"
    )


def wait_for_replicas_registered(kafka_cluster, keeper_path, expected, timeout=60):
    """
    Block until /replicas holds `expected` children.

    This removes the convergence race the tests used to wait out. `active_replica_count`
    is the number of children of /replicas (getActiveReplicasInfo), so once every replica
    is registered each consumer computes the correct node_quota on its very first poll and
    no replica ever over-claims -- there is nothing to shed and nothing to settle.

    NOTE: this relies on active_replica_count counting *registered* replicas. If it is ever
    changed to consult the ephemeral is_active node, this setup has to change too.
    """
    base = f"{keeper_path}/replicas"
    start = time.time()
    seen = []
    while time.time() - start < timeout:
        try:
            seen = zk_ls(kafka_cluster, base)
        except Exception:
            seen = []
        if len(seen) >= expected:
            return seen
        time.sleep(1)
    pytest.fail(
        f"Only {len(seen)}/{expected} replicas registered under {base} within {timeout}s: {seen}"
    )


def zk_ls(kafka_cluster, path):
    with KeeperClient.from_cluster(kafka_cluster, keeper_node="zoo1") as zk:
        return zk.ls(path)


QUOTA_LOG_RE = re.compile(
    r"The consumer can have (\d+) permanent locks after the current round "
    r"\(node_quota=(\d+), active_replicas=(\d+), num_consumers=(\d+), idx=(\d+)\)"
)


def wait_for_quota_logs(instance, table_name, num_consumers, num_replicas,
                        timeout=90):
    """
    Wait until the server log shows the permanent-lock quota line for every
    consumer of the given table, with active_replicas == num_replicas (i.e.
    all replicas have registered).

    Returns a list of (can_lock, node_quota, active_replicas, num_consumers,
    idx) tuples, one per consumer.
    """
    start = time.time()
    hits = {}
    while time.time() - start < timeout:
        log = instance.grep_in_log("permanent locks after the current round")
        for line in log.splitlines():
            if table_name not in line:
                continue
            m = QUOTA_LOG_RE.search(line)
            if not m:
                continue
            can_lock, nq, ar, nc, idx = (int(x) for x in m.groups())
            if ar >= num_replicas:
                hits[idx] = (can_lock, nq, ar, nc, idx)
        if len(hits) >= num_consumers:
            return list(hits.values())
        time.sleep(2)
    pytest.fail(
        f"Timed out waiting for permanent-lock quota log lines for {table_name} "
        f"(saw {len(hits)}/{num_consumers} consumers, timeout={timeout}s)"
    )


def wait_for_partitions_claimed(instance, tables, num_partitions, timeout=240):
    """
    Poll `system.kafka_consumers` until every replica in `tables` holds at least one
    partition and the replicas together hold all `num_partitions`. Returns
    {table: partitions_held}.

    Deliberately weak, and here is why. `assignments` merges permanent AND temporary locks
    (KeeperHandlingConsumer::getStat reads both maps), so it cannot show the permanent
    distribution on its own. While one replica is still acquiring its share, the partitions
    it has not taken yet are momentarily free and a sibling picks them up as temporary
    locks -- so a node can transiently report more than its node_quota ([0,1,2] against a
    node_quota of 2 was observed on arm_asan_ubsan). Any tighter bound on the counts is
    therefore asserting something the code does not guarantee.

    What is guaranteed, and what this checks: every replica gets work, and the topic is
    fully claimed. That is enough to catch the bug this PR fixes -- on master one replica
    takes the whole topic and the other reports zero. The exact per-consumer quotas are
    asserted separately, and exactly, from the trace log.
    """
    start = time.time()
    last = None
    while time.time() - start < timeout:
        held = {}
        for table in tables:
            raw = instance.query(
                "SELECT sum(length(assignments.partition_id)) "
                "FROM system.kafka_consumers "
                f"WHERE database = 'test' AND table = '{table}'"
            ).strip()
            held[table] = int(raw) if raw and raw != "\\N" else 0
        last = held
        if all(v >= 1 for v in held.values()) and sum(held.values()) == num_partitions:
            return held
        time.sleep(2)
    pytest.fail(
        f"Partitions were never fully claimed with every replica busy "
        f"(expected {num_partitions} across {len(tables)} replicas); last seen: {last}"
    )


def wait_for_shard_partitions(instance, table, timeout=240):
    """
    Return the set of partition ids currently held by `table`'s consumers, waiting up to
    `timeout` for a non-empty result and returning an empty set if none arrives. The
    affinity check cares about *which* partitions a replica holds, not how many -- unlike
    the count, shard membership is not affected by convergence or by temporary locks, since
    the affinity filter runs before anything is locked.
    """
    start = time.time()
    while time.time() - start < timeout:
        raw = instance.query(
            "SELECT arrayFlatten(groupArray(assignments.partition_id)) "
            "FROM system.kafka_consumers "
            f"WHERE database = 'test' AND table = '{table}'"
        ).strip()
        if raw and raw != "[]":
            return set(int(x) for x in raw.strip("[]").split(",") if x.strip())
        time.sleep(2)
    return set()


@pytest.mark.parametrize(
    "num_partitions, num_replicas, num_consumers, expected_node_quota, case",
    [
        (12, 2, 3, 6, "even split: node_quota 6, per-consumer 2/2/2"),
        ( 4, 2, 3, 2, "P < R*N: the max(...,1) clamp must be per node; third consumer idles"),
        ( 7, 2, 3, 3, "P mod R != 0: node_quota 3, per-consumer 1/1/1"),
        ( 6, 3, 1, 2, "N=1: formula reduces to the pre-existing one"),
    ],
    ids=["even", "small_topic", "remainder", "single_consumer"],
)
def test_permanent_lock_quota(
    kafka_cluster, num_partitions, num_replicas, num_consumers,
    expected_node_quota, case,
):
    """
    Verify that the per-consumer permanent-lock quota is computed correctly:

        node_quota   = max(P / R, 1)
        per_consumer = node_quota / N + (idx < node_quota % N ? 1 : 0)

    so a node's N consumers sum to exactly node_quota.

    We verify the formula by parsing the server trace log that prints the
    computed quota for each consumer.  This avoids counting Keeper lock znodes,
    which include both permanent and temporary locks and are subject to timing
    races that make exact bounds unreliable.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = f"quota_{num_partitions}p_{num_replicas}r_{num_consumers}c"
    keeper_path = f"/clickhouse/test/{topic_name}"
    replicas = [f"r{i}" for i in range(1, num_replicas + 1)]

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        for p in range(num_partitions):
            k.kafka_produce(kafka_cluster, topic_name,
                            [json.dumps({"key": p, "value": 1})], retries=5)

        # Phase 1: create every Kafka table, so all replicas register in Keeper.
        # None of them consumes yet -- there is no materialized view attached.
        instance.query("\n".join(
            create_kafka_table(
                table_name=f"kafka_{topic_name}_{replica}",
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={
                    "kafka_num_consumers": num_consumers,
                    "kafka_thread_per_consumer": 1,
                },
            )
            for replica in replicas
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, num_replicas)

        # Phase 2: start consumption. Every consumer now sees active_replicas == R on its
        # first poll, so each takes exactly its share and nothing has to be rebalanced.
        instance.query("\n".join(
            attach_materialized_view(f"kafka_{topic_name}_{replica}") for replica in replicas
        ))

        for replica in replicas:
            table = f"kafka_{topic_name}_{replica}"
            quotas = wait_for_quota_logs(
                instance, table, num_consumers, num_replicas
            )

            total = sum(q[0] for q in quotas)
            assert total == expected_node_quota, (
                f"[{case}] {replica}: sum of per-consumer quotas = {total}, "
                f"expected node_quota = {expected_node_quota}; quotas = {quotas}"
            )

            for can_lock, nq, ar, nc, idx in quotas:
                expected = expected_node_quota // num_consumers + (
                    1 if idx < expected_node_quota % num_consumers else 0
                )
                assert can_lock == expected, (
                    f"[{case}] {replica} consumer idx={idx}: can_lock={can_lock}, "
                    f"expected {expected} (node_quota={nq}, N={nc})"
                )

                assert nq == expected_node_quota, (
                    f"[{case}] {replica} consumer idx={idx}: "
                    f"node_quota={nq}, expected {expected_node_quota}"
                )
                assert ar == num_replicas, (
                    f"[{case}] {replica} consumer idx={idx}: "
                    f"active_replicas={ar}, expected {num_replicas}"
                )

        # End-to-end: the quota was enforced, not just computed. Every replica gets work
        # and the topic is fully claimed -- on master one replica takes everything.
        held = wait_for_partitions_claimed(
            instance,
            [f"kafka_{topic_name}_{r}" for r in replicas],
            num_partitions,
        )
        for replica in replicas:
            table = f"kafka_{topic_name}_{replica}"
            assert held[table] >= 1, (
                f"[{case}] {replica} holds no partitions; held = {held}"
            )


def test_multi_consumer_with_partition_affinity(kafka_cluster):
    """
    Affinity shrinks P without shrinking N, so the quota must be computed from the shard's
    partition count, not the topic's. 16 partitions, kafka_shard_count=2, two replicas per
    shard, kafka_num_consumers=2.

    Each shard sees P_shard = 8 and R_shard = 2  ->  node_quota = max(8/2, 1) = 4
     split over 2 consumers -> 2, 2               ->  4 permanent locks per replica.

    Fails on master, where max(8/2, 1) = 4 per consumer x 2 consumers lets a single
    replica take an entire shard.

    Only upper bounds are asserted. A replica may legitimately hold nothing for a while --
    its shard peer can hold node_quota permanent locks plus one temporary lock per consumer
    and release them slowly.

    That ceiling, node_quota + num_consumers = 6, is below the shard's 8, which is what
    makes it worth asserting: on master a replica takes all 8 and trips it. At 8 partitions
    and 4 consumers it would be 6 against a shard of 4 and could never trip. Keep
    node_quota + num_consumers below P_shard when changing these numbers.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "quota_affinity_16p"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 16
    shard_count = 2
    num_consumers = 2
    expected_node_quota = 4

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        for p in range(num_partitions):
            k.kafka_produce(kafka_cluster, topic_name,
                            [json.dumps({"key": p, "value": 1})], retries=5)

        replicas = [(sh, ri, f"s{sh}_r{ri}") for sh in (1, 2) for ri in (1, 2)]

        # Phase 1: register every replica of both shards before any of them consumes.
        instance.query("\n".join(
            create_kafka_table(
                table_name=f"kafka_aff_{replica}",
                topic_name=topic_name,
                consumer_group=f"{topic_name}_cg_s{sh}",
                keeper_path=keeper_path,
                replica_name=replica,
                settings={
                    "kafka_num_consumers": num_consumers,
                    "kafka_thread_per_consumer": 1,
                    # kafka_partition_shard_num is a String setting, so it has to render
                    # quoted. Passing an int makes create_settings_string emit it bare and
                    # CREATE TABLE fails with
                    #   Code: 170. Bad get: has UInt64, requested String
                    "kafka_partition_shard_num": str(sh),
                    "kafka_shard_count": shard_count,
                },
            )
            for sh, _ri, replica in replicas
        ))
        # All four replicas share one keeper_path, so /replicas holds all of them; the
        # shard filter in getActiveReplicasInfo then narrows each consumer to its own shard.
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))

        # Phase 2: start consumption with every replica already visible.
        instance.query("\n".join(
            attach_materialized_view(f"kafka_aff_{replica}") for _sh, _ri, replica in replicas
        ))

        for shard_num in (1, 2):
            for replica_idx in (1, 2):
                replica = f"s{shard_num}_r{replica_idx}"
                table = f"kafka_aff_{replica}"

                quotas = wait_for_quota_logs(instance, table, num_consumers, 2)

                total = sum(q[0] for q in quotas)
                assert total == expected_node_quota, (
                    f"{replica}: sum of per-consumer quotas = {total}, expected "
                    f"{expected_node_quota} (P_shard 8 / R_shard 2); quotas = {quotas}"
                )

                for _can_lock, nq, ar, _nc, idx in quotas:
                    assert nq == expected_node_quota, (
                        f"{replica} idx={idx}: node_quota={nq}, expected "
                        f"{expected_node_quota} — affinity filter must shrink "
                        f"topic_partitions_count before the quota is computed"
                    )
                    assert ar == 2, (
                        f"{replica} idx={idx}: active_replicas={ar}, expected 2 "
                        f"(only replicas of the same shard should be counted)"
                    )

                # Affinity's own contract: a replica must only ever hold partitions of its
                # own shard. Exact per-consumer counts are deliberately NOT asserted here --
                # the parametrized cases above already prove enforcement, while here the
                # counts are sensitive to convergence timing: `assignments` merges permanent
                # and temporary locks (KeeperHandlingConsumer::getStat), and while a replica
                # that registered first sheds its surplus the partitions it releases are
                # briefly picked up as temporary locks by its shard peer.
                effective = shard_num - 1
                held = wait_for_shard_partitions(instance, table)
                assert all(pid % shard_count == effective for pid in held), (
                    f"{replica} (shard {shard_num}) holds partitions from another shard: "
                    f"{sorted(held)} -- the affinity filter must be applied before locking"
                )
                assert len(held) <= expected_node_quota + num_consumers, (
                    f"{replica} (shard {shard_num}) holds {len(held)} partitions "
                    f"{sorted(held)}, above the ceiling of node_quota "
                    f"({expected_node_quota}) + num_consumers ({num_consumers})"
                )


TMP_QUOTA_LOG_RE = re.compile(
    r"The consumer can take (\d+) temporary locks in the current round "
    r"\(available=(\d+), idx=(\d+)\)"
)

# The inverted shrink condition reset a quota of 1 to 0 in the next round, so it never
# produced two consecutive non-zero quotas. Longer runs are not guaranteed: the four replicas
# share one schedule, so their rounds can overlap and re-contest the three leftover partitions
# every round (quotas 1, 2, 0, 1, 2, 0, ...).
REQUIRED_NONZERO_RUN = 2


def collect_tmp_quota_sequences(instance, tables, consumer_idx=0):
    """
    Return {table: [(quota, available), ...]} in log order for one consumer of each table.

    `lockTemporaryLocksLocked` logs the line in every round, including the rounds that reset
    the quota to zero (no available partitions, or a replica without locks). Those rounds
    must be observed: otherwise the old alternating 1, 0, 1, 0, ... pattern under
    fluctuating availability would look like a run of consecutive non-zero quotas.
    """
    sequences = {table: [] for table in tables}
    log = instance.grep_in_log("temporary locks in the current round")
    for line in log.splitlines():
        match = TMP_QUOTA_LOG_RE.search(line)
        if not match:
            continue
        quota, available, idx = (int(x) for x in match.groups())
        if idx != consumer_idx:
            continue
        for table in tables:
            if table in line:
                sequences[table].append((quota, available))
                break
    return sequences


def longest_nonzero_run(sequence):
    """Length of the longest streak of consecutive rounds with a non-zero quota."""
    best = current = 0
    for quota, _available in sequence:
        current = current + 1 if quota > 0 else 0
        best = max(best, current)
    return best


def test_temporary_lock_quota_is_retained_across_rounds(kafka_cluster):
    """
    A consumer must be able to keep its temporary-lock quota across rounds.

    `lockTemporaryLocksLocked` grows the quota by one per round, capped at the number of
    available partitions, and shrinks it only when it exceeds that number. Before the fix
    the shrink condition was inverted, so a quota of 1 was always pushed back to 0 and the
    quota alternated 1, 0, 1, 0, ... -- a consumer held a temporary lock only every other
    round, and every reacquisition moved the partition to another replica and rewound it.

    The absolute quota value is deliberately not asserted: the leftover partitions
    (P mod R) are fewer than the replicas competing for them, so even the fixed code
    converges to 1 here. The run length is what separates the two behaviours.

    11 partitions over 4 replicas: node_quota = max(11/4, 1) = 2 pins 8 partitions and
    leaves 3 for temporary locks. Every replica holds permanent locks; historically this
    also kept `has_replica_without_locks` false, which used to force the quota to 0 before
    the adjustment ran.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "tmp_quota_11p_4r"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 11
    replicas = [f"r{i}" for i in range(1, 5)]
    tables = [f"kafka_tmp_{replica}" for replica in replicas]
    timeout = 300

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        for p in range(num_partitions):
            k.kafka_produce(kafka_cluster, topic_name,
                            [json.dumps({"key": p, "value": 1})], retries=5)

        # Phase 1: register all replicas before any of them consumes, so each one computes
        # node_quota against the full replica set.
        #
        # The quota is only adjusted on the slow path of `prepareToPoll`, once every
        # LOCKS_REFRESH_POLLS (15) polls. The short timeouts keep a round at a few seconds;
        # with the defaults it would be minutes per round.
        instance.query("\n".join(
            create_kafka_table(
                table_name=table,
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={
                    "kafka_num_consumers": 1,
                    "kafka_poll_timeout_ms": 50,
                    "kafka_consumer_reschedule_ms": 100,
                    "kafka_flush_interval_ms": 500,
                },
            )
            for table, replica in zip(tables, replicas)
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))

        # Phase 2: start consuming. The 8 permanent locks settle first, then the remaining
        # 3 partitions drive the temporary-lock quota.
        instance.query("\n".join(
            attach_materialized_view(table) for table in tables
        ))

        start = time.time()
        sequences = {}
        while time.time() - start < timeout:
            sequences = collect_tmp_quota_sequences(instance, tables)
            if any(longest_nonzero_run(seq) >= REQUIRED_NONZERO_RUN
                   for seq in sequences.values()):
                return
            time.sleep(2)

        observed = "; ".join(
            f"{table}: quotas={[q for q, _a in seq]} available={[a for _q, a in seq]}"
            for table, seq in sequences.items()
        )
        rounds = max((len(seq) for seq in sequences.values()), default=0)
        if rounds < REQUIRED_NONZERO_RUN:
            pytest.fail(
                f"Only {rounds} temporary-lock quota rounds were logged within {timeout}s, "
                f"so the quota logic was never exercised and the test proves nothing: "
                f"{observed}"
            )
        pytest.fail(
            f"No consumer kept a non-zero temporary-lock quota for {REQUIRED_NONZERO_RUN} "
            f"consecutive rounds, i.e. the quota still collapses after every increase: "
            f"{observed}"
        )


# Short rounds: the locks are only refreshed on the slow path of `prepareToPoll`, once every
# LOCKS_REFRESH_POLLS (15) polls, which takes minutes with the default timeouts.
FAST_ROUND_SETTINGS = {
    "kafka_poll_timeout_ms": 50,
    "kafka_consumer_reschedule_ms": 100,
    "kafka_flush_interval_ms": 500,
}


def consumer_partition_counts(instance, table):
    """Number of topic partitions (permanent and temporary locks) held by each consumer of `table`."""
    raw = instance.query(
        "SELECT length(assignments.partition_id) FROM system.kafka_consumers "
        f"WHERE database = 'test' AND table = '{table}' ORDER BY consumer_id"
    ).strip()
    return [int(x) for x in raw.split("\n") if x.strip()]


def produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset):
    producer = k.get_kafka_producer(kafka_cluster.kafka_port, k.producer_serializer, 15)
    for p in range(num_partitions):
        producer.send(
            topic=topic_name,
            value=json.dumps({"key": key_offset + p, "value": 1}),
            partition=p,
        )
    producer.flush()


def count_consumed_rows(instance, tables):
    return sum(int(instance.query(f"SELECT count() FROM test.dst_{table}").strip()) for table in tables)


def test_failover_converges_to_the_permanent_quota(kafka_cluster):
    """
    After a replica is lost, the survivors must converge to their permanent quota, and no consumer may keep a
    temporary lock on a topic partition that another consumer needs for its permanent quota.

    12 partitions, 3 replicas x 2 consumers: node_quota = 4, 2 per consumer. When r3 is detached, node_quota becomes
    6, 3 per consumer, and the 4 topic partitions of r3 are free. Before the fix the first consumer that refreshed took
    its 3rd permanent lock and a temporary lock on top of it. It released and retook the temporary lock in every round,
    so the consumer waiting for that topic partition only got it if its own round happened to fall into the short
    window in between: some consumers held 4 topic partitions, others 2, and in production this took hours.

    With the fix the holder leaves the free topic partitions to the consumer below its quota, so every consumer ends
    up with exactly 3. All rows produced after the failover must arrive, i.e. no topic partition is left unconsumed.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "failover_12p_3r_2c"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 12
    num_consumers = 2
    replicas = ["r1", "r2", "r3"]
    tables = {replica: f"kafka_failover_{replica}" for replica in replicas}
    survivors = ["r1", "r2"]
    timeout = 180

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        instance.query("\n".join(
            create_kafka_table(
                table_name=tables[replica],
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={
                    "kafka_num_consumers": num_consumers,
                    "kafka_thread_per_consumer": 1,
                    **FAST_ROUND_SETTINGS,
                },
            )
            for replica in replicas
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))
        instance.query("\n".join(attach_materialized_view(tables[replica]) for replica in replicas))
        wait_for_partitions_claimed(instance, list(tables.values()), num_partitions)

        # Lose r3 gracefully: its `is_active` node and all of its locks disappear at once.
        instance.query(f"DROP TABLE test.mv_{tables['r3']}; DETACH TABLE test.{tables['r3']} SYNC;")
        try:
            expected_per_consumer = num_partitions // len(survivors) // num_consumers
            start = time.time()
            counts = {}
            while time.time() - start < timeout:
                counts = {replica: consumer_partition_counts(instance, tables[replica]) for replica in survivors}
                if all(c == [expected_per_consumer] * num_consumers for c in counts.values()):
                    break
                time.sleep(1)
            else:
                pytest.fail(
                    f"The survivors did not converge to {expected_per_consumer} topic partitions per consumer "
                    f"within {timeout}s, last seen: {counts}"
                )

            # Every topic partition is consumed after the failover.
            produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset=1000)
            start = time.time()
            consumed = 0
            while time.time() - start < timeout:
                consumed = count_consumed_rows(instance, [tables[replica] for replica in survivors])
                if consumed >= num_partitions:
                    break
                time.sleep(1)
            assert consumed == num_partitions, (
                f"Expected {num_partitions} rows, one per topic partition, got {consumed}"
            )
        finally:
            # The cleanup drops only attached tables. A detached replica keeps its Keeper entry, so the Keeper path
            # with the committed offsets would survive into the next run of the test.
            instance.query(f"ATTACH TABLE test.{tables['r3']}")


def test_survivors_reach_their_quota_next_to_consumers_without_partitions(kafka_cluster):
    """
    After a failover every survivor must reach its permanent quota, also when the survivors have consumers without
    topic partitions.

    12 partitions, 4 replicas x 8 consumers: node_quota = 3, so 3 consumers of every replica hold a topic partition and
    5 hold none. When r4 is detached, node_quota becomes 4 and every survivor is below its quota, while still holding
    locks. A consumer without topic partitions refreshes its locks on every reschedule. Before the fix all of these
    refreshes counted as yield rounds, so such a consumer stopped yielding within a second, could take a free topic
    partition that a survivor needs for its quota as a temporary lock, and released and retook it in the same refresh
    from then on.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "idle_consumers_12p_4r_8c"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 12
    replicas = ["r1", "r2", "r3", "r4"]
    tables = {replica: f"kafka_idle_cons_{replica}" for replica in replicas}
    survivors = ["r1", "r2", "r3"]
    node_quota = num_partitions // len(survivors)
    stable_samples = 5
    timeout = 180

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        instance.query("\n".join(
            create_kafka_table(
                table_name=tables[replica],
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={"kafka_num_consumers": 8, "kafka_thread_per_consumer": 1, **FAST_ROUND_SETTINGS},
            )
            for replica in replicas
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))
        instance.query("\n".join(attach_materialized_view(tables[replica]) for replica in replicas))
        wait_for_partitions_claimed(instance, list(tables.values()), num_partitions)

        instance.query(f"DROP TABLE test.mv_{tables['r4']}; DETACH TABLE test.{tables['r4']} SYNC;")
        try:
            # The topic partitions move between consumers while they settle, so require the quota in a few samples in
            # a row.
            start = time.time()
            in_a_row = 0
            counts = {}
            while time.time() - start < timeout:
                counts = {replica: replica_partition_count(instance, tables[replica]) for replica in survivors}
                in_a_row = in_a_row + 1 if all(c == node_quota for c in counts.values()) else 0
                if in_a_row >= stable_samples:
                    break
                time.sleep(1)
            else:
                pytest.fail(
                    f"The survivors did not settle at their quota of {node_quota} topic partitions within {timeout}s, "
                    f"last seen: {counts}"
                )

            produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset=0)
            start = time.time()
            consumed = 0
            while time.time() - start < timeout:
                consumed = count_consumed_rows(instance, [tables[replica] for replica in survivors])
                if consumed >= num_partitions:
                    break
                time.sleep(1)
            assert consumed == num_partitions, (
                f"Expected {num_partitions} rows, one per topic partition, got {consumed}"
            )
        finally:
            # See `test_failover_converges_to_the_permanent_quota`: a detached replica would keep the Keeper path.
            instance.query(f"ATTACH TABLE test.{tables['r4']}")


def test_replica_that_does_not_consume_is_still_covered(kafka_cluster):
    """
    A replica that is active in Keeper but does not consume (no materialized view attached) holds no locks. Its share
    of the topic partitions must still be consumed by the others with temporary locks. Guards the coverage path of the
    temporary-lock policy: it must not treat such a replica as "below quota" and wait for it forever.

    12 partitions, 3 replicas x 2 consumers, r3 never gets a materialized view.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "not_consuming_12p_3r_2c"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 12
    replicas = ["r1", "r2", "r3"]
    tables = {replica: f"kafka_idle_{replica}" for replica in replicas}
    consuming = ["r1", "r2"]
    timeout = 240

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        instance.query("\n".join(
            create_kafka_table(
                table_name=tables[replica],
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={"kafka_num_consumers": 2, "kafka_thread_per_consumer": 1, **FAST_ROUND_SETTINGS},
            )
            for replica in replicas
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))
        instance.query("\n".join(attach_materialized_view(tables[replica]) for replica in consuming))

        produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset=0)
        start = time.time()
        consumed = 0
        while time.time() - start < timeout:
            consumed = count_consumed_rows(instance, [tables[replica] for replica in consuming])
            if consumed >= num_partitions:
                break
            time.sleep(2)
        assert consumed == num_partitions, (
            f"Expected {num_partitions} rows, one per topic partition, got {consumed}: the share of the replica "
            f"that does not consume was not covered"
        )



def replica_partition_count(instance, table):
    """Number of topic partitions (permanent and temporary locks) held by all consumers of `table`."""
    return sum(consumer_partition_counts(instance, table))


def test_replica_holds_at_most_one_temporary_lock(kafka_cluster):
    """
    The consumers of a replica share one temporary lock, so a replica never holds more than node_quota + 1 topic
    partitions while every active replica holds locks.

    14 partitions, 3 replicas x 2 consumers: node_quota = 4, 2 per consumer, and 2 topic partitions are left for
    temporary locks. With a temporary lock per consumer both of them could end up on the two consumers of the same
    replica, i.e. 6 topic partitions on one replica.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "tmp_lock_cap_14p_3r_2c"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 14
    replicas = ["r1", "r2", "r3"]
    tables = {replica: f"kafka_cap_{replica}" for replica in replicas}
    node_quota = num_partitions // len(replicas)
    timeout = 180

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        instance.query("\n".join(
            create_kafka_table(
                table_name=tables[replica],
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={"kafka_num_consumers": 2, "kafka_thread_per_consumer": 1, **FAST_ROUND_SETTINGS},
            )
            for replica in replicas
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))
        instance.query("\n".join(attach_materialized_view(tables[replica]) for replica in replicas))

        # Wait until every replica holds its permanent quota, then for a few more rounds, so the temporary locks taken
        # while some replica still had no locks at all are released.
        start = time.time()
        counts = {}
        while time.time() - start < timeout:
            counts = {replica: replica_partition_count(instance, tables[replica]) for replica in replicas}
            if all(c >= node_quota for c in counts.values()):
                break
            time.sleep(1)
        else:
            pytest.fail(f"The replicas did not reach their quota of {node_quota} within {timeout}s, last seen: {counts}")
        time.sleep(10)

        # The consumers of a replica are read one after the other, so a single sample can count the temporary lock twice
        # while it moves from one consumer to the other. More than node_quota + 1 in two samples in a row is a violation.
        previous_over = set()
        for _ in range(30):
            counts = {replica: replica_partition_count(instance, tables[replica]) for replica in replicas}
            over = {replica for replica, c in counts.items() if c > node_quota + 1}
            assert not (over & previous_over), (
                f"A replica holds more than node_quota + 1 = {node_quota + 1} topic partitions: {counts}"
            )
            previous_over = over
            time.sleep(1)

        # The cap must not leave any topic partition unconsumed.
        produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset=0)
        start = time.time()
        consumed = 0
        while time.time() - start < timeout:
            consumed = count_consumed_rows(instance, list(tables.values()))
            if consumed >= num_partitions:
                break
            time.sleep(1)
        assert consumed == num_partitions, f"Expected {num_partitions} rows, one per topic partition, got {consumed}"


def test_replica_stuck_below_quota_does_not_block_temporary_partitions(kafka_cluster):
    """
    When a replica stays below its permanent quota after the yield rounds, the other replicas must keep consuming the
    free topic partitions with their temporary lock.

    A fake replica `ghost` is active and holds 28 locks, so it stays below its quota forever. 64 partitions, r1 with
    1 consumer: node_quota = 32, r1 holds 32 permanent locks and 4 topic partitions are free. After the yield rounds
    r1 must cover all of them, not only one temporary lock per replica. With the default
    `stream_kafka_locks_refresh_polls` (15) an assignment is polled 16 times: if r1 dropped its temporary locks in every
    other round, its assignment would alternate between 32 and more topic partitions, and the polling cursor, which
    survives the refresh, would never reach the temporary partitions.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "stuck_below_quota_64p"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 64
    table = "kafka_stuck_r1"
    # `ghost` stays below node_quota = 32. Few free topic partitions keep the test short: after the yield rounds the
    # temporary lock quota grows by one per round, so r1 holds all free topic partitions only after 8 + free rounds,
    # plus a few rounds for the polling cursor to reach them, and a round takes up to ~10s in sanitizer builds. With
    # 4 free ones it is ~150s, with 31 it was ~400s. r1 must keep more than 16 permanent locks, otherwise a single
    # round of 16 polls would reach every topic partition and the polling cursor would not matter.
    ghost_partitions = range(28)
    expected_rows = num_partitions - len(ghost_partitions)  # the topic partitions locked by `ghost` are never consumed
    timeout = 400

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        instance.query(create_kafka_table(
            table_name=table,
            topic_name=topic_name,
            consumer_group=topic_name,
            keeper_path=keeper_path,
            replica_name="r1",
            settings={"kafka_num_consumers": 1, "kafka_thread_per_consumer": 1, **FAST_ROUND_SETTINGS},
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, 1)

        zk = kafka_cluster.get_kazoo_client("zoo1")
        ghost_locks = []
        try:
            zk.ensure_path(f"{keeper_path}/replicas/ghost/is_active")
            zk.ensure_path(f"{keeper_path}/topic_partition_locks")
            for partition in ghost_partitions:
                zk.create(f"{keeper_path}/topic_partition_locks/{topic_name}_{partition}.lock", b"ghost")
                ghost_locks.append(partition)

            instance.query(attach_materialized_view(table))
            produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset=0)

            start = time.time()
            consumed = 0
            while time.time() - start < timeout:
                consumed = count_consumed_rows(instance, [table])
                if consumed >= expected_rows:
                    break
                time.sleep(1)
            assert consumed == expected_rows, (
                f"Expected {expected_rows} rows, one per topic partition not locked by the stuck replica, got "
                f"{consumed}: the free topic partitions were not covered by temporary locks"
            )
        finally:
            zk.delete(f"{keeper_path}/replicas/ghost", recursive=True)
            for partition in ghost_locks:
                zk.delete(f"{keeper_path}/topic_partition_locks/{topic_name}_{partition}.lock")
            zk.stop()
            zk.close()


def test_temporary_lock_of_replica_is_given_back_after_an_exception(kafka_cluster):
    """
    An exception after a consumer took the temporary lock of its replica must give it back, otherwise no consumer of the
    replica could take a temporary lock again.

    5 partitions, 2 replicas x 1 consumer: node_quota = 2, and the remaining topic partition can only be consumed with
    the temporary lock of a replica. The failpoint throws right after the temporary lock of the replica is taken, in
    every round of both replicas while it is enabled.
    """
    admin = k.get_admin_client(kafka_cluster)
    topic_name = "tmp_lock_exception_5p_2r_1c"
    keeper_path = f"/clickhouse/test/{topic_name}"
    num_partitions = 5
    replicas = ["r1", "r2"]
    tables = {replica: f"kafka_tmp_exc_{replica}" for replica in replicas}
    failpoint = "kafka2_throw_after_taking_replica_tmp_lock"
    injected = "Injected failure after taking the temporary lock of the replica"
    timeout = 180

    k.kafka_create_topic(admin, topic_name, num_partitions=num_partitions)
    with k.existing_kafka_topic(admin, topic_name):
        instance.query("\n".join(
            create_kafka_table(
                table_name=tables[replica],
                topic_name=topic_name,
                consumer_group=topic_name,
                keeper_path=keeper_path,
                replica_name=replica,
                settings={"kafka_num_consumers": 1, "kafka_thread_per_consumer": 1, **FAST_ROUND_SETTINGS},
            )
            for replica in replicas
        ))
        wait_for_replicas_registered(kafka_cluster, keeper_path, len(replicas))
        instance.query("\n".join(attach_materialized_view(tables[replica]) for replica in replicas))
        wait_for_partitions_claimed(instance, list(tables.values()), num_partitions)

        injected_before = instance.count_in_log(injected)
        instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        try:
            # Both replicas take their temporary lock in every round, so a few rounds are enough for both to hit it.
            start = time.time()
            while time.time() - start < timeout:
                if int(instance.count_in_log(injected)) >= int(injected_before) + 4:
                    break
                time.sleep(1)
            else:
                pytest.fail(f"The failpoint {failpoint} was not hit within {timeout}s")
            time.sleep(5)
        finally:
            instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

        produce_one_message_per_partition(kafka_cluster, topic_name, num_partitions, key_offset=0)
        start = time.time()
        consumed = 0
        while time.time() - start < timeout:
            consumed = count_consumed_rows(instance, list(tables.values()))
            if consumed >= num_partitions:
                break
            time.sleep(1)
        assert consumed == num_partitions, (
            f"Expected {num_partitions} rows, one per topic partition, got {consumed}: the temporary lock of a replica "
            f"was not given back after the exception"
        )

if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
