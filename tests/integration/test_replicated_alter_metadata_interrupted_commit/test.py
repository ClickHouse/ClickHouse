import re
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import read_metadata
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/fail_points.xml"],
    macros={"shard": "s1", "replica": "r1"},
    stay_alive=True,
    with_zookeeper=True,
)

FAILPOINT = "replicated_merge_tree_pause_after_alter_metadata_zk_commit"
FAILPOINT_CONFIG = "/etc/clickhouse-server/config.d/fail_points.xml"


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def replica_path(table):
    return f"/clickhouse/{table}/replicas/r1"


def read_metadata_version(table):
    return int(
        node.query(
            f"""
            SELECT value FROM system.zookeeper
            WHERE path = '{replica_path(table)}' AND name = 'metadata_version'
            """
        ).strip()
    )


def count_queue_entries(table):
    return int(
        node.query(
            f"SELECT count() FROM system.zookeeper WHERE path = '{replica_path(table)}/queue'"
        ).strip()
    )


def interrupt_alter(table, alter):
    """Run `alter` and leave it parked right after it committed the metadata to Keeper,
    i.e. in the window in which the local metadata file has not been written yet."""
    node.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")

    # alter_sync = 0 so the query returns without waiting for this replica to apply the entry;
    # the applying happens on a background queue thread, which is what parks at the failpoint.
    node.query(f"{alter} SETTINGS alter_sync = 0")

    node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE")


def readonly_failure_lines(table, error="Code: 122"):
    """Log lines in which the attach thread refused to start this table with this error. Both parts have
    to be on the same line: the log covers every table of the module, so testing for them separately
    could be satisfied by two unrelated lines. The table name is matched on word boundaries because one
    table name in this module is a prefix of another."""
    return [
        line
        for line in node.grep_in_log(
            "Initialization failed, table will remain readonly"
        ).splitlines()
        if re.search(rf"\b{re.escape(table)}\b", line) and error in line
    ]


def wait_readonly_failure_lines(table, error="Code: 122", retries=30, sleep_time=0.5):
    """is_readonly is already 1 while the attach thread is still running, so the readonly assertions are
    satisfied before the thread has thrown. Wait for the log line that proves it did."""
    for _ in range(retries):
        lines = readonly_failure_lines(table, error)
        if lines:
            return lines
        time.sleep(sleep_time)
    return []


def compared_digests(database):
    """(time, local digest, Keeper digest) of the database metadata, one per initialization of its DDL worker.
    Sorted by time, because the log is rotated on restart and grep goes through the files in another order."""
    return sorted(
        re.findall(
            r"(\d{4}\.\d\d\.\d\d \S+) .* local_digest=(\d+), zk_digest=(\d+)",
            node.grep_in_log(f"DDLWorker({database}): Trying to initialize replication"),
        )
    )


def wait_compared_digests(database, after, retries=120, sleep_time=0.5):
    """The DDL worker is initialized in the background after a restart. Returns the local and the Keeper digest
    of its first initialization later than `after`. Counting the initializations instead would not work, because
    the oldest log files are removed."""
    for _ in range(retries):
        for logged_at, local_digest, keeper_digest in compared_digests(database):
            if logged_at > after:
                return local_digest, keeper_digest
        time.sleep(sleep_time)
    raise AssertionError(f"the DDL worker of {database} was not initialized")


def test_columns_delta_recovers(start_cluster):
    table = "interrupted_add_column"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} ADD COLUMN y UInt32")

    # The state under test really is the torn one: Keeper has the new metadata and still owes the
    # entry, while the local table does not know the new column yet.
    assert read_metadata_version(table) == 1
    assert count_queue_entries(table) >= 1
    assert (
        node.query(
            f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'y'"
        ).strip()
        == "0"
    )

    # Enabled from the config for this restart, the failpoint parks the queue's replay of the entry after
    # its Keeper commit and before it writes the local metadata file. A new column visible there can only
    # have been published by the startup.
    node.replace_in_config(
        FAILPOINT_CONFIG, f"<{FAILPOINT}>false<", f"<{FAILPOINT}>true<"
    )
    try:
        node.restart_clickhouse(kill=True)
        node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=120)
        assert count_queue_entries(table) >= 1
        assert (
            node.query(
                f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'y'"
            ).strip()
            == "1"
        )
        # Published with the metadata_version this replica committed, which new parts are stamped with.
        assert (
            node.query(
                f"SELECT metadata_version FROM system.tables WHERE name = '{table}'"
            ).strip()
            == "1"
        )
    finally:
        node.replace_in_config(
            FAILPOINT_CONFIG, f"<{FAILPOINT}>true<", f"<{FAILPOINT}>false<"
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "0\n"
    )
    assert node.query(f"SELECT y FROM {table}").strip() == "0"
    assert read_metadata_version(table) == 1

    # The queue, not the attach, is what persisted the metadata: the entry is only acknowledged
    # after executeMetadataAlter has written the local metadata file.
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.zookeeper WHERE path = '{replica_path(table)}/queue'",
        "0\n",
    )

    # A restart with nothing left in the queue must start clean, which it can only do if the
    # metadata file on disk was really updated rather than only the in-memory copy.
    node.restart_clickhouse()
    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "0\n"
    )
    assert node.query(f"SELECT y FROM {table}").strip() == "0"


def test_new_column_in_sorting_key_recovers(start_cluster):
    """The Keeper metadata may reference a column the local table does not have yet, so it can only be
    parsed against the columns from the same source. Guards the parse order of the recovery path."""
    table = "interrupted_add_column_reorder"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32, y UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY (x, y);
        INSERT INTO {table} VALUES (1, 2);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} ADD COLUMN z UInt32 AFTER y, MODIFY ORDER BY (x, y, -z)")

    assert read_metadata_version(table) == 1
    assert (
        node.query(
            f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'z'"
        ).strip()
        == "0"
    )

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "0\n"
    )
    assert node.query(f"SELECT z FROM {table}").strip() == "0"
    assert "-z" in node.query(f"SELECT sorting_key FROM system.tables WHERE name = '{table}'")

    # Every recovering test must leave its queue empty: the failpoint is process-global and one-shot, so an
    # entry still pending here would consume the next test's.
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.zookeeper WHERE path = '{replica_path(table)}/queue'",
        "0\n",
    )


def test_projections_delta_recovers(start_cluster):
    table = "interrupted_drop_projection"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32, PROJECTION p (SELECT x ORDER BY x))
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} DROP PROJECTION p")

    assert read_metadata_version(table) == 1
    assert count_queue_entries(table) >= 1
    assert (
        node.query(
            f"SELECT count() FROM system.projections WHERE table = '{table}' AND name = 'p'"
        ).strip()
        == "1"
    )

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "0\n"
    )
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.projections WHERE table = '{table}' AND name = 'p'",
        "0\n",
    )
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.zookeeper WHERE path = '{replica_path(table)}/queue'",
        "0\n",
    )

    node.restart_clickhouse()
    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "0\n"
    )


def test_no_pending_entry_still_refuses(start_cluster):
    """Without a queued ALTER_METADATA entry there is nothing that authorises adopting the Keeper
    metadata, so the replica must refuse exactly as it did before."""
    table = "no_pending_entry"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} ADD COLUMN y UInt32")

    assert read_metadata_version(table) == 1

    zk = cluster.get_kazoo_client("zoo1")
    queue_path = f"{replica_path(table)}/queue"
    entries = zk.get_children(queue_path)
    assert len(entries) >= 1
    for entry in entries:
        zk.delete(f"{queue_path}/{entry}")

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "1\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'y'"
        ).strip()
        == "0"
    )
    assert wait_readonly_failure_lines(
        table
    ), "expected a readonly initialization failure with Code: 122 for this table"


def test_entry_version_mismatch_still_refuses(start_cluster):
    """The pending entry has to account for the metadata_version this replica committed. If it does not,
    the entry says nothing about the metadata that is actually in Keeper, so the replica must refuse even
    though an ALTER_METADATA entry is still queued."""
    table = "entry_version_mismatch"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} ADD COLUMN y UInt32")

    assert read_metadata_version(table) == 1

    zk = cluster.get_kazoo_client("zoo1")
    # Only metadata_version moves, to a value no entry carries. The queue and the columns/metadata
    # znodes stay exactly as the ALTER left them, so the version comparison is the only thing that can
    # make the replica refuse here.
    zk.set(f"{replica_path(table)}/metadata_version", b"7")
    assert count_queue_entries(table) >= 1

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "1\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'y'"
        ).strip()
        == "0"
    )
    assert wait_readonly_failure_lines(
        table
    ), "expected a readonly initialization failure with Code: 122 for this table"


def test_entry_payload_mismatch_still_refuses(start_cluster):
    """The pending entry has to carry byte-for-byte the columns this replica committed. With the
    committed columns rewritten behind the entry's back, even to an equal structure, the entry is not the
    one that committed them, so the replica must refuse and must not publish the entry's columns."""
    table = "entry_payload_mismatch"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} ADD COLUMN y UInt32")

    assert read_metadata_version(table) == 1

    zk = cluster.get_kazoo_client("zoo1")
    columns_path = f"{replica_path(table)}/columns"
    old_columns = zk.get(columns_path)[0]
    # The same columns spelled differently (`INT UNSIGNED` is an alias of `UInt32`), so the structure check
    # would accept the entry's columns and only the byte comparison against the entry can make the replica
    # refuse. The queue and metadata_version stay untouched.
    new_columns = old_columns.replace(b"`y` UInt32", b"`y` INT UNSIGNED")
    assert new_columns != old_columns, "the columns znode was not rewritten"
    zk.set(columns_path, new_columns)
    assert count_queue_entries(table) >= 1

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "1\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'y'"
        ).strip()
        == "0"
    )
    assert wait_readonly_failure_lines(
        table
    ), "expected a readonly initialization failure with Code: 122 for this table"


def test_entry_metadata_mismatch_still_refuses(start_cluster):
    """The pending entry has to carry byte-for-byte the metadata this replica committed, not only the
    columns. With the committed metadata rewritten behind the entry's back, even to an equal structure,
    the entry is not the one that committed it, so the replica must refuse and must not publish the
    entry's columns."""
    table = "entry_metadata_mismatch"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} ADD COLUMN y UInt32")

    assert read_metadata_version(table) == 1

    zk = cluster.get_kazoo_client("zoo1")
    metadata_path = f"{replica_path(table)}/metadata"
    old_metadata = zk.get(metadata_path)[0]
    # The same primary key written differently, so the structure check would accept the entry's metadata
    # and only the metadata byte comparison against the entry can make the replica refuse. The queue,
    # columns and metadata_version stay untouched.
    new_metadata, n = re.subn(rb"^primary key: x$", b"primary key: (x)", old_metadata, flags=re.M)
    assert n == 1, f"expected one primary key line, got {n}: {old_metadata!r}"
    zk.set(metadata_path, new_metadata)
    assert count_queue_entries(table) >= 1

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "1\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM system.columns WHERE table = '{table}' AND name = 'y'"
        ).strip()
        == "0"
    )
    assert wait_readonly_failure_lines(
        table
    ), "expected a readonly initialization failure with Code: 122 for this table"


def test_later_attach_failure_keeps_local_metadata(start_cluster):
    """An attach that fails after the structure check passed leaves the table readonly with its queue never
    loaded, so nothing applies the queued ALTER's conversions to the parts. The adopted metadata must not be
    published in that case: the parts are still read with the local metadata they were written with."""
    table = "attach_failure_after_adoption"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32, y UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        SYSTEM STOP MERGES {table};
        INSERT INTO {table} VALUES (1, 10);
        INSERT INTO {table} VALUES (2, 20), (3, 30);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} RENAME COLUMN y TO z")

    assert read_metadata_version(table) == 1
    assert count_queue_entries(table) >= 1
    assert (
        node.query(
            f"SELECT name FROM system.columns WHERE table = '{table}' ORDER BY position"
        )
        == "x\ny\n"
    )

    # The 2-row part becomes unexpected for this replica. That is more than half of its rows, so checkParts
    # refuses to start the table, after the structure check has already accepted the adopted metadata.
    unexpected_part = node.query(
        f"SELECT name FROM system.parts WHERE table = '{table}' AND active AND rows = 2"
    ).strip()
    assert unexpected_part, "expected the 2-row part to be active"
    zk = cluster.get_kazoo_client("zoo1")
    zk.delete(f"{replica_path(table)}/parts/{unexpected_part}", recursive=True)

    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node, f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'", "1\n"
    )
    assert wait_readonly_failure_lines(
        table, error="Code: 231"
    ), "expected a readonly initialization failure with Code: 231 for this table"
    assert (
        node.query(
            f"SELECT name FROM system.columns WHERE table = '{table}' ORDER BY position"
        )
        == "x\ny\n"
    )
    # With the adopted metadata published, this part would be read as if it already had the column `z`,
    # which it does not, and every value would come back as the default 0.
    assert node.query(f"SELECT x, y FROM {table} ORDER BY x") == "1\t10\n"


@pytest.mark.parametrize(
    "alter, result_after",
    [
        # The new column is not in the part: it is read as 0 unless the rename is applied to the read.
        pytest.param("RENAME COLUMN y TO z", "x\tz\n1\t10\n", id="rename"),
        # The old column is read as 0 if the drop is applied to the read already.
        pytest.param("DROP COLUMN y", "x\n1\n", id="drop"),
    ],
)
def test_startup_failure_keeps_local_metadata(start_cluster, alter, result_after):
    """A startup attempt that fails after the attach checks passed leaves the table readonly but readable, and
    the restarting thread retries it, dropping the loaded mutations first. Until an attempt gets through, the parts
    must keep being read with the local metadata they match; after that, the adopted metadata is read with the
    queued ALTER's conversions, also before the queue has written it to the local metadata file."""
    table = f"startup_failure_during_{alter.split()[0].lower()}"
    node.query(
        f"""
        DROP TABLE IF EXISTS {table} SYNC;
        CREATE TABLE {table} (x UInt32, y UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}', 'r1') ORDER BY x;
        INSERT INTO {table} VALUES (1, 10);
        """
    )

    interrupt_alter(table, f"ALTER TABLE {table} {alter}")

    assert read_metadata_version(table) == 1
    assert count_queue_entries(table) >= 1

    # With an unparsable quorum entry, every startup attempt fails in its last check, after loading the queue and
    # pulling the log, while the attach checks pass.
    node.stop_clickhouse(kill=True)
    zk = cluster.get_kazoo_client("zoo1")
    quorum_status_path = f"/clickhouse/{table}/quorum/status"
    zk.create(quorum_status_path, b"not a quorum entry")
    # Parks the queue's replay of the entry before it writes the local metadata file, as in
    # test_columns_delta_recovers. The replay cannot start before an attempt gets through.
    node.replace_in_config(
        FAILPOINT_CONFIG, f"<{FAILPOINT}>false<", f"<{FAILPOINT}>true<"
    )
    try:
        node.start_clickhouse()
        node.wait_for_log_line(
            rf"\b{table} \(ReplicatedMergeTreeRestartingThread\): Failed to restart the table",
            timeout=60,
            look_behind_lines=100000,
        )

        assert (
            node.query(f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'")
            == "1\n"
        )
        assert (
            node.query(
                f"SELECT name FROM system.columns WHERE table = '{table}' ORDER BY position"
            )
            == "x\ny\n"
        )
        assert node.query(f"SELECT x, y FROM {table}") == "1\t10\n"

        # The restarting thread retries with a backoff of up to 10 seconds.
        zk.delete(quorum_status_path)
        node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=120)
        assert_eq_with_retry(
            node,
            f"SELECT is_readonly FROM system.replicas WHERE table = '{table}'",
            "0\n",
        )
        assert count_queue_entries(table) >= 1
        assert node.query(f"SELECT * FROM {table} FORMAT TSVWithNames") == result_after
    finally:
        if zk.exists(quorum_status_path):
            zk.delete(quorum_status_path)
        node.replace_in_config(
            FAILPOINT_CONFIG, f"<{FAILPOINT}>true<", f"<{FAILPOINT}>false<"
        )
        node.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")

    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.zookeeper WHERE path = '{replica_path(table)}/queue'",
        "0\n",
    )


@pytest.mark.parametrize(
    "table, alter, ttl_days_after",
    [
        # Differs in the `metadata` znode: `Code: 342` if the replica refuses.
        pytest.param(
            "interrupted_table_ttl",
            "MODIFY TTL ts + INTERVAL 83 DAY",
            ["106", "83"],
            id="table_ttl",
        ),
        # Differs in the `columns` znode: `Code: 122` if the replica refuses.
        pytest.param(
            "interrupted_column_ttl",
            "MODIFY COLUMN v REMOVE TTL",
            ["57"],
            id="column_ttl",
        ),
    ],
)
def test_replicated_database_recovers(start_cluster, table, alter, ttl_days_after):
    """In a `Replicated` database the znodes of the replica and the digest of the database are committed in one
    transaction, right before the local metadata file is replaced."""
    database = f"db_{table}"
    # Explicit engine arguments need the macros in a `Replicated` database.
    table_in_keeper = f"{table}/s1"
    node.query(f"DROP DATABASE IF EXISTS {database} SYNC")
    node.query(
        f"CREATE DATABASE {database} ENGINE = Replicated('/clickhouse/databases/{database}', 's1', 'r1')"
    )
    node.query(
        f"""
        CREATE TABLE {database}.{table} (x UInt32, v UInt32 TTL ts + INTERVAL 106 DAY, ts DateTime)
        ENGINE = ReplicatedMergeTree('/clickhouse/{table}/{{shard}}', '{{replica}}')
        ORDER BY x TTL ts + INTERVAL 57 DAY
        """,
        settings={"database_replicated_allow_replicated_engine_arguments": 1},
    )
    node.query(f"INSERT INTO {database}.{table} VALUES (1, 10, now())")
    metadata_path = node.query(
        f"SELECT metadata_path FROM system.tables WHERE database = '{database}' AND name = '{table}'"
    ).strip()

    def ttl_days_in_file():
        return re.findall(r"toIntervalDay\((\d+)\)", read_metadata(node, metadata_path))

    assert ttl_days_in_file() == ["106", "57"]

    # The replay parks while it holds the mutexes of the database, so the ALTER query has to be finished by then.
    node.query(f"SYSTEM STOP REPLICATION QUEUES {database}.{table}")
    node.query(f"ALTER TABLE {database}.{table} {alter} SETTINGS alter_sync = 0")
    node.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")
    node.query(f"SYSTEM START REPLICATION QUEUES {database}.{table}")
    node.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE")

    # Until the restart nothing here may access the database, for the same reason.
    assert read_metadata_version(table_in_keeper) == 1
    assert count_queue_entries(table_in_keeper) >= 1
    assert ttl_days_in_file() == ["106", "57"]

    last_initialization = compared_digests(database)[-1][0]
    node.restart_clickhouse(kill=True)

    assert_eq_with_retry(
        node,
        f"SELECT is_readonly FROM system.replicas WHERE database = '{database}' AND table = '{table}'",
        "0\n",
    )
    local_digest, keeper_digest = wait_compared_digests(database, last_initialization)
    assert local_digest != keeper_digest

    # The entry is executed only after the database has finished its own recovery.
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM system.zookeeper WHERE path = '{replica_path(table_in_keeper)}/queue'",
        "0\n",
        retry_count=120,
    )
    assert ttl_days_in_file() == ttl_days_after
    assert node.query(f"SELECT x, v FROM {database}.{table}") == "1\t10\n"

    # The replay has brought the digest in Keeper back in line with the local metadata.
    last_initialization = compared_digests(database)[-1][0]
    node.restart_clickhouse()
    assert_eq_with_retry(
        node,
        f"SELECT is_readonly FROM system.replicas WHERE database = '{database}' AND table = '{table}'",
        "0\n",
    )
    local_digest, keeper_digest = wait_compared_digests(database, last_initialization)
    assert local_digest == keeper_digest

    node.query(f"DROP DATABASE {database} SYNC")
