import concurrent.futures
import uuid

import pytest
from kazoo.security import OPEN_ACL_UNSAFE, make_digest_acl

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/transactions.xml"],
    user_configs=["configs/users.xml"],
    stay_alive=True,
    with_zookeeper=True,
    # Transactions refuse to start unless Keeper advertises these.
    keeper_required_feature_flags=[
        "filtered_list",
        "multi_read",
        "list_with_stat_and_data",
        "check_stat",
        "create_if_not_exists",
        "try_remove",
    ],
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def tx(session, query):
    params = {"session_id": "session_{}".format(session)}
    return node.http_query(None, data=query, params=params)


def replace_txn_text(output: str, replace_map):
    for k, v in replace_map.items():
        output = output.replace(k, v)
    return output


def expect_part_info(
    replace_map,
    table_name: str,
    part_name: str,
    is_active: int,
    creation_tid: str,
    creation_csn: str,
    removal_tid: str,
    removal_csn: str,
):
    data = node.query(f"SELECT * FROM {table_name} WHERE _part='{part_name}'")
    print(f"part={part_name}, data={data}")
    res = node.query(
        f"SELECT active, creation_tid, 'csn' || toString(creation_csn) || '_', removal_tid, 'csn' || toString(removal_csn) || '_' FROM system.parts WHERE table='{table_name}' AND name='{part_name}'"
    )
    print(f"part={part_name}, info={res}")

    res = replace_txn_text(res.strip(), replace_map)
    res = res.split("\t")
    assert len(res) == 5
    assert int(res[0]) == is_active
    assert res[1] == creation_tid
    assert res[2] == creation_csn
    assert res[3] == removal_tid
    assert res[4] == removal_csn


def test_failed_start_releases_ephemeral_holders(start_cluster):
    # With transactions enabled, a transaction log that cannot be loaded must keep the server from
    # starting, and the failed TransactionManager::start() must give up its ephemeral node holders
    # cleanly: the attempt's instance is discarded and ~TransactionManager -> shutdown() removes them
    # under shutdown()'s own Keeper component guard. Without a component, tryRemove throws
    # LOGICAL_ERROR "Current component is empty", which aborts a debug build and force-closes the
    # shared Keeper session otherwise. That check needs enforce_keeper_component_tracking, which is
    # off by default but is written into every integration instance
    # (helpers/0_common_enforce_zookeeper_component_name.xml).
    zk = cluster.get_kazoo_client("zoo1")
    log_path = "/clickhouse/txn/log"
    entry_path = None
    original_entry = None
    try:
        # A committed write, so the log has an entry of a real transaction to corrupt below.
        node.query("DROP TABLE IF EXISTS txn_log_probe SYNC")
        node.query("CREATE TABLE txn_log_probe (n Int32) ENGINE = MergeTree ORDER BY n")
        tx(100, "BEGIN TRANSACTION")
        tx(100, "INSERT INTO txn_log_probe VALUES (1)")
        tx(100, "COMMIT")

        # Overwrite the data of that entry instead of adding a node to the log: every create under
        # the log advances its sequential counter, so an extra node would make the next commit skip
        # a CSN, and a reader that follows the log CSN by CSN would stall at the gap.
        zk.sync(log_path)
        newest = max(zk.get_children(log_path), key=lambda name: int(name[len("csn-") :]))
        entry_path = f"{log_path}/{newest}"
        original_entry, _ = zk.get(entry_path)
        # A CSN log entry claiming a format version this server does not know. Deserializing it
        # throws from reloadCSNLogs, i.e. after initOwnReplicaState has taken `_active` and the
        # cleanup lease.
        zk.set(entry_path, b"version: 2\n")

        # configs/transactions.xml enables transactions, so the next process initializes the log at
        # startup and must refuse to start.
        node.stop_clickhouse()
        node.start_clickhouse(expected_to_fail=True)

        # helpers/0_common_instance_config.xml sets <rotateOnOpen>, so count_in_log reads the log of
        # the process that has just refused to start.
        #
        # Precondition: the failed attempt had taken the cleanup lease, so its release path ran.
        assert int(node.count_in_log("Acquired cleanup lease")) >= 1
        # The startup error is the load failure itself, logged once the unwinding is complete ...
        assert int(node.count_in_log("Unknown CSN entry format version")) >= 1
        # ... and not an abort while releasing the holders: a debug build logs this needle from
        # abortOnFailedAssertion, a release build from ~EphemeralNodeHolder's own handler.
        assert int(node.count_in_log("Current component is empty")) == 0

        zk.set(entry_path, original_entry)
        # Restored: the started server may remove the entry from the log as outdated, so `finally`
        # must not try to restore it again.
        entry_path = None
        node.start_clickhouse()
        tx(101, "BEGIN TRANSACTION")
        tx(101, "ROLLBACK")
    finally:
        if entry_path is not None and original_entry is not None:
            zk.set(entry_path, original_entry)
        zk.stop()
        zk.close()
        if node.get_process_pid("clickhouse") is None:
            node.start_clickhouse()
        # The next test starts the server with Keeper unreachable, which must not need to load a
        # transactional part.
        node.query("DROP TABLE IF EXISTS txn_log_probe SYNC")


def test_start_is_retried_after_keeper_was_unavailable(start_cluster):
    # An unavailable Keeper does not keep a server with transactions enabled from starting, and the
    # failed initialization must not be published: the first transaction afterwards has to run
    # TransactionManager::start() on a fresh instance. It has to run before any test that creates a
    # transactional part: loading one while Keeper is unreachable would need the log.
    node.stop_clickhouse()
    with PartitionManager() as pm:
        pm.drop_instance_zk_connections(node, action="REJECT --reject-with tcp-reset")
        node.start_clickhouse(start_wait_sec=120)
        assert int(node.count_in_log("Cannot initialize the transaction log at startup")) >= 1
        assert int(node.count_in_log("Acquired cleanup lease")) == 0

    node.query_with_retry("SELECT count() FROM system.zookeeper WHERE path = '/'")
    tx(200, "BEGIN TRANSACTION")
    tx(200, "ROLLBACK")
    # The graceful stop above released the lease, so a started instance takes it again. An instance
    # published by the failed attempt would serve this transaction without ever taking it.
    assert int(node.count_in_log("Acquired cleanup lease")) >= 1


def test_startup_fails_on_other_keeper_errors(start_cluster):
    # Only an unavailable Keeper is tolerated at startup; any other Keeper error still keeps a server
    # with transactions enabled from starting. A persistent node with a child where this replica's
    # ephemeral `_active` node belongs makes TransactionSession::createActiveNode fail with
    # ZNODEEXISTS.
    zk = cluster.get_kazoo_client("zoo1")
    replicas = "/clickhouse/txn/replicas"
    zk.sync(replicas)
    sessions = [c for c in zk.get_children(replicas) if c.endswith("_session")]
    assert len(sessions) == 1, sessions
    active = f"{replicas}/{sessions[0][: -len('_session')]}_active"
    try:
        node.stop_clickhouse()
        zk.create(f"{active}/blocker", makepath=True)
        node.start_clickhouse(expected_to_fail=True)
        assert int(node.count_in_log(f"Node exists, path {active}")) >= 1
        assert int(node.count_in_log("Cannot initialize the transaction log at startup")) == 0
    finally:
        if zk.exists(active):
            zk.delete(active, recursive=True)
        zk.stop()
        zk.close()
        if node.get_process_pid("clickhouse") is None:
            node.start_clickhouse()


def test_startup_fails_when_keeper_denies_access(start_cluster):
    # Keeper denying access to the log (ZNOAUTH) is not an unavailable Keeper: credentials that do
    # not match the log's ACL fail the same way on every retry, so the server must not start.
    zk = cluster.get_kazoo_client("zoo1")
    zk.add_auth("digest", "txn_owner:secret")
    log_path = "/clickhouse/txn/log"
    try:
        node.stop_clickhouse()
        zk.set_acls(log_path, [make_digest_acl("txn_owner", "secret", all=True)])
        node.start_clickhouse(expected_to_fail=True)
        assert int(node.count_in_log(f"Not authenticated, path {log_path}")) >= 1
        assert int(node.count_in_log("Cannot initialize the transaction log at startup")) == 0
    finally:
        zk.set_acls(log_path, OPEN_ACL_UNSAFE)
        zk.stop()
        zk.close()
        if node.get_process_pid("clickhouse") is None:
            node.start_clickhouse()


def test_rollback_unfinished_on_restart1(start_cluster):
    node.query("DROP TABLE IF EXISTS mt")
    node.query(
        "create table mt (n int, m int) engine=MergeTree order by n partition by n % 2 settings remove_empty_parts = 0"
    )
    node.query("insert into mt values (1, 10), (2, 20)")
    # INSERT_1
    tid0 = "(1,1,'00000000-0000-0000-0000-000000000000',0)"

    # it will hold a snapshot and avoid parts cleanup
    tx(0, "begin transaction")

    tx(4, "begin transaction")

    tx(1, "begin transaction")
    tid1 = tx(1, "select transactionID()").strip()
    # ALTER_1
    tx(1, "alter table mt drop partition id '1'")
    tx(1, "commit")

    tx(1, "begin transaction")
    tid2 = tx(1, "select transactionID()").strip()
    # INSERT_2
    tx(1, "insert into mt values (3, 30), (4, 40)")
    tx(1, "commit")

    node.query("system flush logs")
    csn1 = node.query(
        "select csn from system.transactions_info_log where type='Commit' and tid={}".format(
            tid1
        )
    ).strip()
    csn2 = node.query(
        "select csn from system.transactions_info_log where type='Commit' and tid={}".format(
            tid2
        )
    ).strip()

    # insert a part before starting mutation and check that it will not be mutated
    # INSERT_3
    tx(4, "insert into mt values (9, 90)")

    # check that uncommitted mutation will be rolled back on restart
    tx(1, "begin transaction")
    tid3 = tx(1, "select transactionID()").strip()
    # INSERT_4
    tx(1, "insert into mt values (5, 50)")
    # ALTER_2
    tx(1, "alter table mt update m = m+n in partition id '1' where 1")

    # check that uncommitted insert will be rolled back on restart (using `START TRANSACTION` syntax)
    tx(3, "start transaction")
    tid5 = tx(3, "select transactionID()").strip()
    # INSERT_5
    tx(3, "insert into mt values (6, 70)")

    tid6 = tx(4, "select transactionID()").strip()
    tx(4, "commit")
    node.query("system flush logs")
    csn6 = node.query(
        "select csn from system.transactions_info_log where type='Commit' and tid={}".format(
            tid6
        )
    ).strip()

    node.restart_clickhouse(kill=True)
    node.query("SYSTEM WAIT LOADING PARTS mt")

    assert (
        node.query("select *, _part from mt order by n")
        == "2\t20\t0_2_2_0\n3\t30\t1_3_3_0\n4\t40\t0_4_4_0\n9\t90\t1_5_5_0\n"
    )

    replace_map = {
        tid0: "tid0",
        tid1: "tid1",
        "csn" + csn1 + "_": "csn_1",
        tid2: "tid2",
        "csn" + csn2 + "_": "csn_2",
        tid3: "tid3",
        tid5: "tid5",
        tid6: "tid6",
        "csn" + csn6 + "_": "csn_6",
    }

    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="0_2_2_0",
        is_active=1,
        creation_tid="tid0",  # Created by INSERT_1
        creation_csn="csn1_",  # Committed with Tx::NonTransactionalCSN = 1
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # Was being replaced by 0_2_2_0_7 by ALTER_2 in tid3 (not committed before restarting) -> the remove_tid is reset to Tx::Empty after restarting
        removal_csn="csn0_",  # No removal_csn, tid3 was not committed yet.
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="0_2_2_0_7",
        is_active=0,  # Created by tid3 in ALTER_2 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid3",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="0_4_4_0",
        is_active=1,  # Created by ALTER_2 in tid3 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid2",  # Created by  INSERT_2 in tid2
        creation_csn="csn_2",  # tid2 was commited
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="0_4_4_0_7",
        is_active=0,  # Created by ALTER_2 in tid3 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid3",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="0_8_8_0",
        is_active=0,  # Created by INSERT_5 in tid5 (not committed before restarting) -> is_active = 0, creation_tid = tid5
        creation_tid="tid5",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="1_1_1_0",
        is_active=0,
        creation_tid="tid0",  # Created by INSERT_1
        creation_csn="csn1_",  # Committed with Tx::NonTransactionalCSN = 1
        removal_tid="tid1",  # Was being drop by ALTER_1 in tid1
        removal_csn="csn_1",  # tid1 was committed with csn_1
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="1_3_3_0",
        is_active=1,
        creation_tid="tid2",  # Created by INSERT_2 in tid2
        creation_csn="csn_2",  # tid2 was commited with csn_2
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="1_3_3_0_7",
        is_active=0,  # Created by ALTER_2 in tid3 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid3",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="1_5_5_0",
        is_active=1,
        creation_tid="tid6",  # Created by INSERT_3 in tid6
        creation_csn="csn_6",  # tid6 was commited with csn_6
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="1_6_6_0",
        is_active=0,  # Created by INSERT_4 in tid3 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid3",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt",
        part_name="1_6_6_0_7",
        is_active=0,  # Created by ALTER_2 in tid3 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid3",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    node.query("DROP TABLE IF EXISTS mt SYNC")


def test_rollback_unfinished_on_restart2(start_cluster):
    node.query("DROP TABLE IF EXISTS mt2 SYNC")
    node.query(
        "create table mt2 (n int, m int) engine=MergeTree order by n partition by n % 2 settings remove_empty_parts = 0"
    )
    # INSERT_1
    node.query("insert into mt2 values (1, 10), (2, 20)")
    tid0 = "(1,1,'00000000-0000-0000-0000-000000000000',0)"

    # it will hold a snapshot and avoid parts cleanup
    tx(0, "begin transaction")

    tx(4, "begin transaction")

    tx(1, "begin transaction")
    tid1 = tx(1, "select transactionID()").strip()
    # ALTER_1
    tx(1, "alter table mt2 drop partition id '1'")
    tx(1, "commit")

    tx(1, "begin transaction")
    tid2 = tx(1, "select transactionID()").strip()
    # INSERT_2
    tx(1, "insert into mt2 values (3, 30), (4, 40)")
    tx(1, "commit")

    node.query("system flush logs")
    csn1 = node.query(
        "select csn from system.transactions_info_log where type='Commit' and tid={}".format(
            tid1
        )
    ).strip()
    csn2 = node.query(
        "select csn from system.transactions_info_log where type='Commit' and tid={}".format(
            tid2
        )
    ).strip()

    # check that uncommitted merge will be rolled back on restart
    tx(2, "begin transaction")
    tid4 = tx(2, "select transactionID()").strip()
    tx(
        2,
        "optimize table mt2 partition id '0' final settings optimize_throw_if_noop = 1",
    )

    # check that uncommitted insert will be rolled back on restart
    tx(3, "begin transaction")
    tid5 = tx(3, "select transactionID()").strip()
    # INSERT_3
    tx(3, "insert into mt2 values (6, 70)")

    tid6 = tx(4, "select transactionID()").strip()
    tx(4, "commit")
    node.query("system flush logs")
    csn6 = node.query(
        "select csn from system.transactions_info_log where type='Commit' and tid={}".format(
            tid6
        )
    ).strip()

    node.restart_clickhouse(kill=True)
    node.query("SYSTEM WAIT LOADING PARTS mt2")

    replace_map = {
        tid0: "tid0",
        tid1: "tid1",
        "csn" + csn1 + "_": "csn_1",
        tid2: "tid2",
        "csn" + csn2 + "_": "csn_2",
        tid4: "tid4",
        tid5: "tid5",
        tid6: "tid6",
        "csn" + csn6 + "_": "csn_6",
    }

    expect_part_info(
        replace_map=replace_map,
        table_name="mt2",
        part_name="0_2_2_0",
        is_active=1,
        creation_tid="tid0",  # Created by INSERT_1
        creation_csn="csn1_",  # Committed with Tx::NonTransactionalCSN = 1
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # Was being replaced by 0_2_2_0_7 by ALTER_1 in tid4 (not committed before restarting) -> the remove_tid is reset to Tx::Empty after restarting
        removal_csn="csn0_",  # No removal_csn, tid3 was not committed yet.
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt2",
        part_name="0_2_4_1",
        is_active=0,  # Created by ALTER_1 in tid3 (not committed before restarting) -> is_active = 0, creation_tid = tid3
        creation_tid="tid4",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt2",
        part_name="0_4_4_0",
        is_active=1,
        creation_tid="tid2",  # Created by INSERT_2
        creation_csn="csn_2",  # tid2 was commited with csn_2
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt2",
        part_name="0_5_5_0",
        is_active=0,  # Created by INSERT_3 in tid5 (not committed before restarting) -> is_active = 0, creation_tid = tid5
        creation_tid="tid5",
        creation_csn="csn18446744073709551615_",  # creation_csn is reset to Tx::RolledBackCSN = 18446744073709551615 after restarting
        # In the previous test version, the `removal_tid` is Tx::NonTransactionalLocalTID (tid0).
        # Because in `MergeTreeData::preparePartForRemoval`, it sets the removal lock to `Tx::NonTransactionalLocalTID``, and `removal_tid` is updated accordingly.
        # In this version, `removal_tid` is not updated when it locks the object for removal.
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt2",
        part_name="1_1_1_0",
        is_active=0,
        creation_tid="tid0",  # Created by INSERT_1
        creation_csn="csn1_",  # Committed with Tx::NonTransactionalCSN = 1
        removal_tid="tid1",  # Was being drop by ALTER_1 in tid1
        removal_csn="csn_1",  # tid1 was committed with csn_1
    )
    expect_part_info(
        replace_map=replace_map,
        table_name="mt2",
        part_name="1_3_3_0",
        is_active=1,
        creation_tid="tid2",  # Created by INSERT_2
        creation_csn="csn_2",  # tid2 was commited with csn_2
        removal_tid="(0,0,'00000000-0000-0000-0000-000000000000',0)",  # No transaction attempted to remove this part
        removal_csn="csn0_",  # No transaction attempted to remove this part
    )

    node.query("DROP TABLE IF EXISTS mt2 SYNC")


FAILPOINT = "merge_tree_commit_pause_before_removing_covered_parts"


def kill_inside_drop_partition_commit(table, values):
    """
    Inserts one row per value, each in its own transaction, then kills the server while
    `ALTER TABLE <table> DROP PARTITION 0` is between making its empty covering parts durable and
    storing the removal TID of the parts they cover.
    """
    # The failpoint is global: any commit that removes covered parts pauses at it, so a merge of any
    # table would satisfy the wait below and the SIGKILL would then capture a different operation.
    node.query("SYSTEM STOP MERGES")

    # Each committed transaction leaves one part with a real creation_tid, a committed creation_csn
    # and an empty removal_tid.  Partition 0 (even n) is dropped below, partition 1 is the control.
    for k in values:
        tx(k, "BEGIN TRANSACTION")
        tx(k, f"INSERT INTO {table} VALUES({k},{k})")
        tx(k, "COMMIT")

    # `SYSTEM STOP MERGES` only installs the merge blockers: a merge already past its last
    # cancellation check still commits, and any merge does remove covered parts, so it would
    # satisfy the wait below instead of the DROP.  A merge holds its `system.merges` entry until
    # after that commit, so an empty `system.merges` is what makes the DROP the only consumer.
    assert_eq_with_retry(
        node, "SELECT count() FROM system.merges", "0", retry_count=60, sleep_time=1
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")

    # DROP PARTITION never returns: it renames the empty covering part into place and then blocks at
    # the failpoint, holding the parts lock.
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
    try:
        # A mistyped name would otherwise only surface as BAD_ARGUMENTS on the waiting thread below.
        assert (
            node.query(
                f"SELECT count() FROM system.fail_points WHERE name = '{FAILPOINT}' AND enabled"
            ).strip()
            == "1"
        ), f"failpoint {FAILPOINT} is not enabled"

        drop_future = pool.submit(node.query, f"ALTER TABLE {table} DROP PARTITION 0")
        wait_future = pool.submit(node.query, f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE")

        done, _ = concurrent.futures.wait([wait_future], timeout=60)
        if not done:
            assert False, f"failpoint {FAILPOINT} not triggered within 60 s"
        wait_future.result()
        assert not drop_future.done(), "DROP PARTITION returned, so the commit was not paused"
        assert (
            node.query("SELECT count() FROM system.merges").strip() == "0"
        ), "a merge is parked at the failpoint, so the paused commit is not the DROP's"

        # SIGKILL: the paused thread never rolls back, so the on-disk state is exactly the window state.
        node.restart_clickhouse(kill=True)
    finally:
        # Only the kill clears the armed failpoint and the merge stop, so a failure before it would
        # leave every later commit that removes covered parts parked at the failpoint for the rest
        # of the module.  Disabling also resumes a thread already parked, and is a no-op once the
        # restart has cleared it.
        node.query_and_get_answer_with_error(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
        node.query_and_get_answer_with_error("SYSTEM START MERGES")
        # The disable above releases the parked commit and the wait, so joining is bounded, and the
        # module-scoped node must be handed on with no DROP PARTITION still in flight on the table.
        pool.shutdown(wait=True, cancel_futures=True)


def test_recover_removal_tid_of_part_covered_by_non_txn_part(start_cluster):
    """
    A non-transactional DROP PARTITION makes its empty covering part durable before it stores the
    removal TID of the parts it covers, and the two are separate writes.  Killing the server in
    between leaves an Outdated part whose creation was committed by a transaction but whose removal
    was never recorded; before the fix, loading it aborted the server on every subsequent start.

    Refer: https://github.com/ClickHouse/ClickHouse/issues/71136
    """
    node.query("DROP TABLE IF EXISTS mt4 SYNC")
    node.query(
        "CREATE TABLE mt4 (n int, m int) ENGINE=MergeTree ORDER BY n PARTITION BY n % 2"
        " SETTINGS remove_empty_parts = 0, old_parts_lifetime = 3600"
    )
    kill_inside_drop_partition_commit("mt4", range(1, 5))

    node.query("SYSTEM WAIT LOADING PARTS mt4")

    assert node.query("SELECT n FROM mt4 ORDER BY n") == "1\n3\n"

    empty_tid = "(0,0,'00000000-0000-0000-0000-000000000000',0)"
    non_txn_tid = "(1,1,'00000000-0000-0000-0000-000000000000',0)"

    # The empty covering parts survived the kill and were created without a transaction: DROP PARTITION
    # covers each dropped part with one empty part of the same block range at the next level.  They are
    # what makes the removal below a fact, and a non-transactional marker the truthful record of it.
    covers = node.query(
        "SELECT name FROM system.parts"
        " WHERE database='default' AND table='mt4' AND active=1"
        f"   AND creation_tid = {non_txn_tid} AND creation_csn = 1"
        " ORDER BY name"
    ).strip()
    assert covers == "0_2_2_1\n0_4_4_1", f"unexpected covering parts: {covers}"

    # The removal is now recorded exactly as a finished commit would have recorded it.  This is what
    # distinguishes completing the removal from silencing the error.
    recovered = node.query(
        "SELECT name FROM system.parts"
        " WHERE database='default' AND table='mt4' AND active=0"
        f"   AND removal_tid = {non_txn_tid} AND removal_csn = 1"
        " ORDER BY name"
    ).strip()
    assert recovered == "0_2_2_0\n0_4_4_0", f"unexpected recovered parts: {recovered}"

    # In-range control: the partition-1 parts carry the same committed-creation / unrecorded-removal
    # payload as the victims but are not covered, so they must be untouched.  Only a part covered by an
    # active part gets a removal marker, so this is what shows the fix is not a blanket stamp.
    control = node.query(
        "SELECT name FROM system.parts"
        " WHERE database='default' AND table='mt4' AND active=1"
        f"   AND creation_tid != {non_txn_tid} AND creation_csn > 1"
        f"   AND removal_tid = {empty_tid} AND removal_csn = 0"
        " ORDER BY name"
    ).strip()
    assert control == "1_1_1_0\n1_3_3_0", f"unexpected control parts: {control}"

    node.query("DROP TABLE IF EXISTS mt4 SYNC")


def test_recover_removal_tid_before_covering_parts_are_merged(start_cluster):
    """
    The interrupted removal is completed when the outdated parts are loaded, in the background after
    startup.  A transactional merge of the covering parts has to wait for it: the merged part is
    created by a transaction, so after another restart nothing would show the removal was finished.
    """
    node.query("DROP TABLE IF EXISTS mt5 SYNC")
    node.query(
        "CREATE TABLE mt5 (n int, m int) ENGINE=MergeTree ORDER BY n PARTITION BY n % 2"
        " SETTINGS remove_empty_parts = 0, old_parts_lifetime = 3600,"
        " sleep_before_loading_outdated_parts_ms = 20000"
    )
    # Six empty covering parts of equal size are merged at once with the default merge settings, and
    # the partition-1 part keeps the merges transactional after the restart.
    kill_inside_drop_partition_commit("mt5", [1, 2, 4, 6, 8, 10, 12])

    assert_eq_with_retry(
        node,
        "SELECT count() FROM system.parts"
        " WHERE database='default' AND table='mt5' AND active AND partition_id='0'",
        "1",
        retry_count=120,
        sleep_time=1,
    )

    non_txn_tid = "(1,1,'00000000-0000-0000-0000-000000000000',0)"
    merged = node.query(
        "SELECT name FROM system.parts"
        " WHERE database='default' AND table='mt5' AND active AND partition_id='0'"
        f"   AND creation_tid != {non_txn_tid} AND level = 2"
    ).strip()
    assert merged == "0_2_7_2", f"unexpected merged part: {merged}"

    recovered = node.query(
        "SELECT count() FROM system.parts"
        " WHERE database='default' AND table='mt5' AND partition_id='0' AND level = 0"
        f"   AND removal_tid = {non_txn_tid} AND removal_csn = 1"
    ).strip()
    assert recovered == "6", f"{recovered} of 6 covered parts recovered before the merge"

    node.restart_clickhouse(kill=True)
    node.query("SYSTEM WAIT LOADING PARTS mt5")
    assert node.query("SELECT n FROM mt5 ORDER BY n") == "1\n"

    node.query("DROP TABLE IF EXISTS mt5 SYNC")


def test_recover_removal_tid_before_covering_parts_are_mutated(start_cluster):
    """
    Same for a transactional mutation, which runs in a transaction even when no active part was
    involved in one.
    """
    node.query("DROP TABLE IF EXISTS mt6 SYNC")
    node.query(
        "CREATE TABLE mt6 (n int, m int) ENGINE=MergeTree ORDER BY n PARTITION BY n % 2"
        " SETTINGS remove_empty_parts = 0, old_parts_lifetime = 3600,"
        " sleep_before_loading_outdated_parts_ms = 20000"
    )
    # Only partition 0 has parts, so after the kill every active part is an empty covering part
    # created without a transaction.
    kill_inside_drop_partition_commit("mt6", [2, 4])

    tx(20, "BEGIN TRANSACTION")
    tx(20, "ALTER TABLE mt6 UPDATE m = m + 1 WHERE 1")
    tx(20, "COMMIT")

    non_txn_tid = "(1,1,'00000000-0000-0000-0000-000000000000',0)"
    mutated = node.query(
        "SELECT name FROM system.parts"
        " WHERE database='default' AND table='mt6' AND active"
        f"   AND creation_tid != {non_txn_tid}"
        " ORDER BY name"
    ).strip()
    assert mutated == "0_1_1_1_3\n0_2_2_1_3", f"unexpected mutated parts: {mutated}"

    recovered = node.query(
        "SELECT count() FROM system.parts"
        " WHERE database='default' AND table='mt6' AND level = 0"
        f"   AND removal_tid = {non_txn_tid} AND removal_csn = 1"
    ).strip()
    assert recovered == "2", f"{recovered} of 2 covered parts recovered before the mutation"

    node.restart_clickhouse(kill=True)
    node.query("SYSTEM WAIT LOADING PARTS mt6")
    assert node.query("SELECT count() FROM mt6") == "0\n"

    node.query("DROP TABLE IF EXISTS mt6 SYNC")


def test_recover_removal_tid_after_log_truncation(start_cluster):
    """
    The server is killed after a merge is committed and before the removal CSN is stored in the source
    parts.  After the restart the merge leaves the transaction log before the source parts are loaded,
    so their removal looks rolled back.  It must be taken from the merged part.
    Red if the server terminates while it loads the source parts.
    """
    node.query("DROP TABLE IF EXISTS mt7 SYNC")
    node.query(
        "CREATE TABLE mt7 (n int) ENGINE=MergeTree ORDER BY n"
        " SETTINGS merge_selector_algorithm = 'Manual'"
    )

    def insert(n):
        tx(n, "BEGIN TRANSACTION")
        tx(n, f"INSERT INTO mt7 VALUES({n})")
        tx(n, "COMMIT")

    insert(1)
    insert(2)

    log_entries = "FROM system.zookeeper WHERE path = '/clickhouse/txn/log' AND name"
    last_entry = node.query(f"SELECT max(name) {log_entries} LIKE 'csn-%'").strip()
    pause = "merge_tree_load_outdated_parts_pause"
    config = "/etc/clickhouse-server/config.d/pause_outdated_parts.xml"
    node.replace_config(
        config,
        f"<clickhouse><fail_points_active><{pause}>1</{pause}></fail_points_active></clickhouse>",
    )
    try:
        # The commit lands in Keeper, and nothing stores its CSN in the parts.
        node.query("SYSTEM ENABLE FAILPOINT transaction_hold_unknown_state")
        node.query("SYSTEM ENABLE FAILPOINT transaction_force_unknown_state_after_commit")
        node.query("SYSTEM SCHEDULE MERGE mt7 PARTS 'all_1_1_0', 'all_2_2_0'")
        assert_eq_with_retry(node, f"SELECT count() {log_entries} > '{last_entry}'", "1")
    finally:
        # The kill also clears the two failpoints.
        node.restart_clickhouse(kill=True)
        node.exec_in_container(["rm", config])

    parts = "FROM system.parts WHERE database = 'default' AND table = 'mt7'"
    # The source parts are not loaded yet.
    merged_part, merge_csn = node.query(f"SELECT name, creation_csn {parts}").split()
    assert merged_part == "all_1_2_1"

    # A later commit lets the log be truncated past the merge.
    insert(3)
    assert_eq_with_retry(
        node, f"SELECT count() {log_entries} = 'csn-{int(merge_csn):010}'", "0", retry_count=120, sleep_time=1
    )
    node.query(f"SYSTEM DISABLE FAILPOINT {pause}")

    for restart in (False, True):
        if restart:
            node.restart_clickhouse(kill=True)
        node.query("SYSTEM WAIT LOADING PARTS mt7")
        merge_tid = f"(SELECT creation_tid {parts} AND name = 'all_1_2_1')"
        assert (
            node.query(f"SELECT name, removal_tid = {merge_tid}, removal_csn {parts} AND NOT active ORDER BY name")
            == f"all_1_1_0\t1\t{merge_csn}\nall_2_2_0\t1\t{merge_csn}\n"
        )
        assert node.query("SELECT n FROM mt7 ORDER BY n") == "1\n2\n3\n"

    node.query("DROP TABLE mt7 SYNC")


def test_mutate_transaction_involved_parts(start_cluster):
    node.query("DROP TABLE IF EXISTS mt3 SYNC")
    node.query("CREATE TABLE mt3 (n int, m int) ENGINE=MergeTree ORDER BY n")
    tx(0, "BEGIN TRANSACTION")
    tx(0, "INSERT INTO mt3 VALUES(1, 1)")
    tx(0, "COMMIT")

    tx(1, "BEGIN TRANSACTION")
    tx(1, "INSERT INTO mt3 VALUES(2, 2)")
    tx(1, "COMMIT")

    tx(2, "BEGIN TRANSACTION")
    tx(2, "INSERT INTO mt3 VALUES(3, 3)")
    tx(2, "COMMIT")

    # When mutating table without a transaction, after restarting, the instance should load the outdated parts successfully
    # Refer: https://github.com/ClickHouse/ClickHouse/pull/81734
    node.query("ALTER TABLE mt3 UPDATE m = 10 WHERE 1")
    node.restart_clickhouse()

    node.query("DROP TABLE IF EXISTS mt3 SYNC")


def test_removal_csn_valid_after_commit(start_cluster):
    """
    Test that committing a transaction that removes parts does not cause
    spurious CORRUPTED_DATA from hasValidMetadata when the in-memory
    removal_csn is set before the on-disk file is updated.

    This test exercises the code path fixed in:
      "Fix false CORRUPTED_DATA in hasValidMetadata for removal_csn"
    The fix added a `persisted_info.removal_csn != Tx::UnknownCSN` guard
    mirroring the same guard that already existed for creation_csn.
    """
    node.query("DROP TABLE IF EXISTS mt_removal_csn SYNC")
    node.query(
        "CREATE TABLE mt_removal_csn (n int) ENGINE=MergeTree ORDER BY n"
        " SETTINGS old_parts_lifetime=3600"
    )
    node.query("SYSTEM STOP MERGES mt_removal_csn")
    node.query("INSERT INTO mt_removal_csn VALUES (1)")
    node.query("INSERT INTO mt_removal_csn VALUES (2)")
    node.query("INSERT INTO mt_removal_csn VALUES (3)")

    # Commit multiple transactional removals in quick succession.
    # Each commit triggers afterCommit() → setAndStoreRemovalCSN(), which first
    # updates the in-memory removal_csn before writing to disk.  The debug
    # assertion assertHasValidVersionMetadata() (called from remove() in the
    # cleanup thread) must not see this transient state as corruption.
    for _ in range(5):
        tx(0, "BEGIN TRANSACTION")
        tx(0, "ALTER TABLE mt_removal_csn DROP PARTITION ID 'all'")
        tx(0, "COMMIT")
        node.query("SYSTEM START MERGES mt_removal_csn")
        # Give the cleanup thread a chance to run and call remove()
        node.query("SYSTEM WAIT LOADING PARTS mt_removal_csn")
        node.query("SYSTEM STOP MERGES mt_removal_csn")
        node.query("INSERT INTO mt_removal_csn VALUES (1)")
        node.query("INSERT INTO mt_removal_csn VALUES (2)")
        node.query("INSERT INTO mt_removal_csn VALUES (3)")

    # After all the churning, the table must be healthy and queryable
    count = node.query("SELECT count() FROM mt_removal_csn").strip()
    assert count == "3", f"Expected 3 rows, got {count}"

    node.query("DROP TABLE IF EXISTS mt_removal_csn SYNC")


def test_removal_metadata_persisted_after_restart(start_cluster):
    """
    Test that removal_tid and removal_csn are correctly persisted to disk
    and survive a server restart.

    The VersionMetadataOnDisk implementation writes metadata to txn_version.txt.
    After a commit that removes a part, the on-disk file must contain the
    removal_tid and removal_csn, so that after restart system.parts reflects
    the correct values without re-reading the transaction log.
    """
    node.query("DROP TABLE IF EXISTS mt_persist SYNC")
    node.query(
        "CREATE TABLE mt_persist (n int) ENGINE=MergeTree ORDER BY n"
        " SETTINGS old_parts_lifetime=3600"
    )
    # Non-transactional insert creates a part with NonTransactionalTID
    node.query("INSERT INTO mt_persist VALUES (1)")

    # Commit a transactional removal so removal_tid/csn are written to disk
    tx(0, "BEGIN TRANSACTION")
    tid_remove = tx(0, "SELECT transactionID()").strip()
    tx(0, "ALTER TABLE mt_persist DROP PARTITION ID 'all'")
    tx(0, "COMMIT")

    node.query("SYSTEM FLUSH LOGS")
    csn_remove = node.query(
        f"SELECT csn FROM system.transactions_info_log"
        f" WHERE type='Commit' AND tid={tid_remove}"
    ).strip()
    assert csn_remove, f"Could not find commit CSN for tid {tid_remove}"

    # Verify removal metadata before restart
    removal_info = node.query(
        "SELECT removal_csn > 1, removal_tid != (0,0,'00000000-0000-0000-0000-000000000000',0)"
        " FROM system.parts"
        " WHERE database='default' AND table='mt_persist'"
        "   AND removal_csn > 1"
    ).strip()
    assert removal_info == "1\t1", f"Unexpected removal metadata before restart: {removal_info}"

    node.restart_clickhouse()
    node.query("SYSTEM WAIT LOADING PARTS mt_persist")

    # After restart, the removed part must still show the correct removal metadata
    removal_info_after = node.query(
        "SELECT removal_csn > 1, removal_tid != (0,0,'00000000-0000-0000-0000-000000000000',0)"
        " FROM system.parts"
        " WHERE database='default' AND table='mt_persist'"
        "   AND removal_csn > 1"
    ).strip()
    assert removal_info_after == "1\t1", (
        f"Unexpected removal metadata after restart: {removal_info_after}"
    )

    node.query("DROP TABLE IF EXISTS mt_persist SYNC")


def test_rollback_clears_removal_tid(start_cluster):
    """
    Test that rolling back a transaction that attempted to remove a part
    correctly clears the removal_tid so a subsequent transaction can remove
    the same part without a SERIALIZATION_ERROR.

    This exercises the path in MergeTreeTransaction::rollback() that calls
    setAndStoreRemovalTID(Tx::EmptyTID) for each part in removing_parts.
    """
    node.query("DROP TABLE IF EXISTS mt_rollback_removal SYNC")
    node.query(
        "CREATE TABLE mt_rollback_removal (n int) ENGINE=MergeTree ORDER BY n"
        " SETTINGS old_parts_lifetime=3600"
    )
    node.query("SYSTEM STOP MERGES mt_rollback_removal")
    node.query("INSERT INTO mt_rollback_removal VALUES (1)")

    # Transaction 1: lock the part for removal, then roll back
    tx(1, "BEGIN TRANSACTION")
    tx(1, "ALTER TABLE mt_rollback_removal DROP PARTITION ID 'all'")
    tx(1, "ROLLBACK")

    # After rollback the part must be active again with empty removal metadata
    info = node.query(
        "SELECT active,"
        "       removal_tid = (0,0,'00000000-0000-0000-0000-000000000000',0),"
        "       removal_csn = 0"
        " FROM system.parts"
        " WHERE database='default' AND table='mt_rollback_removal'"
        "   AND active"
    ).strip()
    assert info == "1\t1\t1", f"Unexpected part state after rollback: {info}"

    # Transaction 2: must be able to remove the same part without SERIALIZATION_ERROR
    tx(2, "BEGIN TRANSACTION")
    tx(2, "ALTER TABLE mt_rollback_removal DROP PARTITION ID 'all'")
    tx(2, "COMMIT")

    active_count = node.query(
        "SELECT count() FROM system.parts"
        " WHERE database='default' AND table='mt_rollback_removal' AND active"
    ).strip()
    assert active_count == "0", f"Expected 0 active parts after removal, got {active_count}"

    node.query("DROP TABLE IF EXISTS mt_rollback_removal SYNC")


def test_concurrent_independent_transactions(start_cluster):
    """
    Test that two concurrent independent transactions inserting into separate
    tables both succeed without any SERIALIZATION_ERROR.

    This verifies that the refactored VersionMetadata class correctly handles
    independent concurrent operations with no false conflicts.
    """
    node.query("DROP TABLE IF EXISTS mt_ind_a SYNC")
    node.query("DROP TABLE IF EXISTS mt_ind_b SYNC")
    node.query("CREATE TABLE mt_ind_a (n int) ENGINE=MergeTree ORDER BY n")
    node.query("CREATE TABLE mt_ind_b (n int) ENGINE=MergeTree ORDER BY n")
    node.query("SYSTEM STOP MERGES mt_ind_a")
    node.query("SYSTEM STOP MERGES mt_ind_b")

    # Two transactions operate on separate tables — no conflicts expected
    tx(1, "BEGIN TRANSACTION")
    tx(2, "BEGIN TRANSACTION")

    tx(1, "INSERT INTO mt_ind_a VALUES (1)")
    tx(2, "INSERT INTO mt_ind_b VALUES (2)")

    tx(1, "COMMIT")
    tx(2, "COMMIT")

    count_a = node.query("SELECT count() FROM mt_ind_a").strip()
    count_b = node.query("SELECT count() FROM mt_ind_b").strip()
    assert count_a == "1", f"Expected 1 row in mt_ind_a, got {count_a}"
    assert count_b == "1", f"Expected 1 row in mt_ind_b, got {count_b}"

    node.query("DROP TABLE IF EXISTS mt_ind_a SYNC")
    node.query("DROP TABLE IF EXISTS mt_ind_b SYNC")


def test_non_txn_merge_metadata(start_cluster):
    """
    Test that a non-transactional OPTIMIZE TABLE FINAL produces correct
    metadata on the replaced (source) parts and on the merged result.

    Non-transactional inserts leave transactions_enabled=false for the table,
    so OPTIMIZE TABLE without a transaction is allowed.  Once transactions_enabled
    becomes true (after any transactional write), OPTIMIZE without a transaction
    is rejected to protect isolation — so this test intentionally uses only
    non-transactional inserts.

    The merged source parts must get:
      - removal_tid = NonTransactionalTID = (1,1,'00000000-0000-0000-0000-000000000000',0)
      - removal_csn = NonTransactionalCSN = 1

    The merged result must have:
      - creation_tid = NonTransactionalTID
      - creation_csn = NonTransactionalCSN = 1
    """
    node.query("DROP TABLE IF EXISTS mt_merge_txn SYNC")
    node.query(
        "CREATE TABLE mt_merge_txn (n int) ENGINE=MergeTree ORDER BY n"
        " SETTINGS old_parts_lifetime=3600"
    )
    node.query("SYSTEM STOP MERGES mt_merge_txn")

    # Insert rows non-transactionally so transactions_enabled stays false;
    # this is required for a non-transactional OPTIMIZE to be accepted.
    node.query("INSERT INTO mt_merge_txn VALUES (1)")
    node.query("INSERT INTO mt_merge_txn VALUES (2)")

    # Non-transactional merge — re-enable merges first so OPTIMIZE can run
    node.query("SYSTEM START MERGES mt_merge_txn")
    node.query(
        "OPTIMIZE TABLE mt_merge_txn FINAL SETTINGS optimize_throw_if_noop=1"
    )

    # Source parts must have non-transactional removal metadata
    source_removal = node.query(
        "SELECT count()"
        " FROM system.parts"
        " WHERE database='default' AND table='mt_merge_txn'"
        "   AND active=0"
        "   AND removal_tid = (1,1,'00000000-0000-0000-0000-000000000000',0)"
        "   AND removal_csn = 1"
    ).strip()
    assert source_removal == "2", (
        f"Expected 2 source parts with NonTransactional removal metadata, got {source_removal}"
    )

    # Merged result must have non-transactional creation metadata
    merged_creation = node.query(
        "SELECT count()"
        " FROM system.parts"
        " WHERE database='default' AND table='mt_merge_txn'"
        "   AND active=1"
        "   AND creation_tid = (1,1,'00000000-0000-0000-0000-000000000000',0)"
        "   AND creation_csn = 1"
    ).strip()
    assert merged_creation == "1", (
        f"Expected 1 merged part with NonTransactional creation metadata, got {merged_creation}"
    )

    # Server must survive restart with this mixed metadata state
    node.restart_clickhouse()
    node.query("SYSTEM WAIT LOADING PARTS mt_merge_txn")

    row_count = node.query("SELECT count() FROM mt_merge_txn").strip()
    assert row_count == "2", f"Expected 2 rows after restart, got {row_count}"

    node.query("DROP TABLE IF EXISTS mt_merge_txn SYNC")


def test_removal_csn_concurrent_rollback_stress(start_cluster):
    """
    Stress test for the race condition fixed in:
      "Fix race condition in MergeTreeTransaction::removeOldPart"

    Before the fix, setAndStoreRemovalTID was called after releasing the mutex,
    creating a window where rollback could overwrite removal_tid on disk and
    the original thread would write it back, leaving an invalid post-rollback state.

    After the fix, setAndStoreRemovalTID runs inside the mutex, making the
    lock acquisition and disk persist atomic with respect to rollback.

    We stress-test this by running many iterations of:
      1. Insert a part
      2. Begin transaction and mark part for removal
      3. Immediately rollback
      4. Verify the part is restored with clean removal metadata
    Then verify the table is consistent throughout.
    """
    node.query("DROP TABLE IF EXISTS mt_race_stress SYNC")
    node.query(
        "CREATE TABLE mt_race_stress (n int) ENGINE=MergeTree ORDER BY n"
        " SETTINGS old_parts_lifetime=3600"
    )
    node.query("SYSTEM STOP MERGES mt_race_stress")

    for i in range(20):
        node.query(f"INSERT INTO mt_race_stress VALUES ({i})")

        tx(0, "BEGIN TRANSACTION")
        tx(0, "ALTER TABLE mt_race_stress DROP PARTITION ID 'all'")
        tx(0, "ROLLBACK")

        # After rollback, all parts must be active with empty removal metadata
        bad_parts = node.query(
            "SELECT count()"
            " FROM system.parts"
            " WHERE database='default' AND table='mt_race_stress'"
            "   AND active=1"
            "   AND (removal_tid != (0,0,'00000000-0000-0000-0000-000000000000',0)"
            "        OR removal_csn != 0)"
        ).strip()
        assert bad_parts == "0", (
            f"Iteration {i}: found active parts with stale removal metadata: {bad_parts}"
        )

    node.query("DROP TABLE IF EXISTS mt_race_stress SYNC")


def test_restart_forgets_deduplication_of_unfinished_insert(start_cluster):
    """
    An INSERT whose transaction is unresolved at a hard kill loads rolled back on restart;
    a retry of its deduplication token must insert its rows, and a replay of the retry must not.
    """
    node.query("DROP TABLE IF EXISTS mt_restart_dedup SYNC")
    node.query(
        "CREATE TABLE mt_restart_dedup (n Int64) ENGINE=MergeTree ORDER BY n"
        " SETTINGS non_replicated_deduplication_window=100"
    )

    insert_a = "INSERT INTO mt_restart_dedup SETTINGS insert_deduplication_token='A' VALUES (1)"

    tx(10, "BEGIN TRANSACTION")
    tx(10, insert_a)

    node.restart_clickhouse(kill=True)
    node.query("SYSTEM WAIT LOADING PARTS mt_restart_dedup")

    # The uncommitted part is loaded as an outdated rolled back part.
    assert (
        node.query(
            "SELECT name, active, creation_csn FROM system.parts"
            " WHERE database='default' AND table='mt_restart_dedup'"
        )
        == "all_1_1_0\t0\t18446744073709551615\n"
    )

    # Red if the retry is deduplicated against the rolled back part (count 0).
    node.query(insert_a)
    assert node.query("SELECT count() FROM mt_restart_dedup") == "1\n"

    # Red if a replay of the retried token inserts its rows again (count 2).
    node.query(insert_a)
    assert node.query("SELECT count() FROM mt_restart_dedup") == "1\n"

    node.query("DROP TABLE mt_restart_dedup SYNC")


def test_unique_key_recovers_csn_that_was_not_stored(start_cluster):
    """
    A UNIQUE KEY write lets the next one in once its csn is in memory, before it is in the part's `txn_version.txt`. The
    server is killed while two INSERTs of the same key are both committed and neither has stored its csn: the restart
    takes the csns from the transaction log, so that both writes are kept, and key 1 has the value of the second.
    """
    before_commit = "unique_key_insert_pause_before_commit"
    during_store = "version_metadata_store_pause_before_rename"
    settings = {"enable_unique_key": 1, "async_insert": 0}
    second_query_id = f"uk_csn_second_{uuid.uuid4().hex}"
    parts = (
        "SELECT name, creation_csn FROM system.parts"
        " WHERE database = 'default' AND table = 'uk_csn' AND active AND creation_csn > 1 ORDER BY name"
    )

    node.query("DROP TABLE IF EXISTS uk_csn SYNC")
    node.query(
        # No background merges, before the restart and after it
        "CREATE TABLE uk_csn (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k UNIQUE KEY (k)"
        " SETTINGS merge_selector_algorithm = 'Manual'",
        settings=settings,
    )

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {before_commit}")
        first = pool.submit(
            node.query_and_get_answer_with_error, "INSERT INTO uk_csn VALUES (1, 10), (2, 20)", settings=settings
        )
        node.query(f"SYSTEM WAIT FAILPOINT {before_commit} PAUSE", timeout=60)

        # The second INSERT waits for the partition with its part written, so its next store is the one of its csn.
        second = pool.submit(
            node.query_and_get_answer_with_error,
            "INSERT INTO uk_csn VALUES (1, 11)",
            settings=settings,
            query_id=second_query_id,
        )
        node.wait_for_log_line(f"{second_query_id}.*waiting for the partition guard")

        node.query(f"SYSTEM ENABLE FAILPOINT {during_store}")
        node.query(f"SYSTEM DISABLE FAILPOINT {before_commit}")
        assert_eq_with_retry(node, f"SELECT count() FROM ({parts})", "2", retry_count=60, sleep_time=0.5)
        committed = node.query(parts)
        assert not first.done() and not second.done(), "an INSERT was answered before its csn was stored"

        paths = node.query(
            "SELECT path FROM system.parts WHERE database = 'default' AND table = 'uk_csn' AND active"
        ).split()
        for path in paths:
            stored = node.exec_in_container(["cat", f"{path}txn_version.txt"])
            assert "creation_csn: 0\n" in stored, f"the csn is already stored: {stored}"

        node.restart_clickhouse(kill=True)
    finally:
        # Both failpoints are gone after the restart; before it, disabling them lets the INSERTs end.
        node.query_and_get_answer_with_error(f"SYSTEM DISABLE FAILPOINT {before_commit}")
        node.query_and_get_answer_with_error(f"SYSTEM DISABLE FAILPOINT {during_store}")
        pool.shutdown(wait=True, cancel_futures=True)

    assert node.query(parts) == committed
    assert node.query("SELECT k, v FROM uk_csn ORDER BY k") == "1\t11\n2\t20\n"

    node.query("INSERT INTO uk_csn VALUES (1, 12)", settings=settings)
    assert node.query("SELECT k, v FROM uk_csn ORDER BY k") == "1\t12\n2\t20\n"

    # An INSERT that was answered has stored its csn.
    path, csn = node.query(
        "SELECT path, creation_csn FROM system.parts"
        " WHERE database = 'default' AND table = 'uk_csn' AND active ORDER BY creation_csn DESC LIMIT 1"
    ).split()
    assert f"creation_csn: {csn}\n" in node.exec_in_container(["cat", f"{path}txn_version.txt"])

    node.query("DROP TABLE uk_csn SYNC")
