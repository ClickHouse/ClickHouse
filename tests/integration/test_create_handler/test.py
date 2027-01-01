import os
import threading
import uuid

import pytest

from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)

# Local-storage nodes in a cluster (with Keeper for the distributed DDL queue).
# Used for local persistence, config-handler priority, PROTOCOL scoping and ON CLUSTER.
# All four nodes share the `backups` disk, as the hosts of `BACKUP ... ON CLUSTER` have to.
local1 = cluster.add_instance(
    "local1",
    main_configs=["configs/config.d/handlers_local.xml", "configs/config.d/backups_disk.xml"],
    user_configs=["configs/users.d/users.xml"],
    external_dirs=["/backups/"],
    with_zookeeper=True,
    stay_alive=True,
)
local2 = cluster.add_instance(
    "local2",
    main_configs=["configs/config.d/handlers_local.xml", "configs/config.d/backups_disk.xml"],
    user_configs=["configs/users.d/users.xml"],
    external_dirs=["/backups/"],
    with_zookeeper=True,
    stay_alive=True,
)

# Keeper-storage nodes, used to verify that handlers are replicated automatically.
replica1 = cluster.add_instance(
    "replica1",
    main_configs=["configs/config.d/handlers_keeper.xml", "configs/config.d/backups_disk.xml"],
    user_configs=["configs/users.d/users.xml"],
    external_dirs=["/backups/"],
    with_zookeeper=True,
    stay_alive=True,
)
replica2 = cluster.add_instance(
    "replica2",
    main_configs=["configs/config.d/handlers_keeper.xml", "configs/config.d/backups_disk.xml"],
    user_configs=["configs/users.d/users.xml"],
    external_dirs=["/backups/"],
    with_zookeeper=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def http_get(node, path, port=8123):
    """GET a URL path from a node, returning the response body (stripped)."""
    res = node.exec_in_container(
        ["bash", "-c", f"curl -s http://127.0.0.1:{port}/{path}"], user="root"
    )
    return res.strip()


def test_local_storage_persists_across_restart(started_cluster):
    local1.query("DROP HANDLER IF EXISTS persist_h")
    local1.query("CREATE HANDLER persist_h URL '/persist' AS SELECT 'persisted' FORMAT TSV")

    assert local1.query("SELECT url FROM system.handlers WHERE name = 'persist_h'").strip() == "/persist"
    assert http_get(local1, "persist") == "persisted"

    local1.restart_clickhouse()

    # The handler survives the restart (loaded from local storage) and is still invokable.
    assert local1.query("SELECT count() FROM system.handlers WHERE name = 'persist_h'").strip() == "1"
    assert http_get(local1, "persist") == "persisted"

    local1.query("DROP HANDLER persist_h")


def test_config_handler_has_priority_over_sql_handler(started_cluster):
    # A SQL-defined handler on the same URL as a configuration-defined handler must be shadowed.
    local1.query("DROP HANDLER IF EXISTS prio_h")
    local1.query("CREATE HANDLER prio_h URL '/config_priority' AS SELECT 'from_sql' FORMAT TSV")

    assert http_get(local1, "config_priority") == "from_config"

    local1.query("DROP HANDLER prio_h")


def test_protocol_scoping(started_cluster):
    local1.query("DROP HANDLER IF EXISTS proto_h")
    local1.query("DROP HANDLER IF EXISTS noproto_h")

    # Active only for the composable protocol named `myproto` (port 8124).
    local1.query("CREATE HANDLER proto_h PROTOCOL myproto URL '/proto_only' AS SELECT 'proto' FORMAT TSV")
    # Active for all http/https protocols (no PROTOCOL clause).
    local1.query("CREATE HANDLER noproto_h URL '/any_proto' AS SELECT 'any' FORMAT TSV")

    # The protocol-scoped handler is served on its protocol's port (8124) ...
    assert http_get(local1, "proto_only", port=8124) == "proto"
    # ... but not on the default http port (8123): no handler matches, so it is a 404 page.
    assert "proto" != http_get(local1, "proto_only", port=8123)

    # The protocol-less handler is served on both ports.
    assert http_get(local1, "any_proto", port=8123) == "any"
    assert http_get(local1, "any_proto", port=8124) == "any"

    # A typo of the protocol-scoped URL is suggested on its own protocol's port.
    assert "Maybe you meant /proto_only" in http_get(local1, "proto_onl", port=8124)

    local1.query("DROP HANDLER proto_h")
    local1.query("DROP HANDLER noproto_h")


def test_on_cluster(started_cluster):
    for n in (local1, local2):
        n.query("DROP HANDLER IF EXISTS cluster_h")

    local1.query(
        "CREATE HANDLER cluster_h ON CLUSTER lc URL '/cluster' AS SELECT 'clustered' FORMAT TSV"
    )

    # The handler is created on every node of the cluster's local storage and invokable on each.
    for n in (local1, local2):
        assert n.query("SELECT count() FROM system.handlers WHERE name = 'cluster_h'").strip() == "1"
        assert http_get(n, "cluster") == "clustered"

    local1.query("DROP HANDLER cluster_h ON CLUSTER lc")

    for n in (local1, local2):
        assert n.query("SELECT count() FROM system.handlers WHERE name = 'cluster_h'").strip() == "0"


def test_keeper_storage_replication(started_cluster):
    replica1.query("DROP HANDLER IF EXISTS repl_h")

    replica1.query("CREATE HANDLER repl_h URL '/replicated' AS SELECT 'replicated' FORMAT TSV")

    # The handler appears on the other node via the Keeper-backed storage and is invokable there.
    replica2.query_with_retry(
        "SELECT count() FROM system.handlers WHERE name = 'repl_h'",
        check_callback=lambda res: res.strip() == "1",
        retry_count=30,
        sleep_time=1,
    )
    assert http_get(replica2, "replicated") == "replicated"

    # ALTER only changes the handler's data (not the set of handlers); it must still propagate
    # to the other replica via the Keeper-backed storage.
    replica1.query("ALTER HANDLER repl_h AS SELECT 'altered' FORMAT TSV")
    replica2.query_with_retry(
        "SELECT query FROM system.handlers WHERE name = 'repl_h'",
        check_callback=lambda res: res.strip() == "SELECT 'altered' FORMAT TSV",
        retry_count=30,
        sleep_time=1,
    )
    assert http_get(replica2, "replicated") == "altered"

    replica1.query("DROP HANDLER repl_h")

    # The drop is replicated too.
    replica2.query_with_retry(
        "SELECT count() FROM system.handlers WHERE name = 'repl_h'",
        check_callback=lambda res: res.strip() == "0",
        retry_count=30,
        sleep_time=1,
    )


def test_ignore_on_cluster_for_replicated_storage(started_cluster):
    # With Keeper-backed storage handlers are synchronized automatically, so an ON CLUSTER clause is
    # redundant: fanning it out makes the second host fail with HANDLER_ALREADY_EXISTS. The
    # `ignore_on_cluster_for_replicated_handler_queries` setting makes ON CLUSTER a no-op, so the
    # handler is created once locally and replicated to the other node via Keeper.
    for n in (replica1, replica2):
        n.query("DROP HANDLER IF EXISTS on_cluster_repl_h")

    settings = {"ignore_on_cluster_for_replicated_handler_queries": 1}

    replica1.query(
        "CREATE HANDLER on_cluster_repl_h ON CLUSTER rc URL '/on_cluster_repl' AS SELECT 'ok' FORMAT TSV",
        settings=settings,
    )

    # Created exactly once on the initiator and replicated to the other node (not double-created).
    for n in (replica1, replica2):
        n.query_with_retry(
            "SELECT count() FROM system.handlers WHERE name = 'on_cluster_repl_h'",
            check_callback=lambda res: res.strip() == "1",
            retry_count=30,
            sleep_time=1,
        )
        assert http_get(n, "on_cluster_repl") == "ok"

    # ALTER and DROP with ON CLUSTER are ignored the same way.
    replica1.query(
        "ALTER HANDLER on_cluster_repl_h ON CLUSTER rc AS SELECT 'ok2' FORMAT TSV",
        settings=settings,
    )
    replica2.query_with_retry(
        "SELECT query FROM system.handlers WHERE name = 'on_cluster_repl_h'",
        check_callback=lambda res: res.strip() == "SELECT 'ok2' FORMAT TSV",
        retry_count=30,
        sleep_time=1,
    )

    replica1.query(
        "DROP HANDLER on_cluster_repl_h ON CLUSTER rc",
        settings=settings,
    )
    for n in (replica1, replica2):
        n.query_with_retry(
            "SELECT count() FROM system.handlers WHERE name = 'on_cluster_repl_h'",
            check_callback=lambda res: res.strip() == "0",
            retry_count=30,
            sleep_time=1,
        )


def test_concurrent_overlapping_create_is_serialized(started_cluster):
    # Two replicas concurrently create handlers with *different* names but *overlapping* URLs (the same
    # exact URL, default GET, no protocol). The exact/prefix ambiguity guarantee must hold across replicas:
    # the two overlapping handlers must never both end up committed. With Keeper-backed storage the
    # ambiguity check is serialized with the write via optimistic concurrency on the root version, so
    # exactly one create wins and the other is rejected with AMBIGUOUS_HANDLER.
    def cleanup():
        for n in (replica1, replica2):
            n.query("DROP HANDLER IF EXISTS race_a")
            n.query("DROP HANDLER IF EXISTS race_b")
        # Wait for the drops to converge on both replicas before the next round.
        for n in (replica1, replica2):
            n.query_with_retry(
                "SELECT count() FROM system.handlers WHERE url = '/race'",
                check_callback=lambda res: res.strip() == "0",
                retry_count=30,
                sleep_time=0.5,
            )

    cleanup()

    for _ in range(15):
        errors = []
        errors_lock = threading.Lock()

        def create(node, name):
            try:
                node.query(f"CREATE HANDLER {name} URL '/race' AS SELECT 1")
            except Exception as e:  # noqa: BLE001
                with errors_lock:
                    errors.append(str(e))

        t1 = threading.Thread(target=create, args=(replica1, "race_a"))
        t2 = threading.Thread(target=create, args=(replica2, "race_b"))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        # Exactly one create succeeded; the loser was rejected as ambiguous (never a silent double-commit).
        assert len(errors) == 1, f"expected exactly one failure, got: {errors}"
        assert "AMBIGUOUS_HANDLER" in errors[0], errors[0]

        # After convergence both replicas agree that exactly one handler matches the contested URL.
        for n in (replica1, replica2):
            n.query_with_retry(
                "SELECT count() FROM system.handlers WHERE url = '/race'",
                check_callback=lambda res: res.strip() == "1",
                retry_count=30,
                sleep_time=0.5,
            )

        cleanup()


def test_drop_resolves_against_persistent_state(started_cluster):
    # On Keeper-backed storage the existence of a handler for a DROP must be resolved against the persistent
    # store, not the local in-memory snapshot (which may be stale on a replica that has not yet reloaded a
    # handler created elsewhere). A plain DROP of a handler that exists nowhere is an error; IF EXISTS is a
    # no-op; and a DROP issued on the replica that did not create the handler still succeeds.
    for n in (replica1, replica2):
        n.query("DROP HANDLER IF EXISTS drop_persist_h")
        n.query_with_retry(
            "SELECT count() FROM system.handlers WHERE name = 'drop_persist_h'",
            check_callback=lambda res: res.strip() == "0",
            retry_count=30,
            sleep_time=0.5,
        )

    # Plain DROP of a handler that exists in neither the cache nor Keeper is an error.
    assert "HANDLER_DOESNT_EXIST" in replica2.query_and_get_error(
        "DROP HANDLER drop_persist_h"
    )
    # IF EXISTS of a missing handler is a silent no-op.
    replica2.query("DROP HANDLER IF EXISTS drop_persist_h")

    # Create on one replica, wait for it to converge on the other, then drop it from the replica that did
    # not create it: the drop is resolved against the persistent store, where the handler exists.
    replica1.query(
        "CREATE HANDLER drop_persist_h URL '/drop_persist' AS SELECT 1 FORMAT TSV"
    )
    replica2.query_with_retry(
        "SELECT count() FROM system.handlers WHERE name = 'drop_persist_h'",
        check_callback=lambda res: res.strip() == "1",
        retry_count=30,
        sleep_time=0.5,
    )
    replica2.query("DROP HANDLER drop_persist_h")

    # The drop is replicated back to the creator.
    for n in (replica1, replica2):
        n.query_with_retry(
            "SELECT count() FROM system.handlers WHERE name = 'drop_persist_h'",
            check_callback=lambda res: res.strip() == "0",
            retry_count=30,
            sleep_time=0.5,
        )


def test_reload_never_installs_mixed_handler_snapshot(started_cluster):
    # A reloading replica must install the handler set as it existed at one Keeper root version, never a
    # mixed old/new map assembled from a stale child list plus freshly-read children. Two successive
    # `ALTER HANDLER` commits that *move a URL from one handler to another* are the case that exposes it:
    # starting from `{swap_a=/swap_a, swap_b=/swap_b}`, committing `swap_a -> /swap_c` and then
    # `swap_b -> /swap_a`, a reader that listed before the first commit and read `swap_a` before it but
    # `swap_b` after the second would build `{swap_a=/swap_a, swap_b=/swap_a}` - two handlers on one URL,
    # a state that never existed in Keeper - and route `/swap_a` to the handler Keeper already moved away.
    for n in (replica1, replica2):
        n.query("DROP HANDLER IF EXISTS swap_a")
        n.query("DROP HANDLER IF EXISTS swap_b")

    replica1.query("CREATE HANDLER swap_a URL '/swap_a' AS SELECT 'A' FORMAT TSV")
    replica1.query("CREATE HANDLER swap_b URL '/swap_b' AS SELECT 'B' FORMAT TSV")
    for n in (replica1, replica2):
        n.query_with_retry(
            "SELECT uniqExact(url) FROM system.handlers WHERE name IN ('swap_a', 'swap_b')",
            check_callback=lambda res: res.strip() == "2",
            retry_count=30,
            sleep_time=0.5,
        )

    stop = threading.Event()
    torn = []
    torn_lock = threading.Lock()

    def observe():
        # `system.handlers` reports the replica's in-memory snapshot, so a torn install is visible here.
        # In every committed Keeper state the two handlers sit on two distinct URLs.
        while not stop.is_set():
            urls = replica2.query(
                "SELECT url FROM system.handlers WHERE name IN ('swap_a', 'swap_b') ORDER BY name"
            ).split()
            if len(urls) == 2 and urls[0] == urls[1]:
                with torn_lock:
                    torn.append(urls)

    observer = threading.Thread(target=observe)
    observer.start()
    try:
        for _ in range(10):
            # Free `/swap_a`, then hand it over to the other handler; then undo, so the next round starts
            # from the same state. Every step is a separate commit that bumps the Keeper root version.
            replica1.query("ALTER HANDLER swap_a URL '/swap_c'")
            replica1.query("ALTER HANDLER swap_b URL '/swap_a'")
            # After the hand-over the URL must serve the new owner's query on the observing replica.
            replica2.query_with_retry(
                "SELECT name FROM system.handlers WHERE url = '/swap_a'",
                check_callback=lambda res: res.strip() == "swap_b",
                retry_count=30,
                sleep_time=0.5,
            )
            assert http_get(replica2, "swap_a") == "B"

            replica1.query("ALTER HANDLER swap_b URL '/swap_b'")
            replica1.query("ALTER HANDLER swap_a URL '/swap_a'")
            replica2.query_with_retry(
                "SELECT name FROM system.handlers WHERE url = '/swap_a'",
                check_callback=lambda res: res.strip() == "swap_a",
                retry_count=30,
                sleep_time=0.5,
            )
            assert http_get(replica2, "swap_a") == "A"
    finally:
        stop.set()
        observer.join()

    assert not torn, f"observed handler sets that never existed in Keeper: {torn}"

    for n in (replica1, replica2):
        n.query("DROP HANDLER IF EXISTS swap_a")
        n.query("DROP HANDLER IF EXISTS swap_b")


def test_sql_security_definer_survives_restart(started_cluster):
    # The DEFINER / SQL SECURITY clause is stored with the handler, and after a restart the definer is registered
    # again when the handlers are loaded, so the definer cannot be dropped even before the first request.
    for node in (local1, replica1):
        node.query("DROP HANDLER IF EXISTS definer_h")
        node.query("DROP USER IF EXISTS definer_u, caller_u")
        node.query("DROP TABLE IF EXISTS definer_t SYNC")
        node.query("CREATE TABLE definer_t (x UInt8) ENGINE = MergeTree ORDER BY x")
        node.query("INSERT INTO definer_t VALUES (7)")
        node.query("CREATE USER definer_u, caller_u")
        node.query("GRANT SELECT ON default.definer_t TO definer_u")
        node.query(
            "CREATE HANDLER definer_h URL '/definer_h' DEFINER = definer_u SQL SECURITY DEFINER AS SELECT x FROM definer_t FORMAT TSV"
        )

        node.restart_clickhouse()

        assert "HAVE_DEPENDENT_OBJECTS" in node.query_and_get_error("DROP USER definer_u")
        create_query = node.query("SELECT create_query FROM system.handlers WHERE name = 'definer_h'")
        assert "DEFINER = definer_u SQL SECURITY DEFINER AS SELECT x FROM default.definer_t" in create_query, create_query
        # The query runs as the definer, the requesting user has no grants.
        response = node.exec_in_container(
            ["bash", "-c", "curl -s -u caller_u: http://127.0.0.1:8123/definer_h"], user="root"
        )
        assert response.strip() == "7", response

        node.query("DROP HANDLER definer_h")
        node.query("DROP USER definer_u, caller_u")
        node.query("DROP TABLE definer_t SYNC")


def test_keeper_storage_creator_access(started_cluster):
    # A handler whose query the creator cannot run is rejected before anything is written to Keeper.
    replica1.query("DROP USER IF EXISTS limited_u")
    replica1.query("DROP TABLE IF EXISTS limited_t SYNC")
    replica1.query("CREATE TABLE limited_t (x UInt8) ENGINE = MergeTree ORDER BY x")
    replica1.query("CREATE USER limited_u")
    replica1.query("GRANT CREATE HANDLER ON *.* TO limited_u")

    zk = started_cluster.get_kazoo_client("zoo1")
    children_before = sorted(zk.get_children("/clickhouse/handlers"))
    error = replica1.query_and_get_error(
        "CREATE HANDLER limited_h URL '/limited_h' AS SELECT * FROM default.limited_t", user="limited_u"
    )
    assert "ACCESS_DENIED" in error, error
    assert sorted(zk.get_children("/clickhouse/handlers")) == children_before

    replica1.query("DROP USER limited_u")
    replica1.query("DROP TABLE limited_t SYNC")


def test_keeper_storage_definer_of_handler_from_another_replica(started_cluster):
    # A handler created on another replica registers its definer on this one.
    for n in (replica1, replica2):
        n.query("DROP HANDLER IF EXISTS remote_definer_h")
        n.query("DROP USER IF EXISTS remote_definer_u")
        n.query("CREATE USER remote_definer_u")

    replica1.query(
        "CREATE HANDLER remote_definer_h URL '/remote_definer_h' DEFINER = remote_definer_u SQL SECURITY DEFINER AS SELECT 1 FORMAT TSV"
    )
    replica2.query_with_retry(
        "SELECT count() FROM system.handlers WHERE name = 'remote_definer_h'",
        check_callback=lambda res: res.strip() == "1",
        retry_count=30,
        sleep_time=0.5,
    )
    assert "HAVE_DEPENDENT_OBJECTS" in replica2.query_and_get_error("DROP USER remote_definer_u")

    replica1.query("DROP HANDLER remote_definer_h")
    for n in (replica1, replica2):
        n.query_with_retry(
            "SELECT count() FROM system.handlers WHERE name = 'remote_definer_h'",
            check_callback=lambda res: res.strip() == "0",
            retry_count=30,
            sleep_time=0.5,
        )
        n.query("DROP USER remote_definer_u")


def test_keeper_storage_backup_restore_on_cluster(started_cluster):
    # With Keeper storage the handlers are shared by the replicas: `BACKUP ... ON CLUSTER` writes the same handlers for
    # every replica, and `RESTORE ... ON CLUSTER` restores them through one replica, the other picks them up from Keeper.
    names = ("backup_h1", "backup_h2")
    backup_name = f"Disk('backups', 'handlers_{uuid.uuid4().hex}')"

    def drop_handlers():
        for name in names:
            replica2.query(f"DROP HANDLER IF EXISTS {name}")
        wait_for_handlers(0)

    def wait_for_handlers(expected_count):
        for node in (replica1, replica2):
            node.query_with_retry(
                "SELECT count() FROM system.handlers WHERE name IN ('backup_h1', 'backup_h2')",
                check_callback=lambda res: res.strip() == str(expected_count),
                retry_count=30,
                sleep_time=1,
            )

    def check_handlers_restored():
        wait_for_handlers(2)
        for node in (replica1, replica2):
            assert http_get(node, "backup_h1") == "one"
            assert http_get(node, "backup_h2") == "two"

    drop_handlers()
    replica1.query("CREATE HANDLER backup_h1 URL '/backup_h1' AS SELECT 'one' FORMAT TSV")
    replica2.query("CREATE HANDLER backup_h2 URL '/backup_h2' AS SELECT 'two' FORMAT TSV")

    replica1.query(f"BACKUP TABLE system.handlers ON CLUSTER rc TO {backup_name}")

    # The part of the backup of each replica holds both handlers, whichever replica has written them.
    for replica_num in (1, 2):
        drop_handlers()
        replica1.query(
            f"RESTORE TABLE system.handlers FROM {backup_name} SETTINGS replica_num_in_backup = {replica_num}"
        )
        check_handlers_restored()

    drop_handlers()
    replica2.query(f"RESTORE TABLE system.handlers ON CLUSTER rc FROM {backup_name}")
    check_handlers_restored()

    drop_handlers()


def test_restore_local_storage_backup_into_keeper_storage(started_cluster):
    # A backup taken ON CLUSTER from hosts with local storage holds the handlers of every host in the part of that host.
    # Restored ON CLUSTER into Keeper storage, which the hosts share, the handlers of all the parts are restored,
    # whichever replica restores them.
    names = ("xs_only1", "xs_only2", "xs_both", "xs_conflict")
    backup_name = f"Disk('backups', 'handlers_{uuid.uuid4().hex}')"
    conflict_backup_name = f"Disk('backups', 'handlers_{uuid.uuid4().hex}')"

    def drop_handlers(nodes):
        for node in nodes:
            for name in names:
                node.query(f"DROP HANDLER IF EXISTS {name}")

    def restored_handlers(node):
        return node.query(
            "SELECT name FROM system.handlers WHERE name LIKE 'xs\\_%' ORDER BY name"
        ).split()

    drop_handlers((local1, local2, replica1))
    try:
        local1.query("CREATE HANDLER xs_only1 URL '/xs_only1' AS SELECT 'one' FORMAT TSV")
        local2.query("CREATE HANDLER xs_only2 URL '/xs_only2' AS SELECT 'two' FORMAT TSV")
        local1.query("CREATE HANDLER xs_both ON CLUSTER lc URL '/xs_both' AS SELECT 'both' FORMAT TSV")
        local1.query(f"BACKUP TABLE system.handlers ON CLUSTER lc TO {backup_name}")

        replica1.query(f"RESTORE TABLE system.handlers ON CLUSTER rc FROM {backup_name}")
        for node in (replica1, replica2):
            node.query_with_retry(
                "SELECT count() FROM system.handlers WHERE name LIKE 'xs\\_%'",
                check_callback=lambda res: res.strip() == "3",
                retry_count=30,
                sleep_time=1,
            )
            assert restored_handlers(node) == ["xs_both", "xs_only1", "xs_only2"]
            assert http_get(node, "xs_only1") == "one"
            assert http_get(node, "xs_only2") == "two"
            assert http_get(node, "xs_both") == "both"

        # The same handler with different definitions on the two hosts cannot be restored into one storage.
        local1.query("CREATE HANDLER xs_conflict URL '/xs_conflict' AS SELECT 'first' FORMAT TSV")
        local2.query("CREATE HANDLER xs_conflict URL '/xs_conflict' AS SELECT 'second' FORMAT TSV")
        local1.query(f"BACKUP TABLE system.handlers ON CLUSTER lc TO {conflict_backup_name}")
        assert "different definitions of the handler `xs_conflict`" in replica1.query_and_get_error(
            f"RESTORE TABLE system.handlers ON CLUSTER rc FROM {conflict_backup_name}"
        )
        assert "xs_conflict" not in restored_handlers(replica1)
    finally:
        drop_handlers((local1, local2, replica1))
