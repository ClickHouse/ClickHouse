import os
import shlex
from pathlib import Path

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry


cluster = ClickHouseCluster(__file__)
old_nodes = tuple(
    cluster.add_instance(f"old{i}", with_zookeeper=True, stay_alive=True)
    for i in range(1, 4)
)
new_nodes = tuple(
    cluster.add_instance(f"new{i}", with_zookeeper=True, stay_alive=True)
    for i in range(1, 4)
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def table_path(node, table):
    return node.query(
        f"SELECT data_paths[1] FROM system.tables WHERE database = 'default' AND name = '{table}'"
    ).strip()


def active_parts(node, table):
    return node.query(
        "SELECT name FROM system.parts "
        f"WHERE database = 'default' AND table = '{table}' AND active ORDER BY name"
    ).splitlines()


def part_headers(node, zk_path, replica):
    return node.query(
        f"SELECT name, hex(value) FROM system.zookeeper WHERE path = '{zk_path}/replicas/{replica}/parts' ORDER BY name"
    )


def replica_state(node, zk_path, replica):
    return node.query(
        f"SELECT name, value FROM system.zookeeper WHERE path = '{zk_path}/replicas/{replica}' "
        "AND name IN ('is_lost', 'log_pointer') ORDER BY name"
    )


def keeper_counter(node, path, name):
    return node.query(
        f"SELECT cversion FROM system.zookeeper WHERE path = '{path}' AND name = '{name}'"
    )


def successful_fetches(node):
    return node.query(
        "SELECT sum(value) FROM system.events WHERE event = 'ReplicatedPartFetches'"
    )


def backup_parts(node, table, parts):
    archive = f"/var/lib/clickhouse/tmp/{table}_backup.tar"
    node.exec_in_container(
        ["tar", "-cf", archive, "-C", table_path(node, table), *parts], user="root"
    )
    local_archive = Path(cluster.instances_dir) / "tmp" / f"{table}_backup.tar"
    local_archive.parent.mkdir(parents=True, exist_ok=True)
    node.copy_file_from_container(archive, str(local_archive))
    return local_archive


def stage_backup(node, table, parts, local_archive):
    archive = f"/var/lib/clickhouse/tmp/{table}_restore.tar"
    node.copy_file_to_container(str(local_archive), archive)
    detached = os.path.join(table_path(node, table), "detached")
    staging = os.path.join(detached, "tmp_restore")
    node.exec_in_container(
        ["bash", "-ec", f"mkdir -p {shlex.quote(staging)}; tar -xf {shlex.quote(archive)} -C {shlex.quote(staging)}"],
        user="root",
    )
    for part in parts:
        target = os.path.join(detached, part)
        node.exec_in_container(
            ["bash", "-ec", f"test ! -e {shlex.quote(target)}; mv -T {shlex.quote(os.path.join(staging, part))} {shlex.quote(target)}"],
            user="root",
        )
    node.exec_in_container(["rmdir", staging], user="root")


def test_bootstrap_after_all_existing_replicas_die(started_cluster):
    table = "zone_failure"
    zk_path = "/clickhouse/tables/reuse_detached_zone_failure"
    source = old_nodes[0]
    observer = new_nodes[0]
    for node in old_nodes:
        node.query(
            f"CREATE TABLE {table} (x UInt64) "
            f"ENGINE = ReplicatedMergeTree('{zk_path}', '{node.name}') ORDER BY x;"
            f"SYSTEM STOP MERGES {table}"
        )
    source.query(
        f"INSERT INTO {table} VALUES (111);"
        f"INSERT INTO {table} VALUES (222);"
        f"INSERT INTO {table} VALUES (333)"
    )
    parts = active_parts(source, table)
    assert len(parts) == 3
    for node in old_nodes:
        node.query(f"SYSTEM SYNC REPLICA {table}")
        assert_eq_with_retry(
            node,
            "SELECT is_readonly, is_session_expired, active_replicas, total_replicas, queue_size "
            f"FROM system.replicas WHERE database = 'default' AND table = '{table}'",
            "0\t0\t3\t3\t0",
            retry_count=120,
        )
        assert active_parts(node, table) == parts
    headers = {node.name: part_headers(source, zk_path, node.name) for node in old_nodes}
    states = {node.name: replica_state(source, zk_path, node.name) for node in old_nodes}
    log_version = keeper_counter(source, zk_path, "log")
    block_version = keeper_counter(source, f"{zk_path}/block_numbers", "all")
    backup = backup_parts(source, table, parts)

    # Preserve Keeper registrations, but kill every old ClickHouse server without shutdown.
    for node in old_nodes:
        node.stop_clickhouse(kill=True)
        assert node.get_process_pid("clickhouse") is None
    for node in old_nodes:
        assert_eq_with_retry(
            observer,
            f"SELECT count() FROM system.zookeeper WHERE path = '{zk_path}/replicas/{node.name}' AND name = 'is_active'",
            "0",
            retry_count=240,
        )
        assert part_headers(observer, zk_path, node.name) == headers[node.name]
        assert replica_state(observer, zk_path, node.name) == states[node.name]
        assert observer.query(
            f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/replicas/{node.name}' AND name = 'is_lost'"
        ) == "0\n"

    fetch_counts = {}
    for node in new_nodes:
        node.query(
            f"CREATE TABLE {table} (x UInt64) "
            f"ENGINE = ReplicatedMergeTree('{zk_path}', '{node.name}') ORDER BY x "
            "SETTINGS max_postpone_time_for_failed_replicated_tasks_ms = 0;"
            f"SYSTEM STOP FETCHES {table};"
            f"SYSTEM STOP MERGES {table};"
            f"SYSTEM STOP REPLICATED SENDS {table}"
        )
        assert_eq_with_retry(
            node,
            "SELECT count(), countIf(is_currently_executing) FROM system.replication_queue "
            f"WHERE database = 'default' AND table = '{table}'",
            "3\t0",
            retry_count=120,
        )
        assert active_parts(node, table) == []
        assert part_headers(node, zk_path, node.name) == ""
        assert node.query(
            "SELECT type, new_part_name FROM system.replication_queue "
            f"WHERE database = 'default' AND table = '{table}' ORDER BY new_part_name"
        ) == "".join(f"ATTACH_PART\t{part}\n" for part in parts)
        fetch_counts[node.name] = successful_fetches(node)
        stage_backup(node, table, parts, backup)

    # Keep all replacement peer sends stopped: each replica must attach its own backup.
    for node in new_nodes:
        node.query(f"SYSTEM START FETCHES {table}")
    for node in new_nodes:
        node.query(f"SYSTEM SYNC REPLICA {table}")
        assert node.query(f"SELECT x FROM {table} ORDER BY x") == "111\n222\n333\n"
        assert active_parts(node, table) == parts
        assert part_headers(node, zk_path, node.name) == headers[source.name]
        assert node.query(
            f"SELECT count() FROM system.detached_parts WHERE database = 'default' AND table = '{table}'"
        ) == "0\n"
        assert successful_fetches(node) == fetch_counts[node.name]
        assert node.query(
            "SELECT is_readonly, active_replicas, total_replicas, queue_size, lost_part_count "
            f"FROM system.replicas WHERE database = 'default' AND table = '{table}'"
        ) == "0\t3\t6\t0\t0\n"
    assert keeper_counter(observer, zk_path, "log") == log_version
    assert keeper_counter(observer, f"{zk_path}/block_numbers", "all") == block_version
    for node in old_nodes:
        assert node.get_process_pid("clickhouse") is None
        assert part_headers(observer, zk_path, node.name) == headers[node.name]
        assert replica_state(observer, zk_path, node.name) == states[node.name]

    # Restore the shared cluster only after asserting recovery with every old server dead.
    for node in old_nodes:
        node.start_clickhouse()
    for node in (*old_nodes, *new_nodes):
        node.query(f"DROP TABLE {table} SYNC")


def create_seed_pair(table, zk_path, settings):
    source, destination = old_nodes[1], new_nodes[1]
    source.query(
        f"CREATE TABLE {table} (k UInt64, v UInt64) "
        f"ENGINE = ReplicatedMergeTree('{zk_path}', 'source') ORDER BY k SETTINGS {settings};"
        f"SYSTEM STOP MERGES {table}"
    )
    return source, destination


def create_seeded_destination(destination, table, zk_path, settings, parts, backup):
    destination.query(
        f"CREATE TABLE {table} (k UInt64, v UInt64) "
        f"ENGINE = ReplicatedMergeTree('{zk_path}', 'destination') ORDER BY k "
        f"SETTINGS {settings}, max_postpone_time_for_failed_replicated_tasks_ms = 0;"
        f"SYSTEM STOP FETCHES {table};"
        f"SYSTEM STOP MERGES {table}"
    )
    assert_eq_with_retry(
        destination,
        f"SELECT count() FROM system.replication_queue WHERE database = 'default' AND table = '{table}'",
        f"{len(parts)}",
        retry_count=120,
    )
    stage_backup(destination, table, parts, backup)


def test_seed_keeps_row_identity(started_cluster):
    # A merged seed keeps its `_block_number` and `_block_offset`, so later lightweight updates apply to it.
    table = "seed_identity"
    zk_path = "/clickhouse/tables/reuse_detached_seed_identity"
    settings = "enable_block_number_column = 1, enable_block_offset_column = 1, min_bytes_for_wide_part = 0"
    source, destination = create_seed_pair(table, zk_path, settings)
    source.query(f"INSERT INTO {table} VALUES (1, 10)")
    source.query(f"INSERT INTO {table} VALUES (2, 20)")
    source.query(f"SYSTEM START MERGES {table}")
    source.query(f"OPTIMIZE TABLE {table} FINAL")
    source.query(f"SYSTEM STOP MERGES {table}; SYSTEM STOP REPLICATED SENDS {table}")
    parts = active_parts(source, table)
    assert len(parts) == 1
    backup = backup_parts(source, table, parts)

    create_seeded_destination(destination, table, zk_path, settings, parts, backup)
    fetches = successful_fetches(destination)
    destination.query(f"SYSTEM START FETCHES {table}; SYSTEM SYNC REPLICA {table}")
    assert active_parts(destination, table) == parts
    assert successful_fetches(destination) == fetches

    source.query(
        f"UPDATE {table} SET v = 200 WHERE k = 2 SETTINGS enable_lightweight_update = 1;"
        f"SYSTEM START REPLICATED SENDS {table}"
    )
    destination.query(f"SYSTEM SYNC REPLICA {table}")
    assert destination.query(f"SELECT k, v FROM {table} ORDER BY k") == "1\t10\n2\t200\n"

    for node in (source, destination):
        node.query(f"DROP TABLE {table} SYNC")


def test_unreadable_seed_falls_back_to_fetch(started_cluster):
    # A seed that cannot even be opened (a truncated packed part) is skipped, and the part is fetched.
    table = "seed_unreadable"
    zk_path = "/clickhouse/tables/reuse_detached_seed_unreadable"
    settings = "min_bytes_for_full_part_storage = 1073741824"
    source, destination = create_seed_pair(table, zk_path, settings)
    source.query(f"INSERT INTO {table} VALUES (1, 10); SYSTEM STOP REPLICATED SENDS {table}")
    parts = active_parts(source, table)
    backup = backup_parts(source, table, parts)

    create_seeded_destination(destination, table, zk_path, settings, parts, backup)
    packed = os.path.join(table_path(destination, table), "detached", parts[0], "data.packed")
    destination.exec_in_container(["truncate", "--size=0", packed], user="root")
    source.query(f"SYSTEM START REPLICATED SENDS {table}")
    destination.query(f"SYSTEM START FETCHES {table}; SYSTEM SYNC REPLICA {table}")
    assert destination.query(f"SELECT k, v FROM {table}") == "1\t10\n"
    assert active_parts(destination, table) == parts

    for node in (source, destination):
        node.query(f"DROP TABLE {table} SYNC")


def test_transient_seed_error_retries_instead_of_fetch(started_cluster):
    # A transient error while checking a healthy seed retries the entry instead of fetching the part.
    table = "seed_transient_error"
    zk_path = "/clickhouse/tables/reuse_detached_seed_transient_error"
    settings = "min_bytes_for_wide_part = 0"
    source, destination = create_seed_pair(table, zk_path, settings)
    source.query(f"INSERT INTO {table} VALUES (1, 10); SYSTEM STOP REPLICATED SENDS {table}")
    parts = active_parts(source, table)
    backup = backup_parts(source, table, parts)

    create_seeded_destination(destination, table, zk_path, settings, parts, backup)
    fetches = successful_fetches(destination)
    destination.query("SYSTEM ENABLE FAILPOINT check_data_part_retryable_error")
    try:
        source.query(f"SYSTEM START REPLICATED SENDS {table}")
        destination.query(f"SYSTEM START FETCHES {table}")
        assert_eq_with_retry(
            destination,
            "SELECT num_tries > 1 AND last_exception LIKE '%Injected transient error%' "
            f"FROM system.replication_queue WHERE database = 'default' AND table = '{table}'",
            "1",
            retry_count=120,
        )
        assert active_parts(destination, table) == []
        assert successful_fetches(destination) == fetches
        assert destination.query(
            f"SELECT name FROM system.detached_parts WHERE database = 'default' AND table = '{table}'"
        ).splitlines() == parts
    finally:
        destination.query("SYSTEM DISABLE FAILPOINT check_data_part_retryable_error")

    destination.query(f"SYSTEM SYNC REPLICA {table}")
    assert active_parts(destination, table) == parts
    assert successful_fetches(destination) == fetches
    assert destination.query(f"SELECT k, v FROM {table}") == "1\t10\n"

    for node in (source, destination):
        node.query(f"DROP TABLE {table} SYNC")
