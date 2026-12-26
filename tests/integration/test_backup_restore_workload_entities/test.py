import glob
import os.path

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/backups_disk.xml", "configs/entities.xml"],
    external_dirs=["/backups/"],
)

# A second, replicated (Keeper-backed) cluster of two nodes sharing a single workload entity storage,
# used by the ON CLUSTER round-trip test below.
node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/backups_disk.xml",
        "configs/cluster.xml",
        "configs/replicated_workloads.xml",
    ],
    external_dirs=["/backups/"],
    macros={"replica": "node1", "shard": "shard1"},
    with_zookeeper=True,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=[
        "configs/backups_disk.xml",
        "configs/cluster.xml",
        "configs/replicated_workloads.xml",
    ],
    external_dirs=["/backups/"],
    macros={"replica": "node2", "shard": "shard1"},
    with_zookeeper=True,
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def drop_sql_entities():
    # Keep only the config-defined entities between tests; SQL entities are created per test.
    yield
    instance.query("DROP WORKLOAD IF EXISTS sql_wl2")
    instance.query("DROP WORKLOAD IF EXISTS sql_wl")
    instance.query("DROP RESOURCE IF EXISTS sql_res2")
    instance.query("DROP RESOURCE IF EXISTS sql_res")


backup_id_counter = 0


def new_backup_name():
    global backup_id_counter
    backup_id_counter += 1
    return f"Disk('backups', '{backup_id_counter}/')"


def get_path_to_backup(backup_name):
    name = backup_name.split(",")[1].strip("')/ ")
    return os.path.join(instance.cluster.instances_dir, "backups", name)


def find_files_in_backup_folder(backup_name):
    path = get_path_to_backup(backup_name)
    files = [f for f in glob.glob(path + "/**", recursive=True) if os.path.isfile(f)]
    files += [f for f in glob.glob(path + "/.**", recursive=True) if os.path.isfile(f)]
    return files


def backed_up_entity_files(backup_name, entity_kind):
    # Names of the per-entity .sql files stored under data/system/<entity_kind>/ in the backup.
    files = find_files_in_backup_folder(backup_name)
    marker = f"/{entity_kind}/"
    return sorted(
        os.path.basename(f) for f in files if marker in f and f.endswith(".sql")
    )


def names(query_result):
    return sorted(line for line in query_result.strip().split("\n") if line)


def test_backup_excludes_config_defined_entities():
    # The config-defined entities are loaded from <resources_and_workloads> at startup.
    assert "cfg_wl" in names(instance.query("SELECT name FROM system.workloads"))
    assert "all" in names(instance.query("SELECT name FROM system.workloads"))
    assert "cfg_res" in names(instance.query("SELECT name FROM system.resources"))

    # Create entities via SQL (stored in the primary, writable storage).
    instance.query("CREATE RESOURCE sql_res (WRITE DISK sql_disk, READ DISK sql_disk)")
    instance.query("CREATE WORKLOAD sql_wl IN all SETTINGS priority = 3")

    backup_name = new_backup_name()
    instance.query(
        f"BACKUP TABLE system.workloads, TABLE system.resources TO {backup_name}"
    )

    # The backup must contain ONLY the SQL-defined entities, never the config-defined ones.
    assert backed_up_entity_files(backup_name, "workloads") == ["sql_wl.sql"]
    assert backed_up_entity_files(backup_name, "resources") == ["sql_res.sql"]

    # Drop the SQL entities and restore them from the backup.
    instance.query("DROP WORKLOAD sql_wl")
    instance.query("DROP RESOURCE sql_res")
    instance.query(
        f"RESTORE TABLE system.workloads, TABLE system.resources FROM {backup_name}"
    )

    # The SQL entities are restored ...
    workloads = names(instance.query("SELECT name FROM system.workloads"))
    resources = names(instance.query("SELECT name FROM system.resources"))
    assert "sql_wl" in workloads
    assert "sql_res" in resources

    # ... and the config-defined entities are still present exactly once
    # (not duplicated, not turned into SQL entities by the restore).
    assert workloads.count("all") == 1
    assert workloads.count("cfg_wl") == 1
    assert resources.count("cfg_res") == 1


def test_incremental_backup_of_workload_entities():
    # A RESTORE from an incremental backup recreates exactly the SQL-defined entity set as of that
    # incremental, including entities whose bytes live only in the base backup. One evolving set covers
    # four carriers: an entity created after the base, one dropped after it, one whose definition grew,
    # and one left untouched.
    instance.query("CREATE RESOURCE sql_res (WRITE DISK sql_disk, READ DISK sql_disk)")
    instance.query("CREATE WORKLOAD sql_wl IN all SETTINGS priority = 3")
    instance.query("CREATE WORKLOAD sql_wl2 IN all SETTINGS priority = 5")

    base_backup_name = new_backup_name()
    instance.query(
        f"BACKUP TABLE system.workloads, TABLE system.resources TO {base_backup_name}"
    )
    # The base holds all three, so "stored wholly in the base" below is a statement about real bytes.
    assert backed_up_entity_files(base_backup_name, "workloads") == [
        "sql_wl.sql",
        "sql_wl2.sql",
    ]
    assert backed_up_entity_files(base_backup_name, "resources") == ["sql_res.sql"]

    instance.query(
        "CREATE RESOURCE sql_res2 (WRITE DISK sql_disk2, READ DISK sql_disk2)"
    )
    instance.query("DROP WORKLOAD sql_wl2")
    # Appending a setting appends to the formatted definition, so what the incremental has to store for
    # sql_wl is a strict byte-prefix extension of what the base holds.
    instance.query(
        "CREATE OR REPLACE WORKLOAD sql_wl IN all SETTINGS priority = 3, max_concurrent_threads = 4"
    )
    expected_workloads = instance.query(
        "SELECT name, create_query FROM system.workloads WHERE source != 'implicit' ORDER BY name"
    )
    expected_resources = instance.query(
        "SELECT name, create_query FROM system.resources WHERE source != 'implicit' ORDER BY name"
    )

    incremental_backup_name = new_backup_name()
    instance.query(
        f"BACKUP TABLE system.workloads, TABLE system.resources TO {incremental_backup_name} "
        f"SETTINGS base_backup = {base_backup_name}"
    )

    # Only the changed workload and the new resource carry bytes: the untouched sql_res is stored wholly
    # in the base, and the dropped sql_wl2 is in neither list.
    assert backed_up_entity_files(incremental_backup_name, "workloads") == [
        "sql_wl.sql"
    ]
    assert backed_up_entity_files(incremental_backup_name, "resources") == [
        "sql_res2.sql"
    ]

    # The restored create_query asserted below is the same whether the prefix path engaged or the whole
    # definition was rewritten, so assert on the incremental's bytes: the appended tail alone.
    with open(
        os.path.join(
            get_path_to_backup(incremental_backup_name),
            "data/system/workloads/sql_wl.sql",
        )
    ) as entity_file:
        assert entity_file.read() == ", max_concurrent_threads = 4"

    instance.query("DROP WORKLOAD sql_wl")
    instance.query("DROP RESOURCE sql_res")
    instance.query("DROP RESOURCE sql_res2")
    assert names(
        instance.query("SELECT name FROM system.workloads WHERE source != 'implicit'")
    ) == [
        "all",
        "cfg_wl",
    ]
    assert names(
        instance.query("SELECT name FROM system.resources WHERE source != 'implicit'")
    ) == ["cfg_res"]

    instance.query(
        f"RESTORE TABLE system.workloads, TABLE system.resources FROM {incremental_backup_name}"
    )

    # Restoring the incremental alone brings back the whole set: sql_wl with its grown definition,
    # sql_res through the base backup, sql_res2, no resurrected sql_wl2, and the config-defined
    # entities still exactly once each.
    assert (
        instance.query(
            "SELECT name, create_query FROM system.workloads WHERE source != 'implicit' ORDER BY name"
        )
        == expected_workloads
    )
    assert (
        instance.query(
            "SELECT name, create_query FROM system.resources WHERE source != 'implicit' ORDER BY name"
        )
        == expected_resources
    )


def test_restore_rejects_entity_kind_mismatch():
    # restore() rejects a .sql file whose entity kind does not match the system table being restored
    # (a WORKLOAD definition under data/system/resources/, or a RESOURCE under data/system/workloads/).
    # That guard is what keeps the per-table CREATE_WORKLOAD / CREATE_RESOURCE access split safe -- a
    # WORKLOAD restored via system.resources would otherwise only require CREATE_RESOURCE. Emulate a
    # malformed backup by moving the backed-up WORKLOAD file into the resources data directory and
    # renaming its manifest entry to match, then assert RESTORE fails with CANNOT_RESTORE_TABLE.
    instance.query("CREATE RESOURCE sql_res (WRITE DISK sql_disk, READ DISK sql_disk)")
    instance.query("CREATE WORKLOAD sql_wl IN all SETTINGS priority = 3")

    backup_name = new_backup_name()
    instance.query(
        f"BACKUP TABLE system.workloads, TABLE system.resources TO {backup_name}"
    )
    assert backed_up_entity_files(backup_name, "workloads") == ["sql_wl.sql"]

    # Move the physical WORKLOAD file into the resources data directory (the directory exists because
    # sql_res was backed up there) ...
    src = next(
        f
        for f in find_files_in_backup_folder(backup_name)
        if f.endswith("/workloads/sql_wl.sql")
    )
    os.rename(src, src.replace("/workloads/sql_wl.sql", "/resources/sql_wl.sql"))
    # ... and point its manifest entry at the new path so RESTORE reads it under system.resources.
    meta_path = os.path.join(get_path_to_backup(backup_name), ".backup")
    with open(meta_path) as f:
        meta = f.read()
    with open(meta_path, "w") as f:
        f.write(meta.replace("/workloads/sql_wl.sql", "/resources/sql_wl.sql"))

    instance.query("DROP WORKLOAD sql_wl")
    instance.query("DROP RESOURCE sql_res")

    error = instance.query_and_get_error(
        f"RESTORE TABLE system.workloads, TABLE system.resources FROM {backup_name}"
    )
    assert "CANNOT_RESTORE_TABLE" in error


def test_restore_workloads_only_missing_resource_dependency():
    # A workloads-only backup does not include RESOURCE definitions. Restoring it on a server that lacks a
    # SQL-defined resource a workload references (SETTINGS ... FOR <resource>) must fail early with a clear
    # CANNOT_RESTORE_TABLE, instead of an opaque reference error -- the two system tables must be backed up
    # and restored together.
    instance.query("CREATE RESOURCE sql_res (WRITE DISK sql_disk, READ DISK sql_disk)")
    instance.query("CREATE WORKLOAD sql_wl IN all SETTINGS max_io_requests = 50 FOR sql_res")

    backup_name = new_backup_name()
    # Only system.workloads -- deliberately excluding system.resources.
    instance.query(f"BACKUP TABLE system.workloads TO {backup_name}")

    instance.query("DROP WORKLOAD sql_wl")
    instance.query("DROP RESOURCE sql_res")

    error = instance.query_and_get_error(
        f"RESTORE TABLE system.workloads FROM {backup_name}"
    )
    assert "CANNOT_RESTORE_TABLE" in error


def test_backup_restore_on_cluster():
    # node1 and node2 share a single Keeper-backed workload entity storage (configs/replicated_workloads.xml),
    # so an entity created on one node replicates to the other. This exercises the ON CLUSTER coordination
    # (a single elected writer per replication id, other replicas picking the change up through replication)
    # that a single-node test cannot reach.
    node1.query("CREATE RESOURCE sql_res (WRITE DISK sql_disk, READ DISK sql_disk)")
    node1.query("CREATE WORKLOAD all")
    node1.query("CREATE WORKLOAD sql_wl IN all SETTINGS priority = 3")

    # The entities replicate to node2 through the shared storage.
    assert_eq_with_retry(
        node2,
        "SELECT name FROM system.workloads WHERE source != 'implicit' ORDER BY name",
        "all\nsql_wl\n",
    )
    assert_eq_with_retry(
        node2, "SELECT name FROM system.resources WHERE source != 'implicit'", "sql_res\n"
    )

    backup_name = new_backup_name()
    node1.query(
        f"BACKUP TABLE system.workloads, TABLE system.resources ON CLUSTER 'workloads_cluster' TO {backup_name}"
    )

    # Drop every entity across the cluster; the drop replicates to node2 as well.
    node1.query("DROP WORKLOAD sql_wl")
    node1.query("DROP WORKLOAD all")
    node1.query("DROP RESOURCE sql_res")
    assert_eq_with_retry(
        node2, "SELECT count() FROM system.workloads WHERE source != 'implicit'", "0\n"
    )
    assert_eq_with_retry(
        node2, "SELECT count() FROM system.resources WHERE source != 'implicit'", "0\n"
    )

    node1.query(
        f"RESTORE TABLE system.workloads, TABLE system.resources ON CLUSTER 'workloads_cluster' FROM {backup_name}"
    )

    # The SQL entities are restored and visible on BOTH replicas.
    for node in (node1, node2):
        assert_eq_with_retry(
            node,
            "SELECT name FROM system.workloads WHERE source != 'implicit' ORDER BY name",
            "all\nsql_wl\n",
        )
        assert_eq_with_retry(
            node, "SELECT name FROM system.resources WHERE source != 'implicit'", "sql_res\n"
        )

    # Clean up so module teardown (and any re-run) starts from empty storage.
    node1.query("DROP WORKLOAD IF EXISTS sql_wl")
    node1.query("DROP WORKLOAD IF EXISTS all")
    node1.query("DROP RESOURCE IF EXISTS sql_res")
