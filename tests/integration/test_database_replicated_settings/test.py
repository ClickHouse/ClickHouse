import random
import string
import uuid
from typing import Any, Dict

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import (
    get_database_disk_name,
    read_file,
    read_metadata,
    replace_text_in_file,
    replace_text_in_metadata,
)


cluster = ClickHouseCluster(__file__)


node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/config.xml",
        "configs/database_replicated_settings.xml",
        "configs/backups_disk.xml",
    ],
    user_configs=["configs/users.xml"],
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard1", "replica": "1"},
    stay_alive=True,
    with_zookeeper=True,
    external_dirs=["/backups/"],
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.xml", "configs/backups_disk.xml"],
    user_configs=["configs/users.xml"],
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard1", "replica": "2"},
    with_zookeeper=True,
    external_dirs=["/backups/"],
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/config.xml"],
    user_configs=["configs/users.xml"],
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard2", "replica": "1"},
    with_zookeeper=True,
)
# `logs_to_keep` used to be 64-bit, so a config an older server accepted may hold a value above
# `UInt32::max`. A dedicated node, because the config default is read once per server lifetime and
# would leak into every other test on the node.
node_logs_to_keep_overflow = cluster.add_instance(
    "node_logs_to_keep_overflow",
    main_configs=[
        "configs/config.xml",
        "configs/database_replicated_settings_overflow.xml",
        "configs/backups_disk.xml",
    ],
    user_configs=["configs/users.xml"],
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": "shard3", "replica": "1"},
    stay_alive=True,
    with_zookeeper=True,
    external_dirs=["/backups/"],
)

# The value an out-of-range `logs_to_keep` is clamped to: `Int32::max`, see `DatabaseReplicatedSettings::MAX_LOGS_TO_KEEP`.
MAX_LOGS_TO_KEEP = "2147483647"


def assert_exported_definition_is_clamped(node, db_name, stale_value, stage):
    # Every surface that exports the definition goes through `getCreateDatabaseQuery`, which reparses
    # the metadata file rather than serializing the live settings, so each is checked against the
    # value the file holds: they must carry the clamped value, which `CREATE` accepts back, and not
    # the stale literal, which it rejects. `stage` keeps the backup names apart when the same
    # database is checked more than once: a backup is never overwritten.
    show_create = node.query(f"SHOW CREATE DATABASE {db_name}")
    assert f"logs_to_keep = {MAX_LOGS_TO_KEEP}" in show_create
    assert stale_value not in show_create

    engine_full = node.query(
        f"SELECT engine_full FROM system.databases WHERE name = '{db_name}'"
    )
    assert f"logs_to_keep = {MAX_LOGS_TO_KEEP}" in engine_full
    assert stale_value not in engine_full

    backup_name = f"{db_name}_exported_{stage}"
    node.query(f"BACKUP DATABASE {db_name} TO Disk('backups', '{backup_name}')")
    backup_definition = read_file(node, "backups", f"{backup_name}/metadata/{db_name}.sql")
    assert f"logs_to_keep = {MAX_LOGS_TO_KEEP}" in backup_definition
    assert stale_value not in backup_definition


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def get_random_string(string_length=8):
    alphabet = string.ascii_letters + string.digits
    return "".join((random.choice(alphabet) for _ in range(string_length)))

def convert_setting(key : str, value: str):
    match key:
        case "node_with_database_replicated_settings" | "check_consistency":
            if value.lower() == "false":
                value = False
            elif value.lower() == "true":
                value = True
            else:
                raise Exception(f"Invalid settings {key}: {value}")
            return key, value
        case "max_broken_tables_ratio":
            value = float(value)
            return key, value
        case (
            "max_replication_lag_to_enqueue"
            | "wait_entry_commited_timeout_sec"
            | "max_retries_before_automatic_recovery"
            | "logs_to_keep"
        ):
            value = int(value)
            return key, value
        case "collection_name":
            return key, value

    raise Exception(f"Unknown settings {key}: {value}")

def get_settings_from_logs(node, db_name) ->Dict[str, Any]:
    node.query("SYSTEM FLUSH LOGS")
    result = str(node.query(
        f"SELECT message FROM system.text_log WHERE logger_name='DatabaseReplicated ({db_name})' AND position(message, 'DatabaseReplicatedSettings') = 1"
    ).strip())
    assert result.startswith("DatabaseReplicatedSettings")
    settings = result.removeprefix("DatabaseReplicatedSettings").strip()

    if settings == "":
        return {}

    config_dict = {}
    # Split into key-value pairs
    pairs = settings.split(",")
    for pair in pairs:
        key, value = pair.strip().split("=", 1)
        key = key.strip()
        value = value.strip()
        if(value.startswith(r"\'")):
            value = value.strip(r"\'")

        key, value = convert_setting(key, value)
        config_dict[key] = value

    return config_dict


@pytest.mark.parametrize("node_with_database_replicated_settings", [True, False])
@pytest.mark.parametrize("max_broken_tables_ratio", [None, 0.5])
@pytest.mark.parametrize("max_replication_lag_to_enqueue", [None, 10])
@pytest.mark.parametrize("wait_entry_commited_timeout_sec", [None, 900])
@pytest.mark.parametrize("collection_name", [None, "postgres2"])
@pytest.mark.parametrize("check_consistency", [None, True, False])
@pytest.mark.parametrize("max_retries_before_automatic_recovery", [None, 1])
@pytest.mark.parametrize("logs_to_keep", [None, 100])
def test_database_replicated_settings(
    started_cluster,
    node_with_database_replicated_settings: bool,  # default config from database_replicated_settings.xml
    max_broken_tables_ratio,
    max_replication_lag_to_enqueue,
    wait_entry_commited_timeout_sec,
    collection_name,
    check_consistency,
    max_retries_before_automatic_recovery,
    logs_to_keep,
):
    db_name = "test_" + get_random_string()

    node = node1 if node_with_database_replicated_settings else node2

    node.query(f"DROP DATABASE IF EXISTS {db_name}")

    settings_in_query = ""
    setting_dict : Dict[str, Any]= {}

    def add_setting(key, val, default):
        nonlocal settings_in_query
        nonlocal setting_dict
        nonlocal node_with_database_replicated_settings
        if val == None:
            if node_with_database_replicated_settings:
                setting_dict[key] = default
            return

        setting_dict[key] = val

        if isinstance(val, str):
            val = f"'{val}'"
        if settings_in_query != "":
            settings_in_query += f", {key}={val}"
        else :
            settings_in_query += f"{key}={val}"

    add_setting("max_broken_tables_ratio", max_broken_tables_ratio, float(0.75) if node_with_database_replicated_settings else float(1.0))
    add_setting("max_replication_lag_to_enqueue", max_replication_lag_to_enqueue, int(100) if node_with_database_replicated_settings else int(50))
    add_setting("wait_entry_commited_timeout_sec", wait_entry_commited_timeout_sec, int(1800) if node_with_database_replicated_settings else int(3600))
    add_setting("collection_name", collection_name, "postgres1" if node_with_database_replicated_settings else "")
    add_setting("check_consistency", check_consistency, False if node_with_database_replicated_settings else True)
    add_setting(
        "max_retries_before_automatic_recovery", max_retries_before_automatic_recovery, int(5) if node_with_database_replicated_settings else int(10)
    )
    add_setting(
        "logs_to_keep",
        logs_to_keep,
        int(200) if node_with_database_replicated_settings else int(1000),
    )

    if settings_in_query != "":
        settings_in_query = f"SETTINGS {settings_in_query}"
    node.query(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/test/{db_name}', "
        + r"'{shard}', '{replica}') "
        + settings_in_query
    )

    settings_dict_from_logs = get_settings_from_logs(node, db_name)
    assert setting_dict == settings_dict_from_logs
    node.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_database_replicated_settings_zero_logs_to_keep(started_cluster):
    db_name = "test_" + get_random_string()

    assert "A setting's value has to be greater than 0" in node1.query_and_get_error(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/test/{db_name}', "
        + r"'{shard}', '{replica}') "
        + "SETTINGS logs_to_keep=0"
    )

def test_logs_to_keep_from_config_is_clamped(started_cluster):
    db_name = "test_" + get_random_string()

    # The out-of-range config default must not prevent creating a database (which on a restart is
    # exactly the metadata replay path); the effective value is clamped to `MAX_LOGS_TO_KEEP` and
    # written to Keeper as such.
    node_logs_to_keep_overflow.query(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/test/{db_name}', "
        + r"'{shard}', '{replica}')"
    )

    logs_to_keep_in_keeper = node_logs_to_keep_overflow.query(
        f"SELECT value FROM system.zookeeper WHERE path = '/test/{db_name}' AND name = 'logs_to_keep'"
    ).strip()
    assert logs_to_keep_in_keeper == MAX_LOGS_TO_KEEP

    assert node_logs_to_keep_overflow.contains_in_log(
        f"exceeds the maximum of {MAX_LOGS_TO_KEEP}"
    )

    node_logs_to_keep_overflow.query(f"DROP DATABASE {db_name}")


def test_logs_to_keep_replay_of_out_of_range_metadata(started_cluster):
    node = node_logs_to_keep_overflow
    db_name = "test_" + get_random_string()
    # Relative to the root of the database disk: under `/var/lib/clickhouse` by default, on a
    # remote object storage disk in the `db disk` CI flavor.
    metadata_file = f"metadata/{db_name}.sql"

    # An older server accepted `logs_to_keep` above `UInt32::max` and wrote it into the database
    # definition. Every path that writes the file now validates the value, so the legacy state is
    # fabricated by editing the file directly - the same state an upgrade would find on disk.
    node.query(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/test/{db_name}', "
        + r"'{shard}', '{replica}') "
        + "SETTINGS logs_to_keep = 1000"
    )
    db_uuid = node.query(
        f"SELECT uuid FROM system.databases WHERE name = '{db_name}'"
    ).strip()

    node.query(f"DETACH DATABASE {db_name}")

    # A full-syntax ATTACH carries a user-written definition, so an out-of-range value is rejected
    # the same way CREATE rejects it, not clamped. The rejection leaves the database detached.
    assert "BAD_ARGUMENTS" in node.query_and_get_error(
        f"ATTACH DATABASE {db_name} UUID '{db_uuid}' ENGINE=Replicated('/test/{db_name}', "
        + r"'{shard}', '{replica}') "
        + "SETTINGS logs_to_keep = 9999999999"
    )

    # 9999999999 rather than the 10000000000 this node's config holds, so the log assertion below
    # cannot match the warnings caused by the config default. The file is edited through
    # `clickhouse disks`, which works for both a local and a remote database disk. The `assert`
    # guards against the stored formatting of the SETTINGS clause drifting away from the pattern.
    replace_text_in_metadata(
        node, metadata_file, "logs_to_keep = 1000", "logs_to_keep = 9999999999"
    )
    assert "logs_to_keep = 9999999999" in read_metadata(node, metadata_file)

    # The write bypassed the server, and a plain-rewritable database disk caches file metadata, so
    # the cache has to be dropped for ATTACH to read the edited file.
    db_disk_name = get_database_disk_name(node)
    if db_disk_name != "default":
        node.query(f"SYSTEM CLEAR DISK METADATA CACHE {db_disk_name}")

    # The short syntax replays the metadata file: the value is clamped with a warning and the file
    # stays intact, so the warning repeats on every replay rather than disappearing after one.
    node.query(f"ATTACH DATABASE {db_name}")
    assert node.contains_in_log(
        "`logs_to_keep` of a Replicated database is 9999999999"
    )
    assert "logs_to_keep = 9999999999" in read_metadata(node, metadata_file)
    # The file is stale, but the definition the database exports is not.
    assert_exported_definition_is_clamped(node, db_name, "9999999999", "attach")

    # Server startup replays the same file through a different path (an internal query with the full
    # definition, not the short syntax), and it must clamp too: rejecting would leave a server that
    # is healthy today unable to load the database after an upgrade.
    node.restart_clickhouse()
    assert (
        node.query(
            f"SELECT count() FROM system.databases WHERE name = '{db_name}'"
        ).strip()
        == "1"
    )
    assert "logs_to_keep = 9999999999" in read_metadata(node, metadata_file)
    assert_exported_definition_is_clamped(node, db_name, "9999999999", "restart")

    node.query(f"DROP DATABASE {db_name} SYNC")


def test_logs_to_keep_restore_of_out_of_range_backup(started_cluster):
    node = node2
    db_name = "test_" + get_random_string()
    backup_name = f"{db_name}_backup"
    # Relative to the root of the `backups` disk, see `configs/backups_disk.xml`.
    backup_metadata_file = f"{backup_name}/metadata/{db_name}.sql"

    # A backup ships the database definition as the metadata file holds it, so a backup made by an
    # older server may carry `logs_to_keep` above `UInt32::max`. RESTORE replays that definition and
    # must clamp it the way server startup does; rejecting would make such backups unrestorable.
    # Every writer now validates the value, so the legacy backup is fabricated by editing the
    # definition inside the backup. The `Disk` reader does not check a file against the manifest, so
    # neither the recorded size nor the checksum needs a fix-up.
    node.query(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/test/{db_name}', "
        + r"'{shard}', '{replica}') "
        + "SETTINGS logs_to_keep = 1000"
    )
    node.query(f"BACKUP DATABASE {db_name} TO Disk('backups', '{backup_name}')")

    # A value no other test uses, so the log assertion below cannot match another clamp. The
    # `assert` guards against the stored formatting of the SETTINGS clause drifting from the pattern.
    replace_text_in_file(
        node, "backups", backup_metadata_file, "logs_to_keep = 1000", "logs_to_keep = 8888888888"
    )
    assert "logs_to_keep = 8888888888" in read_file(node, "backups", backup_metadata_file)

    # Dropping the last replica removes the whole database path from Keeper, so the restore creates
    # the path anew and the `logs_to_keep` node reflects the value the restored database uses.
    node.query(f"DROP DATABASE {db_name} SYNC")
    node.query(f"RESTORE DATABASE {db_name} FROM Disk('backups', '{backup_name}')")

    logs_to_keep_in_keeper = node.query(
        f"SELECT value FROM system.zookeeper WHERE path = '/test/{db_name}' AND name = 'logs_to_keep'"
    ).strip()
    assert logs_to_keep_in_keeper == MAX_LOGS_TO_KEEP
    assert node.contains_in_log(
        "`logs_to_keep` of a Replicated database is 8888888888"
    )
    # RESTORE writes a fresh metadata file from the restored definition, and the clamp is applied to
    # that definition itself, so unlike a replayed file the definition of record holds the clamped
    # value: nothing downstream of this restore ever sees the stale literal again.
    restored_definition = read_metadata(node, f"metadata/{db_name}.sql")
    assert f"logs_to_keep = {MAX_LOGS_TO_KEEP}" in restored_definition
    assert "8888888888" not in restored_definition
    assert_exported_definition_is_clamped(node, db_name, "8888888888", "restore")

    node.query(f"DROP DATABASE {db_name} SYNC")


def test_create_database_replicated_with_default_args(started_cluster):
    db_name = "test_" + get_random_string()
    db_uuid = uuid.uuid4()
    assert "within an ON CLUSTER query" in node1.query_and_get_error(f"CREATE DATABASE {db_name} Engine=Replicated")

    node1.query(f"CREATE DATABASE {db_name}_1 ON CLUSTER default Engine=Replicated")
    node2.query(f"CREATE DATABASE {db_name}_2 ON CLUSTER default Engine=Replicated")

    node1.query(f"CREATE DATABASE {db_name}_explicit UUID '{db_uuid}' Engine=Replicated")
    node2.query(f"CREATE DATABASE {db_name}_explicit UUID '{db_uuid}' Engine=Replicated")

    for db in [f"{db_name}_1", f"{db_name}_2", f"{db_name}_explicit"]:
        resp1 = node1.query(f"SELECT database, zookeeper_path FROM system.database_replicas WHERE database='{db}' ORDER BY ALL")
        resp2 = node2.query(f"SELECT database, zookeeper_path FROM system.database_replicas WHERE database='{db}' ORDER BY ALL")
        assert resp1 == resp2

@pytest.mark.parametrize("async_insert", [0, 1])
@pytest.mark.parametrize("prefer_localhost_replica", [0, 1])
def test_database_replicated_with_internal_replication(started_cluster, async_insert, prefer_localhost_replica):
    db_name = "test_internal_replication_" + get_random_string()
    node1.query(f"CREATE DATABASE {db_name} ON CLUSTER default Engine=Replicated SETTINGS internal_replication=true")
    node1.query(f"CREATE TABLE {db_name}.data_table (a Int) Engine=ReplicatedMergeTree ORDER BY a")
    node1.query(f"CREATE TABLE {db_name}.distributed (a Int) Engine=Distributed({db_name}, {db_name}, data_table, a)")

    node1.query(f"INSERT INTO TABLE {db_name}.distributed VALUES (1), (2)", settings={
        "wait_for_async_insert": 1,
        "async_insert": async_insert,
        "prefer_localhost_replica": prefer_localhost_replica,
    })
    node1.query(f"SYSTEM SYNC REPLICA ON CLUSTER default {db_name}.data_table")

    response = node1.query(f"SELECT a FROM {db_name}.distributed ORDER BY a")
    assert response == '1\n2\n'


def test_explicit_default_collection_name_needs_grant(started_cluster):
    # The server default of `node1` is `collection_name = postgres1`.
    # A user who names this collection in the query needs the `NAMED COLLECTION` grant.
    db_name = "test_collection_grant_" + get_random_string()
    user = "worker_" + get_random_string()
    backup = f"Disk('backups', '{db_name}')"
    create = (
        f"CREATE DATABASE {db_name} ENGINE = Replicated('/test/{db_name}', 's1', 'r1') "
        f"SETTINGS collection_name = 'postgres1'"
    )
    restore = f"RESTORE DATABASE {db_name} FROM {backup}"

    node1.query(create)
    node1.query(f"BACKUP DATABASE {db_name} TO {backup}")
    node1.query(f"DROP DATABASE {db_name} SYNC")

    node1.query(f"CREATE USER {user}")
    node1.query(f"GRANT CREATE DATABASE ON {db_name}.* TO {user}")
    node1.query(f"GRANT TABLE ENGINE ON * TO {user}")
    node1.query(f"GRANT READ ON DISK TO {user}")

    for query in [create, restore]:
        error = node1.query_and_get_error(query, user=user)
        assert "ACCESS_DENIED" in error
        assert "NAMED COLLECTION ON postgres1" in error

    node1.query(f"DROP USER {user}")
