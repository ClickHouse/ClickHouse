import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import pg_pass
from helpers.postgres_utility import (
    create_postgres_table,
    create_replication_slot,
    drop_replication_slot,
    get_postgres_conn,
)
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/users.xml"],
    with_zookeeper=True,
    with_postgres=True,
    stay_alive=True,
    # The tests break metadata files in the local file system.
    with_remote_database_disk=False,
    macros={"shard": 1, "replica": 1},
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def create_database(engine="Atomic"):
    # Short, because the name of a PostgreSQL replication slot contains it.
    db = f"db_{uuid.uuid4().hex[:16]}"
    if engine == "Replicated":
        engine = f"Replicated('/clickhouse/databases/{db}', '{{shard}}', '{{replica}}')"
    node.query(f"CREATE DATABASE {db} ENGINE = {engine}")
    return db


def get_metadata_path(db):
    metadata_path = node.query(
        f"SELECT metadata_path FROM system.databases WHERE name = '{db}'"
    ).strip()
    return os.path.join("/var/lib/clickhouse", metadata_path)


@contextmanager
def directory_instead_of_metadata_file(db, file_name):
    """With `<table>.sql.tmp` the metadata cannot be written, with `<table>.sql` it cannot be renamed to its final name."""
    path = os.path.join(get_metadata_path(db), file_name)
    node.exec_in_container(["mkdir", "-p", path], user="root")
    try:
        yield
    finally:
        node.exec_in_container(["rmdir", path], user="root")


def check_create_fails(db, table, create_query, suffix=".sql.tmp", settings=None):
    with directory_instead_of_metadata_file(db, table + suffix):
        error = node.query_and_get_error(create_query, settings=settings)
    expected = {".sql.tmp": "CANNOT_OPEN_FILE", ".sql": "ATOMIC_RENAME_FAIL"}[suffix]
    assert expected in error and f"/{table}.sql" in error
    assert node.query(f"EXISTS TABLE {db}.{table}") == "0\n"


def check_tables(db, expected):
    assert_eq_with_retry(
        node,
        f"SELECT name FROM system.tables WHERE database = '{db}' ORDER BY name",
        "\n".join(expected),
    )


def get_inner_tables(db):
    return node.query(
        f"SELECT name FROM system.tables WHERE database = '{db}' AND name LIKE '.inner%'"
    ).splitlines()


@pytest.mark.parametrize(
    "definition, num_inner_tables",
    [
        pytest.param(
            "MATERIALIZED VIEW {} ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x",
            1,
            id="view",
        ),
        pytest.param(
            "MATERIALIZED VIEW {} REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY x EMPTY AS SELECT 1 AS x",
            1,
            id="refreshable_view",
        ),
        pytest.param(
            "MATERIALIZED VIEW {} ENGINE = MergeTree ORDER BY x SETTINGS table_readonly = 0 AS SELECT 1 AS x",
            1,
            id="view_with_table_readonly_off",
        ),
        pytest.param("TABLE {} ENGINE = TimeSeries", 4, id="time_series"),
    ],
)
def test_inner_tables_are_dropped(started_cluster, definition, num_inner_tables):
    db = create_database()
    create_query = "CREATE " + definition.format(f"{db}.t")

    check_create_fails(db, "t", create_query)
    check_tables(db, [])

    node.query(create_query)
    assert len(get_inner_tables(db)) == num_inner_tables
    node.query(f"DROP DATABASE {db} SYNC")


@contextmanager
def failing_create(executor, db, create_query, inner_table, settings={}):
    """The CREATE waits at the pipe until the block ends, and then fails, because a pipe cannot be synced."""
    metadata_path = get_metadata_path(db)
    pipe = os.path.join(metadata_path, "mv.sql.tmp")
    node.exec_in_container(["mkdir", "-p", metadata_path], user="root")
    node.exec_in_container(["mkfifo", "-m", "666", pipe], user="root")
    create = executor.submit(
        node.query_and_get_error,
        create_query,
        settings={"fsync_metadata": 1, **settings},
        timeout=120,
    )
    try:
        assert_eq_with_retry(node, f"EXISTS TABLE {inner_table}", "1")
        yield
    finally:
        node.exec_in_container(["timeout", "60", "cat", pipe], user="root")
    assert "CANNOT_FSYNC" in create.result()
    node.exec_in_container(["rm", pipe], user="root")


def test_table_exchanged_with_inner_table_is_kept(started_cluster):
    db = create_database()
    view_uuid = str(uuid.uuid4())
    inner_table = f"{db}.`.inner_id.{view_uuid}`"
    node.query(f"CREATE TABLE {db}.other (x Int32) ENGINE = MergeTree ORDER BY x")
    node.query(f"INSERT INTO {db}.other VALUES (1), (2), (3)")
    create_query = (
        f"CREATE MATERIALIZED VIEW {db}.mv UUID '{view_uuid}' REFRESH EVERY 1 YEAR "
        "ENGINE = MergeTree ORDER BY x EMPTY AS SELECT 1 AS x"
    )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with failing_create(executor, db, create_query, inner_table):
            node.query(f"EXCHANGE TABLES {inner_table} AND {db}.other")

    assert node.query(f"SELECT count() FROM {inner_table}") == "3\n"
    node.query(f"DROP DATABASE {db} SYNC")


def test_rename_of_inner_table_to_view_name(started_cluster):
    db = create_database()
    view_uuid = str(uuid.uuid4())
    inner_table = f"{db}.`.inner_id.{view_uuid}`"
    create_query = (
        f"CREATE MATERIALIZED VIEW {db}.mv UUID '{view_uuid}' "
        "ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x"
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        with failing_create(
            executor, db, create_query, inner_table, {"lock_acquire_timeout": 0}
        ):
            # Holds the DDL guard of the inner table and waits for the one of the view.
            rename = executor.submit(
                node.query, f"RENAME TABLE {inner_table} TO {db}.mv", timeout=120
            )
            assert_eq_with_retry(
                node,
                f"SELECT count() FROM system.processes WHERE query LIKE 'RENAME TABLE {db}.%'",
                "1",
            )
        rename.result()

    assert node.query(f"SHOW TABLES FROM {db}") == "mv\n"
    node.query(f"DROP DATABASE {db} SYNC")


def test_existing_iceberg_data_is_kept(started_cluster):
    db = create_database()
    engine = f"IcebergLocal('/var/lib/clickhouse/user_files/{db}/')"
    node.query(f"CREATE TABLE {db}.a (x Int32) ENGINE = {engine}")
    node.query(f"INSERT INTO {db}.a VALUES (1), (2), (3)")

    create_query = f"CREATE TABLE {db}.b ENGINE = {engine}"
    check_create_fails(
        db, "b", create_query, settings={"iceberg_delete_data_on_drop": 1}
    )
    assert node.query(f"SELECT count() FROM {db}.a") == "3\n"

    node.query(create_query)
    assert node.query(f"SELECT count() FROM {db}.b") == "3\n"
    node.query(f"DROP DATABASE {db} SYNC")


def test_inner_iceberg_table_is_kept(started_cluster):
    db = create_database()
    path = f"/var/lib/clickhouse/user_files/{db}"
    old_file = f"{path}/data/old.parquet"
    node.exec_in_container(
        ["bash", "-c", f"mkdir -p {path}/data && echo old > {old_file}"]
    )

    create_query = f"CREATE MATERIALIZED VIEW {db}.mv (x Int32) ENGINE = IcebergLocal('{path}/') AS SELECT 1::Int32 AS x"
    check_create_fails(db, "mv", create_query)
    # Dropping the inner table could delete everything under its path.
    assert len(get_inner_tables(db)) == 1
    assert node.exec_in_container(["cat", old_file]) == "old\n"
    node.query(f"DROP DATABASE {db} SYNC")


def test_existing_inner_table_is_kept(started_cluster):
    db = create_database()
    view_uuid = str(uuid.uuid4())
    inner_table = f"{db}.`.inner_id.{view_uuid}`"
    node.query(f"CREATE TABLE {inner_table} (x Int32) ENGINE = MergeTree ORDER BY x")
    node.query(f"INSERT INTO {inner_table} VALUES (1), (2), (3)")

    create_query = f"CREATE MATERIALIZED VIEW {db}.mv UUID '{view_uuid}' (x Int32) ENGINE = MergeTree ORDER BY x AS SELECT 1::Int32 AS x"
    # With this setting the CREATE of the inner table does nothing, and the view takes the existing one.
    check_create_fails(db, "mv", create_query, settings={"create_if_not_exists": 1})
    assert node.query(f"SELECT count() FROM {inner_table}") == "3\n"
    node.query(f"DROP DATABASE {db} SYNC")


def table_disk_engine(db):
    return (
        "ENGINE = MergeTree ORDER BY x SETTINGS table_disk = 1, "
        f"disk = disk(name = '{db}', type = object_storage, object_storage_type = local, "
        f"metadata_type = plain_rewritable, path = '/var/lib/clickhouse/custom_disks/{db}/')"
    )


@pytest.mark.parametrize("is_view", [False, True], ids=["table", "view"])
def test_existing_table_disk_data_is_kept(started_cluster, is_view):
    db = create_database()
    engine = table_disk_engine(db)
    node.query(f"CREATE TABLE {db}.src (x Int32) ENGINE = MergeTree ORDER BY x")
    node.query(f"CREATE TABLE {db}.a (x Int32) {engine}")
    node.query(f"INSERT INTO {db}.a VALUES (1), (2), (3)")
    # Two attached tables cannot store their data at the same place.
    node.query(f"DETACH TABLE {db}.a SYNC")

    if is_view:
        create_query = f"CREATE MATERIALIZED VIEW {db}.b (x Int32) {engine}, table_readonly = 1 AS SELECT x FROM {db}.src"
    else:
        create_query = f"CREATE TABLE {db}.b (x Int32) {engine}, table_readonly = 1"

    def detach_inner_table():
        inner_tables = get_inner_tables(db)
        assert len(inner_tables) == (1 if is_view else 0)
        for table in inner_tables:
            node.query(f"DETACH TABLE {db}.`{table}` SYNC")

    check_create_fails(db, "b", create_query)
    detach_inner_table()

    node.query(create_query)
    assert node.query(f"SELECT count() FROM {db}.b") == "3\n"
    node.query(f"DETACH TABLE {db}.b SYNC")
    detach_inner_table()

    node.query(f"ATTACH TABLE {db}.a")
    assert node.query(f"SELECT count() FROM {db}.a") == "3\n"
    node.query(f"DROP DATABASE {db} SYNC")


@pytest.mark.parametrize("case", ["log", "detached_parts", "table_disk"])
def test_existing_files_are_kept(started_cluster, case):
    # The table gets the same directory again, because its path in an Ordinary database has no UUID.
    db = create_database("Ordinary")
    engine = {
        "log": "ENGINE = Log SETTINGS disk = 'other'",
        "detached_parts": "ENGINE = MergeTree ORDER BY x SETTINGS disk = 'other', old_parts_lifetime = 0",
        "table_disk": table_disk_engine(db),
    }[case]
    create_query = f"CREATE TABLE {db}.t (x Int32) {engine}"
    node.query(create_query)
    if case != "table_disk":
        node.query(f"INSERT INTO {db}.t VALUES (1), (2), (3)")
    if case == "detached_parts":
        # A CREATE is refused over the parts of a table, but not over detached ones.
        node.query(f"ALTER TABLE {db}.t DETACH PARTITION ALL")
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM system.parts WHERE database = '{db}' AND table = 't'",
            "0",
            retry_count=120,
            sleep_time=0.5,
        )

    # The metadata of the table is lost, but not its files.
    node.query(f"DETACH TABLE {db}.t SYNC")
    node.exec_in_container(["rm", os.path.join(get_metadata_path(db), "t.sql")])

    def get_files():
        # A plain_rewritable disk writes `snapshot.bin` in the background.
        find = f"find /var/lib/clickhouse/custom_disks -type f -path '*{db}*' ! -name '*snapshot.bin*' | sort"
        return node.exec_in_container(["bash", "-c", find])

    files = get_files()
    assert files
    check_create_fails(db, "t", create_query)
    assert get_files() == files
    node.query(f"DROP DATABASE {db} SYNC")


def test_table_directory_is_removed(started_cluster):
    # The path of a table in an Ordinary database has no UUID, and a CREATE is refused if it exists.
    db = create_database("Ordinary")
    create_query = f"CREATE TABLE {db}.t (x Int32) ENGINE = Set"
    check_create_fails(db, "t", create_query)
    node.query(create_query)
    node.query(f"DROP DATABASE {db} SYNC")


def test_time_series_with_readonly_inner_table_is_kept(started_cluster):
    db = create_database()
    create_query = f"CREATE TABLE {db}.t ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree SETTINGS table_readonly = 1"
    check_create_fails(db, "t", create_query)
    assert len(get_inner_tables(db)) == 4
    node.query(f"DROP DATABASE {db} SYNC")


def test_existing_kafka_replica_is_kept(started_cluster):
    db = create_database()
    keeper_path = f"/clickhouse/kafka/{db}"
    # No broker is needed: the constructor only creates the replica in Keeper.
    definition = (
        "(x Int32) ENGINE = Kafka('localhost:1', 'topic', 'group', 'JSONEachRow') "
        f"SETTINGS kafka_keeper_path = '{keeper_path}', kafka_replica_name = 'r1'"
    )
    node.query(f"CREATE TABLE {db}.a {definition}")
    node.query(f"DETACH TABLE {db}.a SYNC")

    create_query = f"CREATE TABLE {db}.b {definition}"
    check_create_fails(db, "b", create_query)
    replicas = (
        f"SELECT name FROM system.zookeeper WHERE path = '{keeper_path}/replicas'"
    )
    assert node.query(replicas) == "r1\n"

    node.query(create_query)
    node.query(f"DROP DATABASE {db} SYNC")


def test_replicated_database_before_commit(started_cluster):
    db = create_database("Replicated")
    create_query = f"CREATE MATERIALIZED VIEW {db}.mv ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x"

    check_create_fails(db, "mv", create_query)
    check_tables(db, [])

    node.query(create_query)
    assert len(get_inner_tables(db)) == 1
    node.query(f"DROP DATABASE {db} SYNC")


def test_replicated_database_after_commit(started_cluster):
    db = create_database("Replicated")
    create_query = f"CREATE MATERIALIZED VIEW {db}.mv ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x"

    check_create_fails(db, "mv", create_query, suffix=".sql")
    # The view is in the metadata of the database already, so its inner table must stay.
    inner_tables = get_inner_tables(db)
    assert len(inner_tables) == 1

    # The recovery of the replica creates the view.
    node.query("SYSTEM RECONNECT ZOOKEEPER")
    assert_eq_with_retry(
        node, f"EXISTS TABLE {db}.mv", "1", retry_count=120, sleep_time=0.5
    )
    assert get_inner_tables(db) == inner_tables
    node.query(f"DROP DATABASE {db} SYNC")


def connect_to_postgres(database, replication=False):
    return get_postgres_conn(
        ip=cluster.postgres_ip,
        port=cluster.postgres_port,
        database=True,
        database_name=database,
        replication=replication,
    )


@contextmanager
def postgres_table(db):
    """The table is in its own PostgreSQL database, so what a failed test leaves there does not break the next one."""
    with closing(connect_to_postgres("postgres")) as admin_conn:
        admin_conn.cursor().execute(f"CREATE DATABASE {db}")
        with closing(connect_to_postgres(db)) as conn:
            cursor = conn.cursor()
            create_postgres_table(cursor, "test_table")
            cursor.execute(
                "INSERT INTO test_table SELECT i, i FROM generate_series(1, 3) AS i"
            )
            yield cursor
        admin_conn.cursor().execute(f"DROP DATABASE {db} WITH (FORCE)")


def materialized_postgresql(db, settings=""):
    return (
        "(key Int32, value Int32) ENGINE = MaterializedPostgreSQL("
        f"'{cluster.postgres_ip}:{cluster.postgres_port}', '{db}', 'test_table', 'postgres', '{pg_pass}') "
        f"ORDER BY key {settings}"
    )


def get_postgres_objects(cursor):
    cursor.execute(
        "SELECT 'publication' FROM pg_publication UNION ALL "
        "SELECT slot_name::text FROM pg_replication_slots WHERE database = current_database() ORDER BY 1"
    )
    return [row[0] for row in cursor.fetchall()]


def check_replication(db, cursor):
    query = f"SELECT count() FROM {db}.pg"
    assert_eq_with_retry(node, query, "3")
    cursor.execute("INSERT INTO test_table VALUES (4, 4)")
    assert_eq_with_retry(node, query, "4", retry_count=120, sleep_time=0.5)


def test_materialized_postgresql(started_cluster):
    db = create_database()
    # The setting allows several tables over one PostgreSQL table. They share the publication.
    definition = materialized_postgresql(
        db,
        "SETTINGS materialized_postgresql_use_unique_replication_consumer_identifier = 1",
    )
    create_query = f"CREATE TABLE {db}.pg {definition}"

    with postgres_table(db) as cursor:
        check_create_fails(db, "pg", create_query, suffix=".sql")
        check_tables(db, [])
        assert get_postgres_objects(cursor) == []

        node.query(create_query)
        check_replication(db, cursor)
        assert (
            node.query(
                f"SELECT count() FROM system.tables WHERE database = '{db}' AND name LIKE '%_nested'"
            )
            == "1\n"
        )

        # A failed CREATE of a second table keeps what the first one uses.
        objects = get_postgres_objects(cursor)
        check_create_fails(
            db, "pg2", f"CREATE TABLE {db}.pg2 {definition}", suffix=".sql"
        )
        assert get_postgres_objects(cursor) == objects
        cursor.execute("INSERT INTO test_table VALUES (5, 5)")
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM {db}.pg",
            "5",
            retry_count=120,
            sleep_time=0.5,
        )

        node.query(f"DROP DATABASE {db} SYNC")
        assert get_postgres_objects(cursor) == []


def test_materialized_postgresql_user_managed_slot(started_cluster):
    db = create_database()

    with postgres_table(db) as cursor:
        replication_connections = [
            connect_to_postgres(db, replication=True) for _ in range(2)
        ]
        # The snapshot is valid until the next command of its connection.
        snapshot = create_replication_slot(replication_connections[0], "user_slot")
        create_replication_slot(replication_connections[1], "user_slot_tmp")
        slots = ["user_slot", "user_slot_tmp"]

        definition = materialized_postgresql(
            db,
            "SETTINGS materialized_postgresql_replication_slot = 'user_slot', "
            f"materialized_postgresql_snapshot = '{snapshot}'",
        )
        create_query = f"CREATE TABLE {db}.pg {definition}"
        check_create_fails(db, "pg", create_query, suffix=".sql")
        check_tables(db, [])
        assert get_postgres_objects(cursor) == slots

        node.query(create_query)
        check_replication(db, cursor)

        node.query(f"DROP DATABASE {db} SYNC")
        assert get_postgres_objects(cursor) == slots

        for connection in replication_connections:
            connection.close()
        for slot in slots:
            drop_replication_slot(cursor.connection, slot)


def test_materialized_postgresql_existing_nested_table(started_cluster):
    db = create_database()
    table_uuid = str(uuid.uuid4())
    nested_table = f"{table_uuid}_nested"
    node.query(
        f"CREATE TABLE {db}.`{nested_table}` (key Int32, value Nullable(Int32), "
        "_sign Int8 MATERIALIZED 1, _version UInt64 MATERIALIZED 1) "
        "ENGINE = ReplacingMergeTree(_version) ORDER BY key"
    )
    create_query = (
        f"CREATE TABLE {db}.pg UUID '{table_uuid}' {materialized_postgresql(db)}"
    )

    with postgres_table(db) as cursor:
        check_create_fails(db, "pg", create_query, suffix=".sql")
        check_tables(db, [nested_table])
        assert get_postgres_objects(cursor) == []

        # After a successful CREATE the nested table belongs to the table, whoever created it.
        node.query(create_query)
        check_replication(db, cursor)
        node.query(f"DROP TABLE {db}.pg SYNC")
        check_tables(db, [])
        assert get_postgres_objects(cursor) == []

    node.query(f"DROP DATABASE {db} SYNC")
