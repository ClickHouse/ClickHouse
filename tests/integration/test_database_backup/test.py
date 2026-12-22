import pytest

from helpers.cluster import ClickHouseCluster
from helpers.s3_tools import list_s3_objects

cluster = ClickHouseCluster(__file__)

instance = cluster.add_instance(
    "instance",
    main_configs=["configs/backups.xml"],
    stay_alive=True,
    with_minio=True,
)

# `test_database_backup_metadata_with_quoted_locator_loads_on_restart` rewrites a database metadata file
# in place, and such a file only exists when the metadata lives on the local disk, so that test runs on an
# instance which keeps the local database disk.
instance_local_metadata = cluster.add_instance(
    "instance_local_metadata",
    main_configs=["configs/backups.xml"],
    stay_alive=True,
    with_minio=True,
    with_remote_database_disk=False,
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def cleanup_backup_files(instance):
    instance.exec_in_container(["bash", "-c", "rm -rf /backups/"])
    instance.exec_in_container(["bash", "-c", "rm -rf /local_plain/"])

    minio = cluster.minio_client
    s3_objects = list_s3_objects(minio, cluster.minio_bucket, prefix="")
    for s3_object in s3_objects:
        minio.remove_object(cluster.minio_bucket, s3_object)


@pytest.mark.parametrize(
    "backup_destination",
    [
        "File('test_database_backup_file')",
        "Disk('backup_disk_local', 'test_database_backup')",
        "Disk('backup_disk_s3_plain', 'test_database_backup')",
        "Disk('backup_disk_object_storage_local_plain', 'test_database_backup')",
    ],
)
def test_database_backup_database(backup_destination):
    cleanup_backup_files(instance)

    instance.query(
        f"""
        DROP DATABASE IF EXISTS test_database;
        DROP DATABASE IF EXISTS test_database_backup;

        CREATE DATABASE test_database;

        CREATE TABLE test_database.test_table_1 (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table_1 VALUES (0, 'test_database.test_table_1');

        CREATE TABLE test_database.test_table_2 (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table_2 VALUES (0, 'test_database.test_table_2');

        CREATE TABLE test_database.test_table_3 (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table_3 VALUES (0, 'test_database.test_table_3');

        BACKUP DATABASE test_database TO {backup_destination};
        CREATE DATABASE test_database_backup ENGINE = Backup('test_database', {backup_destination});
    """
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table_1")
        == "0\ttest_database.test_table_1\n"
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table_2")
        == "0\ttest_database.test_table_2\n"
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table_3")
        == "0\ttest_database.test_table_3\n"
    )

    instance.restart_clickhouse()

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table_1")
        == "0\ttest_database.test_table_1\n"
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table_2")
        == "0\ttest_database.test_table_2\n"
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table_3")
        == "0\ttest_database.test_table_3\n"
    )

    instance.query("DROP DATABASE test_database_backup")
    instance.query("DROP DATABASE test_database")
    cleanup_backup_files(instance)


@pytest.mark.parametrize(
    "backup_destination",
    [
        "File('test_table_backup_file')",
        "Disk('backup_disk_local', 'test_table_backup')",
        "Disk('backup_disk_s3_plain', 'test_table_backup')",
        "Disk('backup_disk_object_storage_local_plain', 'test_table_backup')",
    ],
)
def test_database_backup_table(backup_destination):
    cleanup_backup_files(instance)

    instance.query(
        f"""
        DROP DATABASE IF EXISTS test_database;
        DROP DATABASE IF EXISTS test_table_backup;

        CREATE DATABASE test_database;

        CREATE TABLE test_database.test_table (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table VALUES (0, 'test_database.test_table');

        BACKUP TABLE test_database.test_table TO {backup_destination};
        CREATE DATABASE test_table_backup ENGINE = Backup('test_database', {backup_destination});
    """
    )

    assert (
        instance.query("SELECT id, value FROM test_table_backup.test_table")
        == "0\ttest_database.test_table\n"
    )

    instance.restart_clickhouse()

    assert (
        instance.query("SELECT id, value FROM test_table_backup.test_table")
        == "0\ttest_database.test_table\n"
    )

    instance.query("DROP DATABASE test_table_backup")
    instance.query("DROP DATABASE test_database")
    cleanup_backup_files(instance)


@pytest.mark.parametrize(
    "backup_destination",
    [
        "Disk('backup_disk_s3_plain', 'test_database_backup')",
    ],
)
def test_multiple_databases_from_same_backup(backup_destination):
    # Written by @orloffv in https://github.com/ClickHouse/ClickHouse/pull/83220
    # Regression test for https://github.com/ClickHouse/ClickHouse/issues/83219
    cleanup_backup_files(instance)

    instance.query(
        f"""
        DROP DATABASE IF EXISTS test_database SYNC;
        DROP DATABASE IF EXISTS test_database_backup_1 SYNC;
        DROP DATABASE IF EXISTS test_database_backup_2 SYNC;

        CREATE DATABASE test_database;

        CREATE TABLE test_database.test_table (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table VALUES (1, 'from_backup');

        BACKUP DATABASE test_database TO {backup_destination};

        CREATE DATABASE test_database_backup_1 ENGINE=Backup('test_database', {backup_destination});
        CREATE DATABASE test_database_backup_2 ENGINE=Backup('test_database', {backup_destination});
    """
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup_1.test_table")
        == "1\tfrom_backup\n"
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup_2.test_table")
        == "1\tfrom_backup\n"
    )

    # Both databases must still read after a restart: the storage policy name is derived
    # again on every open, so it has to come out identical.
    instance.restart_clickhouse()

    assert (
        instance.query("SELECT id, value FROM test_database_backup_1.test_table")
        == "1\tfrom_backup\n"
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup_2.test_table")
        == "1\tfrom_backup\n"
    )

    instance.query("DROP DATABASE IF EXISTS test_database_backup_1 SYNC")
    instance.query("DROP DATABASE IF EXISTS test_database_backup_2 SYNC")
    instance.query("DROP DATABASE IF EXISTS test_database SYNC")
    cleanup_backup_files(instance)


@pytest.mark.parametrize(
    "backup_destination",
    [
        "File('test_database_backup_file')",
        "Disk('backup_disk_local', 'test_database_backup')",
        "Disk('backup_disk_s3_plain', 'test_database_backup')",
        "Disk('backup_disk_object_storage_local_plain', 'test_database_backup')",
    ],
)
def test_database_backup_unavailable_but_server_starts(backup_destination):
    # Regression test for https://github.com/ClickHouse/ClickHouse/issues/83187
    # When a Backup database refers to a backup that became unavailable (e.g. the backup
    # files were deleted or the underlying storage is inaccessible), the server must still
    # start. The Backup database is loaded without any tables.
    cleanup_backup_files(instance)

    instance.query(
        f"""
        DROP DATABASE IF EXISTS test_database SYNC;
        DROP DATABASE IF EXISTS test_database_backup SYNC;

        CREATE DATABASE test_database;

        CREATE TABLE test_database.test_table (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table VALUES (0, 'test_database.test_table');

        BACKUP DATABASE test_database TO {backup_destination};
        CREATE DATABASE test_database_backup ENGINE = Backup('test_database', {backup_destination});
    """
    )

    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table")
        == "0\ttest_database.test_table\n"
    )

    # Make the backup unavailable and restart the server.
    cleanup_backup_files(instance)
    instance.restart_clickhouse()

    # The server must start despite the unavailable backup.
    assert instance.query("SELECT 1") == "1\n"

    # The Backup database is still attached, but loaded without any tables.
    assert (
        instance.query(
            "SELECT name FROM system.databases WHERE name = 'test_database_backup'"
        )
        == "test_database_backup\n"
    )
    assert (
        instance.query(
            "SELECT count() FROM system.tables WHERE database = 'test_database_backup'"
        )
        == "0\n"
    )

    # The original (non-backup) database is unaffected by the unavailable backup.
    assert (
        instance.query("SELECT id, value FROM test_database.test_table")
        == "0\ttest_database.test_table\n"
    )

    instance.query("DROP DATABASE IF EXISTS test_database_backup SYNC")
    instance.query("DROP DATABASE IF EXISTS test_database SYNC")
    cleanup_backup_files(instance)


def test_database_backup_created_again_at_same_path_loads_without_tables():
    # A `Backup` database reads only the backup it was created over. A backup created again at the same path is
    # another backup: after a restart the server starts, and the database is loaded without tables.
    cleanup_backup_files(instance)

    instance.query(
        """
        DROP DATABASE IF EXISTS test_database SYNC;
        DROP DATABASE IF EXISTS test_database_backup SYNC;

        CREATE DATABASE test_database;

        CREATE TABLE test_database.test_table (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table VALUES (0, 'test_database.test_table');

        BACKUP DATABASE test_database TO File('test_database_backup_file');
        CREATE DATABASE test_database_backup ENGINE = Backup('test_database', File('test_database_backup_file'));
    """
    )

    # The backup is unchanged: the database loads with its tables.
    instance.restart_clickhouse()
    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table")
        == "0\ttest_database.test_table\n"
    )

    cleanup_backup_files(instance)
    instance.query("BACKUP DATABASE test_database TO File('test_database_backup_file')")
    instance.restart_clickhouse()

    assert instance.query("SELECT 1") == "1\n"
    assert (
        instance.query(
            "SELECT count() FROM system.tables WHERE database = 'test_database_backup'"
        )
        == "0\n"
    )
    assert instance.contains_in_log("BACKUP_METADATA_MISMATCH")

    instance.query("DROP DATABASE IF EXISTS test_database_backup SYNC")
    instance.query("DROP DATABASE IF EXISTS test_database SYNC")
    cleanup_backup_files(instance)


def test_database_backup_with_unavailable_base_backup_or_definition_but_server_starts():
    # Regression test for https://github.com/ClickHouse/ClickHouse/issues/141239
    # A `Backup` database whose backup opens at startup, but whose base backup or a table definition cannot be
    # read, must not keep the server from starting, and must not show its tables empty: it is loaded without tables.
    # A database created by a server that pins the backups opens its whole chain at startup to compare the pin, so
    # the base backup cases are checked on databases without the pin, as a server older than the pin created them.
    #
    # Their metadata files are rewritten in place, so this runs on the instance whose metadata is a file on the
    # local disk rather than an object on a remote database disk.
    instance = instance_local_metadata

    cleanup_backup_files(instance)

    instance.query(
        """
        DROP DATABASE IF EXISTS test_database SYNC;
        DROP DATABASE IF EXISTS definition_in_base SYNC;
        DROP DATABASE IF EXISTS parts_in_base SYNC;
        DROP DATABASE IF EXISTS definition_missing SYNC;

        CREATE DATABASE test_database;
        CREATE TABLE test_database.unchanged (x UInt64) ENGINE=MergeTree ORDER BY x;
        CREATE TABLE test_database.altered (x UInt64) ENGINE=MergeTree ORDER BY x;
        -- A merge would move the first part of `altered` into the incremental backup too.
        SYSTEM STOP MERGES test_database.altered;
        INSERT INTO test_database.unchanged SELECT number FROM numbers(10);
        INSERT INTO test_database.altered SELECT number FROM numbers(10);

        BACKUP TABLE test_database.unchanged TO File('base_unchanged');
        BACKUP TABLE test_database.altered TO File('base_altered');

        INSERT INTO test_database.unchanged SELECT number FROM numbers(10, 5);
        ALTER TABLE test_database.altered ADD COLUMN y UInt64 DEFAULT 0;
        INSERT INTO test_database.altered SELECT number, 1 FROM numbers(10, 5);

        -- The definition of `unchanged` is stored only in its base backup.
        BACKUP TABLE test_database.unchanged TO File('inc_unchanged') SETTINGS base_backup = File('base_unchanged');
        -- The definition of `altered` is stored in the incremental backup, its first part only in the base backup.
        BACKUP TABLE test_database.altered TO File('inc_altered') SETTINGS base_backup = File('base_altered');
        BACKUP DATABASE test_database TO File('full');

        CREATE DATABASE definition_in_base ENGINE = Backup('test_database', File('inc_unchanged'));
        CREATE DATABASE parts_in_base ENGINE = Backup('test_database', File('inc_altered'));
        CREATE DATABASE definition_missing ENGINE = Backup('test_database', File('full'));
    """
    )

    def tables_and_rows():
        return instance.query(
            "SELECT database, name, total_rows FROM system.tables "
            "WHERE database IN ('definition_in_base', 'parts_in_base', 'definition_missing') ORDER BY database, name"
        )

    expected = (
        "definition_in_base\tunchanged\t15\n"
        "definition_missing\taltered\t15\n"
        "definition_missing\tunchanged\t15\n"
        "parts_in_base\taltered\t15\n"
    )
    assert tables_and_rows() == expected

    # The definition of `unchanged` in the full backup goes missing, so only `altered` would be readable there.
    moves = [
        ("/backups/base_unchanged", "/backups/base_unchanged.moved"),
        ("/backups/base_altered", "/backups/base_altered.moved"),
        (
            "/backups/full/metadata/test_database/unchanged.sql",
            "/backups/full/unchanged.sql.moved",
        ),
    ]

    instance.stop_clickhouse()
    for database, backup in [
        ("definition_in_base", "inc_unchanged"),
        ("parts_in_base", "inc_altered"),
    ]:
        instance.exec_in_container(
            [
                "bash",
                "-c",
                f"cat > /var/lib/clickhouse/metadata/{database}.sql <<'SQL'\n"
                f"ATTACH DATABASE {database}\n"
                f"ENGINE = Backup('test_database', File('{backup}'))\n"
                "SQL\n",
            ],
            user="root",
        )
    for source, destination in moves:
        instance.exec_in_container(["mv", source, destination])
    instance.start_clickhouse()

    for database in ["definition_in_base", "parts_in_base"]:
        assert "backup_metadata_sha256" not in instance.query(
            f"SHOW CREATE DATABASE {database} FORMAT TSVRaw"
        )

    # Each of the three databases is loaded without tables.
    assert tables_and_rows() == ""
    assert (
        instance.query(
            "SELECT name FROM system.databases "
            "WHERE name IN ('definition_in_base', 'parts_in_base', 'definition_missing') ORDER BY name"
        )
        == "definition_in_base\ndefinition_missing\nparts_in_base\n"
    )

    # Once the files are back, a restart loads the tables again.
    instance.stop_clickhouse()
    for source, destination in moves:
        instance.exec_in_container(["mv", destination, source])
    instance.start_clickhouse()

    assert tables_and_rows() == expected

    instance.query("DROP DATABASE definition_in_base SYNC")
    instance.query("DROP DATABASE parts_in_base SYNC")
    instance.query("DROP DATABASE definition_missing SYNC")
    instance.query("DROP DATABASE test_database SYNC")
    cleanup_backup_files(instance)


def test_database_backup_metadata_with_quoted_locator_loads_on_restart():
    # Regression test for https://github.com/ClickHouse/ClickHouse/issues/118349
    # An older server regenerated the definition of a `Backup` database with the locator quoted into a
    # string literal, and `ALTER DATABASE ... MODIFY COMMENT` wrote that back into `metadata/<db>.sql`.
    # The next start replays the stored full `ATTACH DATABASE ... ENGINE = Backup(...)` statement, which
    # is neither the short `ATTACH` nor a force-restore load, so it has to accept that form on its own.
    #
    # The metadata file is rewritten in place here, so this runs on the instance whose metadata is a file
    # on the local disk rather than an object on a remote database disk.
    instance = instance_local_metadata

    cleanup_backup_files(instance)

    instance.query(
        """
        DROP DATABASE IF EXISTS test_database SYNC;
        DROP DATABASE IF EXISTS test_database_backup SYNC;

        CREATE DATABASE test_database;

        CREATE TABLE test_database.test_table (id UInt64, value String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO test_database.test_table VALUES (0, 'test_database.test_table');

        BACKUP DATABASE test_database TO File('test_database_backup_file');
        CREATE DATABASE test_database_backup ENGINE = Backup('test_database', File('test_database_backup_file'));
    """
    )
    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table")
        == "0\ttest_database.test_table\n"
    )

    # The metadata file exactly as a pre-fix server left it after a comment change.
    instance.stop_clickhouse()
    metadata = (
        "ATTACH DATABASE test_database_backup\n"
        "ENGINE = Backup('test_database', 'File(\\'test_database_backup_file\\')')\n"
        "COMMENT 'written by an older server'\n"
    )
    instance.exec_in_container(
        [
            "bash",
            "-c",
            "cat > /var/lib/clickhouse/metadata/test_database_backup.sql <<'SQL'\n"
            + metadata
            + "SQL\n",
        ],
        user="root",
    )
    assert "'File(\\'test_database_backup_file\\')'" in instance.exec_in_container(
        ["cat", "/var/lib/clickhouse/metadata/test_database_backup.sql"]
    )
    instance.start_clickhouse()

    # The server started and the database loaded with its tables and comment.
    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table")
        == "0\ttest_database.test_table\n"
    )
    assert (
        instance.query(
            "SELECT comment FROM system.databases WHERE name = 'test_database_backup'"
        )
        == "written by an older server\n"
    )
    # The definition is regenerated with the locator as the function it is.
    assert (
        "ENGINE = Backup('test_database', File('test_database_backup_file'))"
        in instance.query("SHOW CREATE DATABASE test_database_backup FORMAT TSVRaw")
    )

    # A comment change on this server writes the function form, and that survives a restart too.
    instance.query(
        "ALTER DATABASE test_database_backup MODIFY COMMENT 'written by this server'"
    )
    instance.restart_clickhouse()
    assert (
        instance.query("SELECT id, value FROM test_database_backup.test_table")
        == "0\ttest_database.test_table\n"
    )
    assert (
        instance.query(
            "SELECT comment FROM system.databases WHERE name = 'test_database_backup'"
        )
        == "written by this server\n"
    )

    # The definition of a database an older server created has no `backup_metadata_sha256`. Its backup restores, and the
    # restored database pins the backup it opens with the rights of the user who restores it.
    assert "backup_metadata_sha256" not in instance.query(
        "SHOW CREATE DATABASE test_database_backup FORMAT TSVRaw"
    )
    instance.query(
        "BACKUP DATABASE test_database_backup TO File('test_database_backup_definition')"
    )
    instance.query(
        "RESTORE DATABASE test_database_backup AS test_database_restored FROM File('test_database_backup_definition')"
    )
    assert (
        instance.query("SELECT id, value FROM test_database_restored.test_table")
        == "0\ttest_database.test_table\n"
    )
    assert "SETTINGS backup_metadata_sha256 = '" in instance.query(
        "SHOW CREATE DATABASE test_database_restored FORMAT TSVRaw"
    )

    # The other way round is refused: the existing database has no pin, so it can read other backups.
    instance.query(
        "BACKUP DATABASE test_database_restored TO File('test_database_backup_pinned_definition')"
    )
    error = instance.query_and_get_error(
        "RESTORE DATABASE test_database_restored AS test_database_backup FROM File('test_database_backup_pinned_definition')"
    )
    assert "CANNOT_RESTORE_DATABASE" in error and "The database has a different definition" in error

    instance.query("DROP DATABASE test_database_restored SYNC")
    instance.query("DROP DATABASE test_database_backup SYNC")
    instance.query("DROP DATABASE test_database SYNC")
