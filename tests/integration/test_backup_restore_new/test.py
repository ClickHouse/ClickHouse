from dataclasses import dataclass
import glob
import os.path
import random
import re
import sys
import uuid
from pathlib import PurePosixPath
from typing import Dict
from datetime import datetime

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry, wait_condition

script_dir = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/backups_disk.xml", "configs/allow_concurrent_backups.xml"],
    user_configs=["configs/zookeeper_retries.xml"],
    external_dirs=["/backups/"],
)
instance_with_short_timeout = cluster.add_instance(
    "instance_with_short_timeout",
    main_configs=["configs/backups_disk.xml"],
    user_configs=["configs/max_execution_time.xml"],
    external_dirs=["/backups/"],
)


def create_and_fill_table(engine="MergeTree", n=100):
    if engine == "MergeTree":
        engine = "MergeTree ORDER BY y PARTITION BY x%10"
    instance.query("CREATE DATABASE test")
    instance.query(f"CREATE TABLE test.table(x UInt32, y String) ENGINE={engine}")
    instance.query(
        f"INSERT INTO test.table SELECT number, toString(number) FROM numbers({n})"
    )


def format_settings(settings):
    if not settings:
        return ""

    def vstr(v):
        return "'" + v + "'" if type(v) == str else str(v)

    return "SETTINGS " + ",".join(f"{k}={vstr(v)}" for k, v in settings.items())


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup_after_test():
    try:
        yield
    finally:
        # Tables left by a failed test can depend on tables in another database.
        drop_settings = {"check_table_dependencies": 0}
        instance.query("DROP DATABASE IF EXISTS test", settings=drop_settings)
        instance.query("DROP DATABASE IF EXISTS test2", settings=drop_settings)
        instance.query("DROP DATABASE IF EXISTS test3", settings=drop_settings)
        instance.query("DROP DATABASE IF EXISTS restored", settings=drop_settings)
        instance.query("DROP TABLE IF EXISTS default.mv_1")
        instance.query("DROP USER IF EXISTS u1, u2, u3")
        instance.query("DROP ROLE IF EXISTS r1, r2")
        instance.query("DROP SETTINGS PROFILE IF EXISTS prof1")
        instance.query("DROP ROW POLICY IF EXISTS rowpol1 ON test.table")
        instance.query("DROP ROW POLICY IF EXISTS rowpol1 ON test.*")
        instance.query("DROP QUOTA IF EXISTS q1")
        instance.query("DROP FUNCTION IF EXISTS two_and_half")
        instance.query("DROP FUNCTION IF EXISTS linear_equation")
        instance.query("DROP FUNCTION IF EXISTS parity_str")


backup_id_counter = 0


def new_backup_name():
    global backup_id_counter
    backup_id_counter += 1
    return f"Disk('backups', '{backup_id_counter}/')"


def get_path_to_backup(backup_name):
    name = backup_name.split(",")[1].strip("')/ ")
    return os.path.join(instance.cluster.instances_dir, "backups", name)


def read_backup_metadata(backup_name):
    with open(os.path.join(get_path_to_backup(backup_name), ".backup")) as f:
        return f.read()


def find_files_in_backup_folder(backup_name):
    path = get_path_to_backup(backup_name)
    files = [f for f in glob.glob(path + "/**", recursive=True) if os.path.isfile(f)]
    files += [f for f in glob.glob(path + "/.**", recursive=True) if os.path.isfile(f)]
    return files


session_id_counter = 0


def new_session_id():
    global session_id_counter
    session_id_counter += 1
    return "Session #" + str(session_id_counter)


def has_mutation_in_backup(mutation_id, backup_name, database, table):
    return os.path.exists(
        os.path.join(
            get_path_to_backup(backup_name),
            f"data/{database}/{table}/mutations/{mutation_id}.txt",
        )
    )


def get_events_for_query(query_id: str) -> Dict[str, int]:
    events = TSV(
        instance.query(
            f"""
            SYSTEM FLUSH LOGS;

            WITH arrayJoin(ProfileEvents) as pe
            SELECT pe.1, pe.2
            FROM system.query_log
            WHERE query_id = '{query_id}' AND type = 'QueryFinish'
            """
        )
    )
    result = {
        event: int(value)
        for event, value in [line.split("\t") for line in events.lines]
    }
    result["query_id"] = query_id
    return result


@dataclass
class BackupInfo:
    name: str
    id: int
    start_time: datetime
    end_time: datetime
    status: str
    error: str
    num_files: int
    total_size: int
    num_entries: int
    uncompressed_size: int
    compressed_size: int
    files_read: int
    bytes_read: int


def get_backup_info_from_system_backups(by_id=None, by_name=None):
    where_condition = "1"
    if by_id:
        where_condition = f"id = '{by_id}'"
    elif by_name:
        where_condition = f"name = '{by_name}'"

    [
        name,
        id,
        start_time,
        end_time,
        status,
        error,
        num_files,
        total_size,
        num_entries,
        uncompressed_size,
        compressed_size,
        files_read,
        bytes_read,
    ] = (
        instance.query(
            f"SELECT name, id, start_time, end_time, status, error, num_files, total_size, num_entries, uncompressed_size, compressed_size, files_read, bytes_read "
            f"FROM system.backups WHERE {where_condition} LIMIT 1"
        )
        .strip("\n")
        .split("\t")
    )

    num_files = int(num_files)
    total_size = int(total_size)
    num_entries = int(num_entries)
    uncompressed_size = int(uncompressed_size)
    compressed_size = int(compressed_size)
    files_read = int(files_read)
    bytes_read = int(bytes_read)

    return BackupInfo(
        name=name,
        id=id,
        start_time=start_time,
        end_time=end_time,
        status=status,
        error=error,
        num_files=num_files,
        total_size=total_size,
        num_entries=num_entries,
        uncompressed_size=uncompressed_size,
        compressed_size=compressed_size,
        files_read=files_read,
        bytes_read=bytes_read,
    )


@pytest.mark.parametrize(
    "engine", ["MergeTree", "Log", "TinyLog", "StripeLog", "Memory"]
)
def test_restore_table(engine):
    backup_name = new_backup_name()
    create_and_fill_table(engine=engine)

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


@pytest.mark.parametrize(
    "engine", ["MergeTree", "Log", "TinyLog", "StripeLog", "Memory"]
)
def test_restore_empty_table(engine):
    backup_name = new_backup_name()
    create_and_fill_table(engine=engine, n=0)

    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("DROP TABLE test.table")

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count() FROM test.table") == "0\n"


def test_restore_empty_memory_table_failpoint():
    backup_name = new_backup_name()
    create_and_fill_table(engine="Memory", n=0)

    instance.query("SYSTEM ENABLE FAILPOINT backup_add_empty_memory_table")
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")
    instance.query("SYSTEM DISABLE FAILPOINT backup_add_empty_memory_table")

    instance.query("DROP TABLE test.table")

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count() FROM test.table") == "0\n"


def test_restore_materialized_view_with_definer():
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.test_table (s String) ENGINE = MergeTree ORDER BY s"
    )
    instance.query("CREATE USER u1")
    instance.query("GRANT SELECT ON *.* TO u1")
    instance.query("GRANT INSERT ON *.* TO u1")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.test_mv_1 (s String)
        ENGINE = MergeTree ORDER BY s
        DEFINER = u1 SQL SECURITY DEFINER
        AS SELECT * FROM test.test_table
        """
    )

    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test TO {backup_name}")
    instance.query("DROP DATABASE test")
    instance.query("DROP USER u1")

    instance.query(f"RESTORE DATABASE test FROM {backup_name}")


@pytest.mark.parametrize(
    "engine", ["MergeTree", "Log", "TinyLog", "StripeLog", "Memory"]
)
def test_restore_table_into_existing_table(engine):
    backup_name = new_backup_name()
    create_and_fill_table(engine=engine)

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    expected_error = "already contains some data"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE TABLE test.table FROM {backup_name}"
    )

    instance.query(
        f"RESTORE TABLE test.table FROM {backup_name} SETTINGS structure_only=true"
    )
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    instance.query(
        f"RESTORE TABLE test.table FROM {backup_name} SETTINGS allow_non_empty_tables=true"
    )
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "200\t9900\n"


def test_restore_table_under_another_name():
    backup_name = new_backup_name()
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert instance.query("EXISTS test.table2") == "0\n"

    instance.query(f"RESTORE TABLE test.table AS test.table2 FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table2") == "100\t4950\n"


def test_backup_table_under_another_name():
    backup_name = new_backup_name()
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table AS test.table2 TO {backup_name}")

    assert instance.query("EXISTS test.table2") == "0\n"

    instance.query(f"RESTORE TABLE test.table2 FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table2") == "100\t4950\n"


def test_materialized_view_select_1():
    backup_name = new_backup_name()
    instance.query(
        "CREATE MATERIALIZED VIEW mv_1(x UInt8) ENGINE=MergeTree ORDER BY tuple() POPULATE AS SELECT 1 AS x"
    )

    instance.query(f"BACKUP TABLE mv_1 TO {backup_name}")
    instance.query("DROP TABLE mv_1")
    instance.query(f"RESTORE TABLE mv_1 FROM {backup_name}")

    assert instance.query("SELECT * FROM mv_1") == "1\n"
    instance.query("DROP TABLE mv_1")


def test_incremental_backup():
    backup_name = new_backup_name()
    incremental_backup_name = new_backup_name()
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("INSERT INTO test.table VALUES (65, 'a'), (66, 'b')")

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "102\t5081\n"
    instance.query(
        f"BACKUP TABLE test.table TO {incremental_backup_name} SETTINGS base_backup = {backup_name}"
    )

    instance.query(
        f"RESTORE TABLE test.table AS test.table2 FROM {incremental_backup_name}"
    )
    assert instance.query("SELECT count(), sum(x) FROM test.table2") == "102\t5081\n"


def test_incremental_backup_after_settings_change():
    def get_table_ddl(tablename: str):
        """
        Return single-line DDL
        """
        ddl = instance.query(
            f"SELECT create_table_query FROM system.tables WHERE name = '{tablename}' AND database = 'test' SETTINGS show_table_uuid_in_table_create_query_if_not_nil=1, show_create_query_identifier_quoting_rule='when_necessary', show_create_query_identifier_quoting_style='Backticks'"
        )
        return re.sub(
            r"[\\\n]", "", ddl
        )  # remove quoted backslash and the last end of line, the same format in test/table.sql file in a backup

    backup_name = new_backup_name()
    increment_backup_name = new_backup_name()
    increment_backup_name2 = new_backup_name()
    create_and_fill_table(n=1)

    assert instance.query("SELECT count(), sum(x) FROM test.table") == TSV([["1", "0"]])
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    metadata_path = os.path.join(
        get_path_to_backup(backup_name), "metadata/test/table.sql"
    )

    with open(metadata_path) as metadata:
        ddl = metadata.read()

        assert ddl == get_table_ddl("table")

    instance.query("ALTER TABLE test.table ADD COLUMN new_col String")

    instance.query(
        f"BACKUP TABLE test.table TO {increment_backup_name} SETTINGS base_backup = {backup_name}"
    )

    increment_backup_metadata_path = os.path.join(
        get_path_to_backup(increment_backup_name), "metadata/test/table.sql"
    )

    with open(increment_backup_metadata_path) as metadata:
        ddl = metadata.read()
        assert ddl == get_table_ddl("table")

    instance.query(
        "ALTER TABLE test.table MODIFY SETTING non_replicated_deduplication_window = 0"
    )

    instance.query(
        f"BACKUP TABLE test.table TO {increment_backup_name2} SETTINGS base_backup = {increment_backup_name}"
    )

    increment_backup_metadata_path2 = os.path.join(
        get_path_to_backup(increment_backup_name2), "metadata/test/table.sql"
    )

    with open(increment_backup_metadata_path2) as metadata:
        ddl = metadata.read()
        # If checksums for the first part of the files are equal only the diff will be written
        assert ddl == ", non_replicated_deduplication_window = 0"


def test_increment_backup_without_changes():
    backup_name = new_backup_name()
    incremental_backup_name = new_backup_name()

    create_and_fill_table(n=1)
    assert instance.query("SELECT count(), sum(x) FROM test.table") == TSV([["1", "0"]])

    # prepare first backup without base_backup
    id_backup = instance.query(f"BACKUP TABLE test.table TO {backup_name}").split("\t")[
        0
    ]
    backup_info = get_backup_info_from_system_backups(by_id=id_backup)

    assert backup_info.status == "BACKUP_CREATED"
    assert backup_info.error == ""
    assert backup_info.num_files > 0
    assert backup_info.total_size > 0
    assert backup_info.start_time < backup_info.end_time
    assert (
        0 < backup_info.num_entries and backup_info.num_entries <= backup_info.num_files
    )
    assert backup_info.uncompressed_size > 0
    assert backup_info.compressed_size == backup_info.uncompressed_size

    # create second backup without changes based on the first one
    id_backup2 = instance.query(
        f"BACKUP TABLE test.table TO {incremental_backup_name} SETTINGS base_backup = {backup_name}"
    ).split("\t")[0]

    backup2_info = get_backup_info_from_system_backups(by_id=id_backup2)

    assert backup2_info.status == "BACKUP_CREATED"
    assert backup2_info.error == ""
    assert backup2_info.num_files == backup_info.num_files
    assert backup2_info.total_size == backup_info.total_size
    assert backup2_info.start_time > backup_info.end_time
    assert backup2_info.start_time < backup2_info.end_time
    assert backup2_info.num_entries == 0
    assert backup2_info.uncompressed_size > 0
    assert backup2_info.compressed_size == backup2_info.uncompressed_size

    # restore the second backup
    # we expect to see all files in the meta info of the restore and a sum of uncompressed and compressed sizes
    restore_query_id = uuid.uuid4().hex
    id_restore = instance.query(
        f"RESTORE TABLE test.table AS test.table2 FROM {incremental_backup_name}",
        query_id=restore_query_id,
    ).split("\t")[0]

    assert instance.query("SELECT count(), sum(x) FROM test.table2") == TSV(
        [["1", "0"]]
    )

    restore_info = get_backup_info_from_system_backups(by_id=id_restore)
    restore_events = get_events_for_query(restore_query_id)

    assert restore_info.status == "RESTORED"
    assert restore_info.error == ""
    assert restore_info.num_files == backup2_info.num_files
    assert restore_info.total_size == backup2_info.total_size
    assert restore_info.num_entries == backup2_info.num_entries
    assert restore_info.start_time < restore_info.end_time
    assert restore_info.uncompressed_size == backup2_info.uncompressed_size
    assert restore_info.compressed_size == backup2_info.compressed_size
    assert (
        restore_info.files_read + restore_events["RestorePartsSkippedFiles"]
        == backup2_info.num_files
    )
    assert (
        restore_info.bytes_read + restore_events["RestorePartsSkippedBytes"]
        == backup2_info.total_size
    )


@pytest.mark.timeout(1800)
def test_incremental_backup_overflow():
    if (
        instance.is_built_with_thread_sanitizer()
        or instance.is_built_with_memory_sanitizer()
        or instance.is_built_with_address_sanitizer()
    ):
        pytest.skip("The test is slow in builds with sanitizer")

    backup_name = new_backup_name()
    incremental_backup_name = new_backup_name()

    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.table(y String CODEC(NONE)) ENGINE=MergeTree ORDER BY tuple()"
    )
    # Create a column of 4GB+10K
    instance.query(
        "INSERT INTO test.table SELECT toString(repeat('A', 1024)) FROM numbers((4*1024*1024)+10)",
        timeout=600,
    )
    # Force one part
    instance.query("OPTIMIZE TABLE test.table FINAL", timeout=600)

    # ensure that the column's size on disk is indeed greater then 4GB
    assert (
        int(
            instance.query(
                "SELECT bytes_on_disk FROM system.parts_columns WHERE active AND database = 'test' AND table = 'table' AND column = 'y'"
            )
        )
        > 4 * 1024 * 1024 * 1024
    )

    instance.query(f"BACKUP TABLE test.table TO {backup_name}")
    instance.query(
        f"BACKUP TABLE test.table TO {incremental_backup_name} SETTINGS base_backup = {backup_name}"
    )

    # And now check that incremental backup does not have any files
    assert os.listdir(os.path.join(get_path_to_backup(incremental_backup_name))) == [
        ".backup"
    ]


def test_backup_id_in_manifest():
    create_and_fill_table(n=10)

    # A custom `id` is recorded verbatim as <backup_id> in the manifest.
    backup_name = new_backup_name()
    known_id = "my_custom_backup_id"
    instance.query(f"BACKUP TABLE test.table TO {backup_name} SETTINGS id='{known_id}'")
    assert f"<backup_id>{known_id}</backup_id>" in read_backup_metadata(backup_name)

    # With no `id`, the recorded backup_id defaults to the backup UUID.
    backup_name2 = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name2}")
    manifest = read_backup_metadata(backup_name2)
    assert (
        re.search("<backup_id>(.*?)</backup_id>", manifest).group(1)
        == re.search("<uuid>(.*?)</uuid>", manifest).group(1)
    )


def test_incremental_backup_after_renaming_table():
    backup_name = new_backup_name()
    incremental_backup_name = new_backup_name()
    create_and_fill_table()

    instance.query(f"BACKUP TABLE test.table TO {backup_name}")
    instance.query("RENAME TABLE test.table TO test.table2")
    instance.query(
        f"BACKUP TABLE test.table2 TO {incremental_backup_name} SETTINGS base_backup = {backup_name}"
    )

    # Files in a base backup can be searched by checksum, so an incremental backup with a renamed table actually
    # contains only its changed metadata.
    assert (
        os.path.isdir(os.path.join(get_path_to_backup(backup_name), "metadata")) == True
    )
    assert os.path.isdir(os.path.join(get_path_to_backup(backup_name), "data")) == True
    assert (
        os.path.isdir(
            os.path.join(get_path_to_backup(incremental_backup_name), "metadata")
        )
        == True
    )
    assert (
        os.path.isdir(os.path.join(get_path_to_backup(incremental_backup_name), "data"))
        == False
    )

    instance.query("DROP TABLE test.table2")
    instance.query(f"RESTORE TABLE test.table2 FROM {incremental_backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table2") == "100\t4950\n"


def test_incremental_backup_for_log_family():
    backup_name = new_backup_name()
    create_and_fill_table(engine="Log")

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("INSERT INTO test.table VALUES (65, 'a'), (66, 'b')")

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "102\t5081\n"

    backup_name2 = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name2}")

    backup_name_inc = new_backup_name()
    instance.query(
        f"BACKUP TABLE test.table TO {backup_name_inc} SETTINGS base_backup = {backup_name}"
    )

    metadata_path = os.path.join(
        get_path_to_backup(backup_name), "metadata/test/table.sql"
    )

    metadata_path2 = os.path.join(
        get_path_to_backup(backup_name2), "metadata/test/table.sql"
    )

    metadata_path_inc = os.path.join(
        get_path_to_backup(backup_name_inc), "metadata/test/table.sql"
    )

    assert os.path.isfile(metadata_path)
    assert os.path.isfile(metadata_path2)
    assert not os.path.isfile(metadata_path_inc)
    assert os.path.getsize(metadata_path) > 0
    assert os.path.getsize(metadata_path) == os.path.getsize(metadata_path2)

    x_bin_path = os.path.join(get_path_to_backup(backup_name), "data/test/table/x.bin")
    y_bin_path = os.path.join(get_path_to_backup(backup_name), "data/test/table/y.bin")

    x_bin_path2 = os.path.join(
        get_path_to_backup(backup_name2), "data/test/table/x.bin"
    )
    y_bin_path2 = os.path.join(
        get_path_to_backup(backup_name2), "data/test/table/y.bin"
    )

    x_bin_path_inc = os.path.join(
        get_path_to_backup(backup_name_inc), "data/test/table/x.bin"
    )

    y_bin_path_inc = os.path.join(
        get_path_to_backup(backup_name_inc), "data/test/table/y.bin"
    )

    assert os.path.isfile(x_bin_path)
    assert os.path.isfile(y_bin_path)
    assert os.path.isfile(x_bin_path2)
    assert os.path.isfile(y_bin_path2)
    assert os.path.isfile(x_bin_path_inc)
    assert os.path.isfile(y_bin_path_inc)

    x_bin_size = os.path.getsize(x_bin_path)
    y_bin_size = os.path.getsize(y_bin_path)
    x_bin_size2 = os.path.getsize(x_bin_path2)
    y_bin_size2 = os.path.getsize(y_bin_path2)
    x_bin_size_inc = os.path.getsize(x_bin_path_inc)
    y_bin_size_inc = os.path.getsize(y_bin_path_inc)

    assert x_bin_size > 0
    assert y_bin_size > 0
    assert x_bin_size2 > 0
    assert y_bin_size2 > 0
    assert x_bin_size_inc > 0
    assert y_bin_size_inc > 0
    assert x_bin_size2 == x_bin_size + x_bin_size_inc
    assert y_bin_size2 == y_bin_size + y_bin_size_inc

    instance.query(f"RESTORE TABLE test.table AS test.table2 FROM {backup_name_inc}")

    assert instance.query("SELECT count(), sum(x) FROM test.table2") == "102\t5081\n"


def test_incremental_backup_append_table_def():
    backup_name = new_backup_name()
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("ALTER TABLE test.table MODIFY SETTING parts_to_throw_insert=100")

    incremental_backup_name = new_backup_name()
    instance.query(
        f"BACKUP TABLE test.table TO {incremental_backup_name} SETTINGS base_backup = {backup_name}"
    )

    instance.query("DROP TABLE test.table")
    instance.query(f"RESTORE TABLE test.table FROM {incremental_backup_name}")

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    assert "parts_to_throw_insert = 100" in instance.query(
        "SHOW CREATE TABLE test.table"
    )


def test_backup_not_found_or_already_exists():
    backup_name = new_backup_name()

    expected_error = "Backup .* not found"
    assert re.search(
        expected_error,
        instance.query_and_get_error(
            f"RESTORE TABLE test.table AS test.table2 FROM {backup_name}"
        ),
    )

    create_and_fill_table()
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    expected_error = "Backup .* already exists"
    assert re.search(
        expected_error,
        instance.query_and_get_error(f"BACKUP TABLE test.table TO {backup_name}"),
    )


def test_file_engine():
    id = uuid.uuid4()
    backup_name = f"File('/backups/file/{id}/')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query("DROP TABLE test.table")


def test_backup_to_not_yet_existing_backup_area():
    # When the configured backup area does not exist yet, BackupWriterFile creates the whole chain
    # and has to fsync all of it - a directory that exists but whose parent's entry for it was never
    # flushed does not survive a power loss.
    #
    # Load-bearing: two backups to the same area must fsync the SAME number of directories, so how
    # much already exists cannot change what gets fsynced. The second assertion pins that the equal
    # counts are the whole chain rather than a collapse to zero.
    #
    # The concurrent variant - two backups racing to create a shared intermediate directory, which
    # is what motivated syncing the ancestors instead of trusting existence - is NOT covered
    # here, and this sequential pair must not be read as covering it: a sequential pair passes even
    # under the buggy logic that synced only from "the first directory that exists" downwards.
    # Pinning the race needs a failpoint between the writer ctor's boundary sampling and its first
    # create_directories, which does not exist.
    create_and_fill_table(n=10)

    # Must match the second backups.allowed_path entry in configs/backups_disk.xml.
    AREA = "/var/lib/clickhouse/deep_backups/a/b/c"

    # A previous run leaves the chain behind - the writer removes directories it created only when
    # the backup fails - so the "creates it" arm would not create anything. Start from the state the
    # assertions are about.
    instance.exec_in_container(
        ["bash", "-c", "rm -rf /var/lib/clickhouse/deep_backups"], user="root"
    )

    # The counted pair goes to an archive on purpose: an archive is one file written directly into
    # the area, so the fsynced set is exactly the chain. A directory destination also fsyncs one
    # directory per part file, and randomized merge-tree settings vary how many.
    def backup_to(subdir, query_id, fsync=1, archive=True):
        dest = f"{AREA}/{subdir}.zip" if archive else f"{AREA}/{subdir}"
        instance.query(
            f"BACKUP TABLE test.table TO File('{dest}')"
            f" SETTINGS fsync_backup_files = {fsync}",
            query_id=query_id,
        )
        return get_events_for_query(query_id)

    # b1 creates deep_backups/a/b/c under the pre-existing /var/lib/clickhouse; b2 finds it. Both
    # fsync the area and every level above it up to /. Before the ancestor walk the writer stopped one
    # level above whatever already existed, so b1 fsynced four directories more - that was the bug.
    first = backup_to("b1", "backup_deep_first")
    second = backup_to("b2", "backup_deep_second")

    assert first["DirectorySync"] == second["DirectorySync"], (
        f"a backup that creates the area and one that finds it must fsync the same directories,"
        f" got b1={first['DirectorySync']}, b2={second['DirectorySync']}"
    )

    # ... and the equal counts must be the whole chain. Exact, not a floor: on an archive destination
    # the fsynced set is only the chain, so this pins both that it reaches / and that the walk does
    # not run past the area. Derived from the configured path rather than hard-coded.
    chain_len = len(PurePosixPath(AREA).parents) + 1
    assert second["DirectorySync"] == chain_len, (
        f"expected exactly the {chain_len} directories of {AREA} and its ancestors to be fsynced,"
        f" got {second['DirectorySync']}"
    )

    # Control: the opt-out must issue no fsyncs of either kind, so the counts above are attributable
    # to fsync_backup_files rather than to something ambient. Kept on a directory destination, the
    # shape every other case in this module uses; zero is shape-independent.
    third = backup_to("b3", "backup_deep_off", fsync=0, archive=False)
    assert (third.get("FileSync", 0), third.get("DirectorySync", 0)) == (0, 0), (
        f"fsync_backup_files = 0 still synced {third.get('FileSync', 0)} files"
        f" / {third.get('DirectorySync', 0)} directories"
    )

    # A backup written into a freshly created area must also be restorable, not merely counted.
    instance.query("DROP TABLE test.table")
    instance.query(f"RESTORE TABLE test.table FROM File('{AREA}/b1.zip')")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "10\t45\n"
    instance.query("DROP TABLE test.table")


def test_backup_area_spelling_does_not_change_fsynced_directories():
    # The fsynced directory set must not depend on how backups.allowed_path is spelled. This module's
    # entry is written with a trailing slash, which is the majority spelling in the tree and in the
    # documentation, and a trailing slash survives normalization while the ancestors derived from a
    # file path never carry one. Both bounds of the directory walk are path comparisons, so a slashed
    # area used to miss them: the walk ran past the area, fsyncing directories nobody configured
    # ClickHouse to write in, and one level was fsynced twice.
    #
    # The area itself cannot be nested deeper without a new config entry, so depth is varied on the
    # destination side instead: a destination nested below the area must add exactly its own levels,
    # not a multiple. Two depths pin that the count tracks the real directory set.
    create_and_fill_table(n=10)

    # Must match the first backups.allowed_path entry in configs/backups_disk.xml, minus the trailing
    # slash whose handling is the point. Deriving the expected counts from it rather than hard-coding
    # them keeps this case honest if the configured area moves.
    AREA = "/backups"
    chain_len = len(PurePosixPath(AREA).parents) + 1

    # Archive destinations on purpose: an archive is a single file written into its directory, so the
    # fsynced set is exactly the area chain plus whatever levels the destination itself adds. A
    # directory destination also fsyncs one directory per part file, which randomized merge-tree
    # settings vary.
    name = f"slash_{uuid.uuid4().hex}"

    def dir_syncs(dest, query_id):
        instance.query(
            f"BACKUP TABLE test.table TO File('{dest}') SETTINGS fsync_backup_files = 1",
            query_id=query_id,
        )
        return get_events_for_query(query_id)["DirectorySync"]

    flat = dir_syncs(f"{AREA}/{name}.zip", f"{name}_flat")
    assert flat == chain_len, (
        f"expected exactly the {chain_len} directories of {AREA} and its ancestors to be fsynced,"
        f" got {flat}"
    )

    # Nested below the area: exactly the levels the destination itself adds, because the walk stops
    # at the area. The added depth is derived from the destination rather than counted by hand.
    nested_dir = f"{AREA}/{name}/n1/n2"
    extra = len(PurePosixPath(nested_dir).relative_to(AREA).parts)
    nested = dir_syncs(f"{nested_dir}/{name}.zip", f"{name}_nested")
    assert nested == chain_len + extra, (
        f"a destination {extra} levels below {AREA} must fsync {chain_len + extra} directories,"
        f" got {nested}"
    )

    instance.query("DROP TABLE test.table")


def test_database():
    backup_name = new_backup_name()
    create_and_fill_table()
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    instance.query(f"BACKUP DATABASE test TO {backup_name}")

    instance.query("DROP DATABASE test")
    instance.query(f"RESTORE DATABASE test FROM {backup_name}")

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_zip_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.zip')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query("DROP TABLE test.table")


def test_zip_archive_with_settings():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_with_settings_{id}.zip')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS compression_method='lzma', compression_level=3, password='qwerty'"
    )

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(
        f"RESTORE TABLE test.table FROM {backup_name} SETTINGS password='qwerty'"
    )
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query("DROP TABLE test.table")


def test_zip_archive_with_bad_compression_method():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_with_bad_compression_method_{id}.zip')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    expected_error = "Unknown compression method specified for a zip archive"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS id='{id}', compression_method='foobar'"
    )
    assert (
        instance.query(f"SELECT status FROM system.backups WHERE id='{id}'")
        == "BACKUP_FAILED\n"
    )


def test_tar_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.tar')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query("DROP TABLE test.table")


def test_tar_bz2_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.tar.bz2')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_tar_gz_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.tar.gz')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_tar_lzma_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.tar.lzma')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_tar_zst_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.tar.zst')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_tar_xz_archive():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_{id}.tar.xz')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.isfile(get_path_to_backup(backup_name))

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_tar_archive_with_password():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_with_password_{id}.tar')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    expected_error = "Setting a password is not currently supported for libarchive"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS id='{id}', password='password123'"
    )
    assert (
        instance.query(f"SELECT status FROM system.backups WHERE id='{id}'")
        == "BACKUP_FAILED\n"
    )


def test_tar_archive_with_bad_compression_method():
    id = uuid.uuid4()
    backup_name = f"Disk('backups', 'archive_with_bad_compression_method_{id}.tar')"
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    expected_error = "Using compression_method and compression_level options are not supported for tar archives"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS id='{id}', compression_method='foobar'"
    )
    assert (
        instance.query(f"SELECT status FROM system.backups WHERE id='{id}'")
        == "BACKUP_FAILED\n"
    )


def test_async():
    create_and_fill_table()
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    backup_name = new_backup_name()
    [id, status] = instance.query(
        f"BACKUP TABLE test.table TO {backup_name} ASYNC"
    ).split("\t")

    assert status == "CREATING_BACKUP\n" or status == "BACKUP_CREATED\n"

    assert_eq_with_retry(
        instance,
        f"SELECT status, error FROM system.backups WHERE id='{id}'",
        TSV([["BACKUP_CREATED", ""]]),
    )

    instance.query("DROP TABLE test.table")

    [id, status] = instance.query(
        f"RESTORE TABLE test.table FROM {backup_name} ASYNC"
    ).split("\t")

    assert status == "RESTORING\n" or status == "RESTORED\n"

    assert_eq_with_retry(
        instance,
        f"SELECT status, error FROM system.backups WHERE id='{id}'",
        TSV([["RESTORED", ""]]),
    )

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


@pytest.mark.parametrize("interface", ["native", "http"])
def test_async_backups_to_same_destination(interface):
    create_and_fill_table()
    backup_name = new_backup_name()

    # The first backup.
    if interface == "http":
        res = instance.http_query(f"BACKUP TABLE test.table TO {backup_name} ASYNC")
    else:
        res = instance.query(f"BACKUP TABLE test.table TO {backup_name} ASYNC")
    id1 = res.split("\t")[0]

    # The second backup to the same destination.
    if interface == "http":
        res, err = instance.http_query_and_get_answer_with_error(
            f"BACKUP TABLE test.table TO {backup_name} ASYNC"
        )
    else:
        res, err = instance.query_and_get_answer_with_error(
            f"BACKUP TABLE test.table TO {backup_name} ASYNC"
        )

    # One of those two backups to the same destination is expected to fail.
    # If the second backup is going to fail it can fail either immediately or after a while.
    # If it fails immediately we won't even get its ID.
    id2 = None if err else res.split("\t")[0]

    ids = [id1]
    if id2:
        ids.append(id2)
    ids_for_query = "[" + ", ".join(f"'{id}'" for id in ids) + "]"

    assert_eq_with_retry(
        instance,
        f"SELECT status FROM system.backups WHERE id IN {ids_for_query} AND status == 'CREATING_BACKUP'",
        "",
    )

    ids_succeeded = instance.query(
        f"SELECT id FROM system.backups WHERE id IN {ids_for_query} AND status == 'BACKUP_CREATED'"
    ).splitlines()

    ids_failed = instance.query(
        f"SELECT id FROM system.backups WHERE id IN {ids_for_query} AND status == 'BACKUP_FAILED'"
    ).splitlines()

    assert len(ids_succeeded) == 1
    assert set(ids_succeeded + ids_failed) == set(ids)

    # Check that the first backup is all right.
    instance.query("DROP TABLE test.table")
    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_empty_files_in_backup():
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.tbl1(x Array(UInt8)) ENGINE=MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0"
    )
    instance.query("INSERT INTO test.tbl1 VALUES ([])")

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.tbl1 TO {backup_name}")

    instance.query("DROP TABLE test.tbl1")
    instance.query(f"RESTORE ALL FROM {backup_name}")

    assert instance.query("SELECT * FROM test.tbl1") == "[]\n"


def test_dependencies():
    create_and_fill_table()
    instance.query("CREATE VIEW test.view AS SELECT x, y AS w FROM test.table")
    instance.query(
        "CREATE DICTIONARY test.dict1(x UInt32, w String) PRIMARY KEY x SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() DB 'test' TABLE 'view')) LAYOUT(FLAT()) LIFETIME(0)"
    )
    instance.query(
        "CREATE DICTIONARY test.dict2(x UInt32, w String) PRIMARY KEY w SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() DB 'test' TABLE 'dict1')) LAYOUT(FLAT()) LIFETIME(0)"
    )
    instance.query(
        "CREATE TABLE test.table2(k String, v Int32 DEFAULT dictGet('test.dict2', 'x', k) - 1) ENGINE=MergeTree ORDER BY tuple()"
    )
    instance.query("INSERT INTO test.table2 (k) VALUES ('7'), ('96'), ('124')")
    assert instance.query("SELECT * FROM test.table2 ORDER BY k") == TSV(
        [["124", -1], ["7", 6], ["96", 95]]
    )

    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test AS test2 TO {backup_name}")

    instance.query("DROP DATABASE test")

    instance.query(f"RESTORE DATABASE test2 AS test3 FROM {backup_name}")

    assert instance.query("SELECT * FROM test3.table2 ORDER BY k") == TSV(
        [["124", -1], ["7", 6], ["96", 95]]
    )
    instance.query("INSERT INTO test3.table2 (k) VALUES  ('63'), ('152'), ('71')")
    assert instance.query("SELECT * FROM test3.table2 ORDER BY k") == TSV(
        [["124", -1], ["152", -1], ["63", 62], ["7", 6], ["71", 70], ["96", 95]]
    )


def test_materialized_view():
    create_and_fill_table(n=5)
    instance.query(
        "CREATE MATERIALIZED VIEW test.view ENGINE=MergeTree ORDER BY tuple() POPULATE AS SELECT y, x FROM test.table"
    )
    instance.query("INSERT INTO test.table VALUES (990, 'a')")

    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test TO {backup_name}")

    assert sorted(
        os.listdir(os.path.join(get_path_to_backup(backup_name), "metadata/test"))
    ) == ["table.sql", "view.sql"]
    assert sorted(
        os.listdir(os.path.join(get_path_to_backup(backup_name), "data/test"))
    ) == ["table", "view"]
    view_create_query = open(
        os.path.join(get_path_to_backup(backup_name), "metadata/test/view.sql")
    ).read()
    assert view_create_query.startswith("CREATE MATERIALIZED VIEW test.view")
    assert "POPULATE" not in view_create_query

    instance.query("DROP DATABASE test")

    instance.query(f"RESTORE DATABASE test FROM {backup_name}")

    instance.query("INSERT INTO test.table VALUES (991, 'b')")

    assert instance.query("SELECT * FROM test.view ORDER BY x") == TSV(
        [["0", 0], ["1", 1], ["2", 2], ["3", 3], ["4", 4], ["a", 990], ["b", 991]]
    )


def test_materialized_view_with_target_table():
    create_and_fill_table(n=5)
    instance.query(
        "CREATE TABLE test.target(x Int64, y String) ENGINE=MergeTree ORDER BY tuple()"
    )
    instance.query(
        "CREATE MATERIALIZED VIEW test.view TO test.target AS SELECT y, x FROM test.table"
    )
    instance.query("INSERT INTO test.table VALUES (990, 'a')")

    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test TO {backup_name}")

    assert sorted(
        os.listdir(os.path.join(get_path_to_backup(backup_name), "metadata/test"))
    ) == ["table.sql", "target.sql", "view.sql"]
    assert sorted(
        os.listdir(os.path.join(get_path_to_backup(backup_name), "data/test"))
    ) == ["table", "target"]

    instance.query("DROP DATABASE test")

    instance.query(f"RESTORE DATABASE test FROM {backup_name}")

    instance.query("INSERT INTO test.table VALUES (991, 'b')")

    assert instance.query("SELECT * FROM test.view ORDER BY x") == TSV(
        [["a", 990], ["b", 991]]
    )


def test_skip_rmv_backup():
    size = 100
    create_and_fill_table(n=size)
    instance.query(
        "CREATE TABLE test.target(x Int64) ENGINE=MergeTree ORDER BY tuple()"
    )
    instance.query(
        "CREATE MATERIALIZED VIEW test.view REFRESH EVERY 6 HOURS TO test.target AS SELECT x FROM test.table"
    )

    backup_name = new_backup_name()
    backup_settings = {"backup_data_from_refreshable_materialized_view_targets": False}

    instance.query(
        f"BACKUP DATABASE test TO {backup_name} {format_settings(backup_settings)}"
    )

    assert not os.path.exists(
        os.path.join(
            get_path_to_backup(backup_name),
            "data/test/target/",
        )
    )

    instance.query(f"RESTORE DATABASE test AS restored FROM {backup_name}")
    instance.query("SYSTEM REFRESH VIEW restored.view")
    instance.query("SYSTEM WAIT VIEW restored.view")

    assert int(instance.query("SELECT count(*) FROM restored.target")) == size


def test_rmv_append_backup():
    size = 100
    create_and_fill_table(n=size)
    instance.query(
        "CREATE TABLE test.target(x Int64) ENGINE=MergeTree ORDER BY tuple()"
    )
    instance.query(
        "CREATE MATERIALIZED VIEW test.view REFRESH EVERY 6 HOURS APPEND TO test.target AS SELECT x FROM test.table"
    )
    instance.query("SYSTEM REFRESH VIEW test.view")
    instance.query("SYSTEM WAIT VIEW test.view")

    backup_name = new_backup_name()
    backup_settings = {"backup_data_from_refreshable_materialized_view_targets": False}

    instance.query(
        f"BACKUP DATABASE test TO {backup_name} {format_settings(backup_settings)}"
    )
    assert os.path.exists(
        os.path.join(
            get_path_to_backup(backup_name),
            "data/test/target/",
        )
    )
    instance.query(f"RESTORE DATABASE test AS restored FROM {backup_name}")

    assert int(instance.query("SELECT count(*) FROM restored.target")) >= size


def test_temporary_table():
    session_id = new_session_id()
    instance.http_query(
        "CREATE TEMPORARY TABLE temp_tbl(s String)", params={"session_id": session_id}
    )
    instance.http_query(
        "INSERT INTO temp_tbl VALUES ('q')", params={"session_id": session_id}
    )
    instance.http_query(
        "INSERT INTO temp_tbl VALUES ('w'), ('e')", params={"session_id": session_id}
    )

    backup_name = new_backup_name()
    instance.http_query(
        f"BACKUP TEMPORARY TABLE temp_tbl TO {backup_name}",
        params={"session_id": session_id},
    )

    session_id = new_session_id()
    instance.http_query(
        f"RESTORE TEMPORARY TABLE temp_tbl FROM {backup_name}",
        params={"session_id": session_id},
    )

    assert instance.http_query(
        "SELECT * FROM temp_tbl ORDER BY s", params={"session_id": session_id}
    ) == TSV([["e"], ["q"], ["w"]])


# The backup created by "BACKUP DATABASE _temporary_and_external_tables" must not contain tables from other sessions.
def test_temporary_database():
    session_id = new_session_id()
    instance.http_query(
        "CREATE TEMPORARY TABLE temp_tbl(s String)", params={"session_id": session_id}
    )

    other_session_id = new_session_id()
    instance.http_query(
        "CREATE TEMPORARY TABLE other_temp_tbl(s String)",
        params={"session_id": other_session_id},
    )

    backup_name = new_backup_name()
    instance.http_query(
        f"BACKUP DATABASE _temporary_and_external_tables TO {backup_name}",
        params={"session_id": session_id},
    )

    assert os.listdir(
        os.path.join(get_path_to_backup(backup_name), "temporary_tables/metadata")
    ) == ["temp_tbl.sql"]

    assert sorted(os.listdir(get_path_to_backup(backup_name))) == [
        ".backup",
        "temporary_tables",
    ]


def test_restore_all_restores_temporary_tables():
    session_id = new_session_id()
    instance.http_query(
        "CREATE TEMPORARY TABLE temp_tbl(s String)", params={"session_id": session_id}
    )
    instance.http_query(
        "INSERT INTO temp_tbl VALUES ('q'), ('w'), ('e')",
        params={"session_id": session_id},
    )

    backup_name = new_backup_name()
    instance.http_query(
        f"BACKUP TEMPORARY TABLE temp_tbl TO {backup_name}",
        params={"session_id": session_id},
    )

    session_id = new_session_id()
    instance.http_query(
        f"RESTORE ALL FROM {backup_name}",
        params={"session_id": session_id},
        method="POST",
    )

    assert instance.http_query(
        "SELECT * FROM temp_tbl ORDER BY s", params={"session_id": session_id}
    ) == TSV([["e"], ["q"], ["w"]])


def test_required_privileges():
    create_and_fill_table(n=5)

    instance.query("CREATE USER u1")
    # new_backup_name() returns a Disk(...) locator, so the DISK source grant is required.
    instance.query("GRANT READ ON DISK, WRITE ON DISK TO u1")

    backup_name = new_backup_name()
    expected_error = "necessary to have the grant BACKUP ON test.`table`"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE test.table TO {backup_name}", user="u1"
    )

    instance.query("GRANT BACKUP ON test.table TO u1")
    instance.query(f"BACKUP TABLE test.table TO {backup_name}", user="u1")

    expected_error = "necessary to have the grant INSERT, CREATE TABLE ON test.`table`"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE TABLE test.table FROM {backup_name}", user="u1"
    )

    expected_error = "necessary to have the grant INSERT, CREATE TABLE ON test.table2"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE TABLE test.table AS test.table2 FROM {backup_name}", user="u1"
    )

    instance.query("GRANT INSERT, CREATE ON test.table2 TO u1")
    instance.query("GRANT TABLE ENGINE ON MergeTree TO u1")
    instance.query(
        f"RESTORE TABLE test.table AS test.table2 FROM {backup_name}", user="u1"
    )

    instance.query("DROP TABLE test.table")

    expected_error = "necessary to have the grant INSERT, CREATE TABLE ON test.`table`"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE ALL FROM {backup_name}", user="u1"
    )

    instance.query("GRANT INSERT, CREATE ON test.table TO u1")
    instance.query(f"RESTORE ALL FROM {backup_name}", user="u1")


def test_restore_materialized_view_checks_source_rights():
    create_and_fill_table(n=5)
    instance.query("CREATE TABLE test.secret (x UInt32, y String) ENGINE = MergeTree ORDER BY y")
    instance.query("CREATE TABLE test.sink (x UInt32, y String) ENGINE = MergeTree ORDER BY y")
    instance.query("CREATE MATERIALIZED VIEW test.mv TO test.sink AS SELECT x, y FROM test.table")

    instance.query("CREATE USER u1")
    instance.query("GRANT READ ON DISK, WRITE ON DISK TO u1")
    instance.query("GRANT SELECT, INSERT, BACKUP ON test.table TO u1")
    instance.query("GRANT SELECT, INSERT, CREATE VIEW, BACKUP ON test.mv TO u1")
    instance.query("GRANT SELECT, INSERT ON test.sink TO u1")

    # The backup names `test.secret` as the table that the view reads.
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.mv, TABLE test.table AS test.secret TO {backup_name}", user="u1")
    definition = open(os.path.join(get_path_to_backup(backup_name), "metadata/test/mv.sql")).read()
    assert "FROM test.secret" in definition, definition
    instance.query("DROP TABLE test.mv")

    # As for `CREATE MATERIALIZED VIEW`, the rights for that table are needed.
    expected_error = "necessary to have the grant SELECT ON test.secret"
    assert expected_error in instance.query_and_get_error(f"RESTORE TABLE test.mv FROM {backup_name}", user="u1")
    assert instance.query("EXISTS test.mv") == "0\n"

    # A table that the query of the view names but that does not exist does not hide another table.
    instance.query("CREATE TABLE test.other (x UInt32) ENGINE = MergeTree ORDER BY x")
    instance.query(
        "CREATE MATERIALIZED VIEW test.mv2 TO test.sink AS "
        "SELECT t.x AS x, t.y AS y FROM test.table AS t INNER JOIN test.other AS o ON t.x = o.x"
    )
    instance.query("GRANT SELECT, BACKUP ON test.other TO u1")
    instance.query("GRANT SELECT, INSERT, CREATE VIEW, BACKUP ON test.mv2 TO u1")
    instance.query("GRANT SELECT ON test.missing TO u1")
    backup_name2 = new_backup_name()
    instance.query(
        f"BACKUP TABLE test.mv2, TABLE test.table AS test.missing, TABLE test.other AS test.secret TO {backup_name2}",
        user="u1",
    )
    instance.query("DROP TABLE test.mv2")
    assert expected_error in instance.query_and_get_error(f"RESTORE TABLE test.mv2 FROM {backup_name2}", user="u1")
    assert instance.query("EXISTS test.mv2") == "0\n"

    # A view with a table function that cannot be resolved at the time of the restore is restored as well.
    instance.query(
        "CREATE MATERIALIZED VIEW test.mv3 TO test.sink AS "
        "SELECT x, y FROM test.table WHERE x IN (SELECT x FROM remote('127.0.0.1', test.other))"
    )
    backup_name3 = new_backup_name()
    instance.query(f"BACKUP TABLE test.mv3 TO {backup_name3}")
    instance.query("DROP TABLE test.mv3")
    instance.query("DROP TABLE test.other")
    instance.query(f"RESTORE TABLE test.mv3 FROM {backup_name3}")
    assert instance.query("EXISTS test.mv3") == "1\n"

    instance.query("GRANT SELECT ON test.secret TO u1")
    instance.query(f"RESTORE TABLE test.mv FROM {backup_name}", user="u1")
    assert instance.query("EXISTS test.mv") == "1\n"


def test_definition_of_another_table():
    create_and_fill_table(n=5)

    instance.query("CREATE USER u1")
    instance.query("GRANT READ ON DISK TO u1")
    instance.query("GRANT INSERT, CREATE ON test.table TO u1")
    instance.query("GRANT TABLE ENGINE ON MergeTree TO u1")

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")
    backup_name_temporary = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name_temporary}")
    backup_name_attach = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name_attach}")
    instance.query("DROP TABLE test.table")

    # The rights are checked for `test.table`, so a backup whose definition is of another table is refused.
    path = os.path.join(get_path_to_backup(backup_name), "metadata/test/table.sql")
    definition = open(path).read()
    assert "test.`table`" in definition
    with open(path, "w") as f:
        f.write(definition.replace("test.`table`", "test.`tabl2`"))

    assert "is of another object" in instance.query_and_get_error(
        f"RESTORE TABLE test.table FROM {backup_name}", user="u1"
    )
    assert instance.query("EXISTS test.tabl2") == "0\n"

    # And so is a definition of a temporary table.
    path = os.path.join(get_path_to_backup(backup_name_temporary), "metadata/test/table.sql")
    definition = open(path).read()
    with open(path, "w") as f:
        f.write(definition.replace("CREATE TABLE", "CREATE TEMPORARY TABLE"))

    assert "is of another object" in instance.query_and_get_error(
        f"RESTORE TABLE test.table FROM {backup_name_temporary}", user="u1"
    )

    # And a definition that takes a directory in `user_files` as the data of the table.
    path = os.path.join(get_path_to_backup(backup_name_attach), "metadata/test/table.sql")
    definition = open(path).read()
    with open(path, "w") as f:
        f.write(re.sub(r"^CREATE TABLE test\.`table` UUID '[^']+'", "ATTACH TABLE test.`table` FROM 'staged/'", definition))

    assert "which BACKUP never writes" in instance.query_and_get_error(
        f"RESTORE TABLE test.table FROM {backup_name_attach}", user="u1"
    )

    # The definition of a temporary table must be of a temporary table.
    session_id = new_session_id()
    instance.http_query("CREATE TEMPORARY TABLE temp_tbl(s String)", params={"session_id": session_id})
    backup_name = new_backup_name()
    instance.http_query(f"BACKUP TEMPORARY TABLE temp_tbl TO {backup_name}", params={"session_id": session_id})
    path = os.path.join(get_path_to_backup(backup_name), "temporary_tables/metadata/temp_tbl.sql")
    definition = open(path).read()
    assert "CREATE TEMPORARY TABLE temp_tbl" in definition
    with open(path, "w") as f:
        f.write(definition.replace("CREATE TEMPORARY TABLE temp_tbl", "CREATE TABLE test.temp_tbl    "))

    assert "is of another object" in instance.http_query_and_get_error(
        f"RESTORE TEMPORARY TABLE temp_tbl FROM {backup_name}", params={"session_id": new_session_id()}
    )
    assert instance.query("EXISTS test.temp_tbl") == "0\n"

    # The definition of a database must be of that database.
    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test TO {backup_name}")
    instance.query("DROP DATABASE test")
    path = os.path.join(get_path_to_backup(backup_name), "metadata/test.sql")
    definition = open(path).read()
    assert "CREATE DATABASE test" in definition
    with open(path, "w") as f:
        f.write(definition.replace("CREATE DATABASE test", "CREATE DATABASE tes2"))

    assert "is of another object" in instance.query_and_get_error(f"RESTORE DATABASE test FROM {backup_name}")
    assert instance.query("SELECT count() FROM system.databases WHERE name IN ('test', 'tes2')") == "0\n"




def test_system_table():
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.numbers TO {backup_name}")

    assert os.listdir(
        os.path.join(get_path_to_backup(backup_name), "metadata/system")
    ) == ["numbers.sql"]

    assert not os.path.isdir(os.path.join(get_path_to_backup(backup_name), "data"))

    create_query = open(
        os.path.join(get_path_to_backup(backup_name), "metadata/system/numbers.sql")
    ).read()

    assert create_query == "CREATE TABLE system.numbers ENGINE = SystemNumbers"

    instance.query(f"RESTORE TABLE system.numbers FROM {backup_name}")


def test_system_database():
    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE system TO {backup_name}")

    assert "numbers.sql" in os.listdir(
        os.path.join(get_path_to_backup(backup_name), "metadata/system")
    )

    create_query = open(
        os.path.join(get_path_to_backup(backup_name), "metadata/system/numbers.sql")
    ).read()

    assert create_query == "CREATE TABLE system.numbers ENGINE = SystemNumbers"


def test_system_users():
    instance.query(
        "CREATE USER u1 IDENTIFIED BY 'qwe123' SETTINGS PROFILE 'default', custom_a = 1"
    )
    instance.query("GRANT SELECT ON test.* TO u1")

    instance.query("CREATE ROLE r1, r2")
    instance.query("GRANT r1 TO r2 WITH ADMIN OPTION")
    instance.query("GRANT r2 TO u1")

    instance.query("CREATE SETTINGS PROFILE `prof1` SETTINGS custom_b=2 TO u1")
    instance.query("CREATE ROW POLICY rowpol1 ON test.table USING x<50 TO u1")
    instance.query("CREATE QUOTA q1 TO r1")

    backup_name = new_backup_name()
    instance.query(
        f"BACKUP TABLE system.users, TABLE system.roles, TABLE system.settings_profiles, TABLE system.row_policies, TABLE system.quotas TO {backup_name}"
    )

    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1, r2")
    instance.query("DROP SETTINGS PROFILE prof1")
    instance.query("DROP ROW POLICY rowpol1 ON test.table")
    instance.query("DROP QUOTA q1")

    instance.query(
        f"RESTORE TABLE system.users, TABLE system.roles, TABLE system.settings_profiles, TABLE system.row_policies, TABLE system.quotas FROM {backup_name}"
    )

    assert (
        instance.query("SHOW CREATE USER u1")
        == "CREATE USER u1 IDENTIFIED WITH sha256_password SETTINGS PROFILE `default`, custom_a = 1\n"
    )
    assert instance.query("SHOW GRANTS FOR u1") == TSV(
        ["GRANT SELECT ON test.* TO u1", "GRANT r2 TO u1"]
    )
    assert instance.query("SHOW CREATE ROLE r1") == "CREATE ROLE r1\n"
    assert instance.query("SHOW GRANTS FOR r1") == ""
    assert instance.query("SHOW CREATE ROLE r2") == "CREATE ROLE r2\n"
    assert instance.query("SHOW GRANTS FOR r2") == TSV(
        ["GRANT r1 TO r2 WITH ADMIN OPTION"]
    )

    assert (
        instance.query("SHOW CREATE SETTINGS PROFILE prof1")
        == "CREATE SETTINGS PROFILE `prof1` SETTINGS custom_b = 2 TO u1\n"
    )
    assert (
        instance.query("SHOW CREATE ROW POLICY rowpol1")
        == "CREATE ROW POLICY rowpol1 ON test.`table` FOR SELECT USING x < 50 TO u1\n"
    )
    assert instance.query("SHOW CREATE QUOTA q1") == "CREATE QUOTA q1 TO r1\n"


def test_system_users_required_privileges():
    instance.query("CREATE ROLE r1")
    instance.query("CREATE USER u1 DEFAULT ROLE r1")
    instance.query("GRANT SELECT ON test.* TO u1")

    # SETTINGS allow_backup=false means the following user won't be included in backups.
    instance.query("CREATE USER u2 SETTINGS allow_backup=false")
    # new_backup_name() returns a Disk(...) locator, so the DISK source grant is required.
    instance.query("GRANT READ ON DISK, WRITE ON DISK TO u2")

    backup_name = new_backup_name()

    expected_error = "necessary to have the grant BACKUP ON system.users"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE system.users, TABLE system.roles TO {backup_name}", user="u2"
    )

    instance.query("GRANT BACKUP ON system.users TO u2")

    expected_error = "necessary to have the grant BACKUP ON system.roles"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE system.users, TABLE system.roles TO {backup_name}", user="u2"
    )

    instance.query("GRANT BACKUP ON system.roles TO u2")
    instance.query(
        f"BACKUP TABLE system.users, TABLE system.roles TO {backup_name}", user="u2"
    )

    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1")

    expected_error = "necessary to have the grant ROLE ADMIN ON *.*"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE ALL FROM {backup_name}", user="u2"
    )

    instance.query("GRANT ROLE ADMIN ON *.* TO u2")

    expected_error = "necessary to have the grant CREATE ROLE ON r1"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE ALL FROM {backup_name}", user="u2"
    )

    instance.query("GRANT CREATE USER, CREATE ROLE, ROLE ADMIN ON *.* TO u2")

    expected_error = "necessary to have the grant SELECT ON test.* WITH GRANT OPTION"
    assert expected_error in instance.query_and_get_error(
        f"RESTORE ALL FROM {backup_name}", user="u2"
    )

    instance.query("GRANT SELECT ON test.* TO u2 WITH GRANT OPTION")
    instance.query(f"RESTORE ALL FROM {backup_name}", user="u2")

    assert (
        instance.query("SHOW CREATE USER u1")
        == "CREATE USER u1 IDENTIFIED WITH no_password DEFAULT ROLE r1\n"
    )
    assert instance.query("SHOW GRANTS FOR u1") == TSV(
        ["GRANT SELECT ON test.* TO u1", "GRANT r1 TO u1"]
    )

    assert instance.query("SHOW CREATE ROLE r1") == "CREATE ROLE r1\n"
    assert instance.query("SHOW GRANTS FOR r1") == ""

    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1")
    instance.query("DROP USER u2")


# Access backups include every entity of a type, so these checks need this module's isolated server.
def test_restore_row_policy_replace_requires_scoped_drop():
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.table (owner UInt64) ENGINE = MergeTree ORDER BY owner"
    )
    instance.query("CREATE USER u2")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("GRANT CREATE ROW POLICY ON test.table TO u2")
    instance.query(
        "CREATE ROW POLICY rowpol1 ON test.table AS RESTRICTIVE USING 1 TO ALL"
    )
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.row_policies TO {backup_name}")
    instance.query("ALTER ROW POLICY rowpol1 ON test.table USING owner = 1")

    restore = f"RESTORE TABLE system.row_policies FROM {backup_name}"
    select_filter = "SELECT select_filter FROM system.row_policies WHERE short_name = 'rowpol1' AND database = 'test' AND table = 'table'"
    instance.query(f"{restore} SETTINGS create_access='if-not-exists'", user="u2")
    assert instance.query(select_filter) == "owner = 1\n"

    error = instance.query_and_get_error(
        f"{restore} SETTINGS create_access='replace'", user="u2"
    )
    assert "ACCESS_DENIED" in error
    assert "DROP ROW POLICY" in error
    assert instance.query(select_filter) == "owner = 1\n"

    instance.query("GRANT DROP ROW POLICY ON test.another_table TO u2")
    error = instance.query_and_get_error(
        f"{restore} SETTINGS create_access='replace'", user="u2"
    )
    assert "ACCESS_DENIED" in error
    assert "DROP ROW POLICY" in error
    assert instance.query(select_filter) == "owner = 1\n"

    instance.query("DROP ROW POLICY rowpol1 ON test.table")
    error = instance.query_and_get_error(
        f"{restore} SETTINGS create_access='replace'", user="u2"
    )
    assert "ACCESS_DENIED" in error
    assert "DROP ROW POLICY" in error
    assert instance.query(select_filter) == ""

    instance.query(f"{restore} SETTINGS create_access='create'", user="u2")
    assert instance.query(select_filter) == "1\n"
    instance.query("ALTER ROW POLICY rowpol1 ON test.table USING owner = 1")
    instance.query("GRANT DROP ROW POLICY ON test.table TO u2")
    instance.query(f"{restore} SETTINGS create_access='replace'", user="u2")
    assert instance.query(select_filter) == "1\n"


def test_restore_database_row_policy_respects_partial_revoke():
    instance.query("CREATE DATABASE test")
    instance.query("CREATE TABLE test.table (x UInt64) ENGINE = MergeTree ORDER BY x")
    instance.query("CREATE TABLE test.secret (x UInt64) ENGINE = MergeTree ORDER BY x")
    instance.query("INSERT INTO test.secret VALUES (1), (2), (3)")
    instance.query("CREATE ROW POLICY rowpol1 ON test.* AS RESTRICTIVE USING 0 TO ALL")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.row_policies TO {backup_name}")
    instance.query("DROP ROW POLICY rowpol1 ON test.*")

    instance.query("CREATE USER u2")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("GRANT CREATE ROW POLICY, DROP ROW POLICY ON test.* TO u2")
    instance.query("REVOKE CREATE ROW POLICY, DROP ROW POLICY ON test.secret FROM u2")

    policy_count = "SELECT count() FROM system.row_policies WHERE short_name = 'rowpol1'"
    secret_count = "SELECT count() FROM test.secret"

    # The equivalent DDL is refused, so the partial revoke is in effect.
    error = instance.query_and_get_error(
        "CREATE ROW POLICY rowpol1 ON test.* AS RESTRICTIVE USING 0 TO ALL", user="u2"
    )
    assert "ACCESS_DENIED" in error

    restore = f"RESTORE TABLE system.row_policies FROM {backup_name}"
    for mode in ["create", "replace"]:
        error = instance.query_and_get_error(
            f"{restore} SETTINGS create_access='{mode}'", user="u2"
        )
        assert "ACCESS_DENIED" in error
        assert "ROW POLICY ON test.*" in error
        assert instance.query(policy_count) == "0\n"
        assert instance.query(secret_count) == "3\n"

    # `replace` also needs `DROP ROW POLICY` on the whole database.
    instance.query("GRANT CREATE ROW POLICY ON test.* TO u2")
    error = instance.query_and_get_error(
        f"{restore} SETTINGS create_access='replace'", user="u2"
    )
    assert "ACCESS_DENIED" in error
    assert "DROP ROW POLICY" in error
    assert instance.query(policy_count) == "0\n"
    assert instance.query(secret_count) == "3\n"

    # `CREATE ROW POLICY` on the whole database is enough to restore the policy.
    instance.query(f"{restore} SETTINGS create_access='create'", user="u2")
    assert instance.query(policy_count) == "1\n"
    assert instance.query(secret_count) == "0\n"

    # With `DROP ROW POLICY` on the whole database too, `replace` restores the backed-up policy over a changed one.
    select_filter = "SELECT select_filter FROM system.row_policies WHERE short_name = 'rowpol1'"
    instance.query("ALTER ROW POLICY rowpol1 ON test.* USING x = 1")
    assert instance.query(select_filter) == "x = 1\n"
    instance.query("GRANT DROP ROW POLICY ON test.* TO u2")
    instance.query(f"{restore} SETTINGS create_access='replace'", user="u2")
    assert instance.query(select_filter) == "0\n"
    assert instance.query(secret_count) == "0\n"


@pytest.mark.parametrize(
    "kind,system_table,target", [("USER", "users", "u1"), ("ROLE", "roles", "r1")]
)
def test_restore_access_partial_revoke_cannot_cancel_drop(kind, system_table, target):
    instance.query(f"CREATE {kind} {target} SETTINGS max_threads = 1")
    instance.query(f"GRANT DROP {kind} ON * TO {target}")
    instance.query(f"REVOKE DROP {kind} ON {target} FROM {target}")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.{system_table} TO {backup_name}")
    instance.query(f"ALTER {kind} {target} SETTINGS max_threads = 2")

    # Create the actor after the backup so its grants cannot mask the target's partial revoke.
    instance.query("CREATE USER u2")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query(f"GRANT CREATE {kind} ON {target} TO u2")
    instance.query(f"GRANT DROP {kind} ON * TO u2 WITH GRANT OPTION")
    instance.query(f"REVOKE DROP {kind} ON {target} FROM u2")
    restore = f"RESTORE TABLE system.{system_table} FROM {backup_name} SETTINGS create_access='replace'"
    error = instance.query_and_get_error(restore, user="u2")
    assert "ACCESS_DENIED" in error
    assert f"DROP {kind}" in error
    assert "max_threads = 2" in instance.query(f"SHOW CREATE {kind} {target}")

    # Ordinary `DROP` is sufficient; the target's grants exclude `DROP` on itself.
    instance.query(f"GRANT DROP {kind} ON {target} TO u2")
    instance.query(restore, user="u2")
    assert "max_threads = 1" in instance.query(f"SHOW CREATE {kind} {target}")


def test_restore_access_partial_revokes_preserve_grant_and_table_requirements():
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.table (owner UInt64) ENGINE = MergeTree ORDER BY owner"
    )
    instance.query("INSERT INTO test.table VALUES (1)")
    instance.query("CREATE ROLE r1 SETTINGS max_threads = 1")
    instance.query("GRANT SELECT, INSERT ON test.* TO r1 WITH GRANT OPTION")
    instance.query("REVOKE GRANT OPTION FOR SELECT ON test.table FROM r1")
    instance.query("REVOKE INSERT ON test.table FROM r1")
    backup_name = new_backup_name()
    backup_tables = "TABLE system.roles, TABLE test.table"
    instance.query(f"BACKUP {backup_tables} TO {backup_name}")
    instance.query("ALTER ROLE r1 SETTINGS max_threads = 2")

    instance.query("CREATE USER u2")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("GRANT CREATE ROLE, DROP ROLE ON r1 TO u2")
    instance.query("GRANT CREATE TABLE ON test.table TO u2")
    instance.query("GRANT SELECT, INSERT ON test.* TO u2 WITH GRANT OPTION")
    instance.query("REVOKE GRANT OPTION FOR SELECT ON test.table FROM u2")
    restore = f"RESTORE TABLE system.roles FROM {backup_name} SETTINGS create_access='replace'"
    error = instance.query_and_get_error(restore, user="u2")
    assert "ACCESS_DENIED" in error
    assert "SELECT" in error
    assert "WITH GRANT OPTION" in error
    assert "max_threads = 2" in instance.query("SHOW CREATE ROLE r1")

    instance.query("GRANT SELECT ON test.table TO u2 WITH GRANT OPTION")
    instance.query(restore, user="u2")
    assert "max_threads = 1" in instance.query("SHOW CREATE ROLE r1")

    instance.query("TRUNCATE TABLE test.table")
    instance.query("REVOKE INSERT ON test.table FROM u2")
    restore_with_table = (
        f"RESTORE {backup_tables} FROM {backup_name} SETTINGS create_access='replace'"
    )
    error = instance.query_and_get_error(restore_with_table, user="u2")
    assert "ACCESS_DENIED" in error
    assert "INSERT" in error
    assert instance.query("SELECT count() FROM test.table") == "0\n"

    instance.query("GRANT INSERT ON test.table TO u2")
    instance.query(restore_with_table, user="u2")
    assert instance.query("SELECT * FROM test.table") == "1\n"


def create_constrained_actor(grants):
    # Created after the backup, so that the backup holds only the entities to restore.
    instance.query("CREATE USER u2 SETTINGS allow_introspection_functions = 0 CONST")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query(f"GRANT {grants} ON *.* TO u2")


@pytest.mark.parametrize(
    "kind,system_table,target",
    [
        ("USER", "users", "u1"),
        ("ROLE", "roles", "r1"),
        ("SETTINGS PROFILE", "settings_profiles", "prof1"),
    ],
)
def test_restore_access_checks_settings_constraints(kind, system_table, target):
    instance.query(f"CREATE {kind} {target} SETTINGS allow_introspection_functions = 1")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.{system_table} TO {backup_name}")
    instance.query(f"DROP {kind} {target}")

    create_constrained_actor(f"CREATE {kind}")
    assert "SETTING_CONSTRAINT_VIOLATION" in instance.query_and_get_error(
        f"CREATE {kind} {target} SETTINGS allow_introspection_functions = 1", user="u2"
    )
    restore = f"RESTORE TABLE system.{system_table} FROM {backup_name}"
    assert "SETTING_CONSTRAINT_VIOLATION" in instance.query_and_get_error(
        restore, user="u2"
    )
    count = f"SELECT count() FROM system.{system_table} WHERE name = '{target}'"
    assert instance.query(count) == "0\n"

    instance.query(restore)
    assert "allow_introspection_functions = true" in instance.query(
        f"SHOW CREATE {kind} {target}"
    )


def test_restore_access_checks_settings_of_inherited_profile():
    instance.query("CREATE SETTINGS PROFILE prof1")
    instance.query("CREATE USER u1 SETTINGS PROFILE prof1")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.users TO {backup_name}")
    instance.query("DROP USER u1")
    instance.query("DROP SETTINGS PROFILE prof1")
    # The recreated profile has another UUID than the one the backup refers to.
    instance.query(
        "CREATE SETTINGS PROFILE prof1 SETTINGS allow_introspection_functions = 1"
    )

    create_constrained_actor("CREATE USER, DROP USER")
    restore = f"RESTORE TABLE system.users FROM {backup_name}"
    assert "SETTING_CONSTRAINT_VIOLATION" in instance.query_and_get_error(
        restore, user="u2"
    )
    assert instance.query("SELECT count() FROM system.users WHERE name = 'u1'") == "0\n"

    instance.query(
        "ALTER SETTINGS PROFILE prof1 DROP SETTINGS allow_introspection_functions"
    )
    assert (
        instance.query("SHOW CREATE SETTINGS PROFILE prof1")
        == "CREATE SETTINGS PROFILE `prof1`\n"
    )
    instance.query(restore, user="u2")
    show_u1 = "SHOW CREATE USER u1"
    assert "SETTINGS PROFILE `prof1`" in instance.query(show_u1)

    # Like `CREATE USER ... OR REPLACE`, a replacement must keep the settings the actor is constrained on.
    instance.query(
        "ALTER USER u1 SETTINGS PROFILE prof1, allow_introspection_functions = 0"
    )
    assert "allow_introspection_functions = false" in instance.query(show_u1)
    assert "SETTING_CONSTRAINT_VIOLATION" in instance.query_and_get_error(
        f"{restore} SETTINGS create_access='replace'", user="u2"
    )
    assert "allow_introspection_functions = false" in instance.query(show_u1)


def test_restore_access_checks_settings_of_existing_entities():
    instance.query("CREATE USER u1 SETTINGS allow_introspection_functions = 1")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.users TO {backup_name}")
    instance.query("ALTER USER u1 SETTINGS NONE")
    show_u1 = "SHOW CREATE USER u1"
    assert instance.query(show_u1) == "CREATE USER u1 IDENTIFIED WITH no_password\n"

    create_constrained_actor("CREATE USER")
    # `u1` exists here, but it may not exist on another host of `RESTORE ON CLUSTER`.
    assert "SETTING_CONSTRAINT_VIOLATION" in instance.query_and_get_error(
        f"RESTORE TABLE system.users FROM {backup_name}", user="u2"
    )
    assert instance.query(show_u1) == "CREATE USER u1 IDENTIFIED WITH no_password\n"

    # Replacing a user along with the profile it keeps the constrained setting through is allowed.
    instance.query("DROP USER u1, u2")
    instance.query(
        "CREATE SETTINGS PROFILE prof1 SETTINGS allow_introspection_functions = 0 CONST"
    )
    instance.query("CREATE USER u1 SETTINGS PROFILE prof1")
    backup_name = new_backup_name()
    backup_tables = "TABLE system.users, TABLE system.settings_profiles"
    instance.query(f"BACKUP {backup_tables} TO {backup_name}")
    create_constrained_actor(
        "CREATE USER, DROP USER, CREATE SETTINGS PROFILE, DROP SETTINGS PROFILE"
    )
    instance.query(
        f"RESTORE {backup_tables} FROM {backup_name} SETTINGS create_access='replace'",
        user="u2",
    )
    assert "SETTINGS PROFILE `prof1`" in instance.query(show_u1)


def test_restore_access_dependents_require_grant_access():
    instance.query("CREATE DATABASE test")
    instance.query("CREATE TABLE test.table (x UInt8) ENGINE = MergeTree ORDER BY x")
    instance.query("INSERT INTO test.table VALUES (1)")
    instance.query("CREATE USER u1")
    instance.query("CREATE ROLE r1")
    instance.query("GRANT SELECT ON test.table TO r1")
    instance.query("GRANT r1 TO u1")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.roles TO {backup_name}")
    instance.query("DROP ROLE r1")
    access_files = glob.glob(
        os.path.join(get_path_to_backup(backup_name), "**/access*.txt"), recursive=True
    )
    assert any("DEPENDENTS" in open(f).read() for f in access_files)

    instance.query("CREATE USER u2 GRANTEES NONE")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("GRANT CREATE ROLE ON *.* TO u2")
    instance.query("GRANT SELECT ON test.table TO u2 WITH GRANT OPTION")
    assert "is not allowed as grantee" in instance.query_and_get_error(
        "GRANT SELECT ON test.table TO u1", user="u2"
    )

    restore = f"RESTORE TABLE system.roles FROM {backup_name}"
    count_r1 = "SELECT count() FROM system.roles WHERE name = 'r1'"
    error = instance.query_and_get_error(restore, user="u2")
    assert "ACCESS_DENIED" in error and "ROLE ADMIN" in error
    assert instance.query(count_r1) == "0\n"
    assert "ACCESS_DENIED" in instance.query_and_get_error(
        "SELECT * FROM test.table", user="u1"
    )

    instance.query(
        f"{restore} SETTINGS update_access_entities_dependents = 0", user="u2"
    )
    assert instance.query("SHOW GRANTS FOR u1") == ""
    instance.query("DROP ROLE r1")

    instance.query("GRANT ROLE ADMIN ON *.* TO u2")
    error = instance.query_and_get_error(restore, user="u2")
    assert "ACCESS_DENIED" in error and "is not allowed as grantee" in error
    assert instance.query(count_r1) == "0\n"

    instance.query("ALTER USER u2 GRANTEES ANY")
    instance.query(restore, user="u2")
    assert instance.query("SHOW GRANTS FOR u1") == "GRANT r1 TO u1\n"
    assert instance.query("SELECT * FROM test.table", user="u1") == "1\n"


def test_restore_access_existing_role_requires_allowed_grantee():
    instance.query("CREATE ROLE r1")
    instance.query("CREATE ROLE r2")
    instance.query("GRANT r1 TO r2")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.roles TO {backup_name}")
    instance.query("DROP ROLE r1")
    assert instance.query("SHOW GRANTS FOR r2") == ""

    # `r2` exists, so the restore updates it instead of creating it.
    instance.query("CREATE USER u2 GRANTEES NONE")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("GRANT CREATE ROLE ON *.* TO u2")
    instance.query("GRANT ROLE ADMIN ON *.* TO u2")
    restore = f"RESTORE TABLE system.roles FROM {backup_name}"
    error = instance.query_and_get_error(restore, user="u2")
    assert "ACCESS_DENIED" in error and "is not allowed as grantee" in error
    assert instance.query("SELECT count() FROM system.roles WHERE name = 'r1'") == "0\n"
    assert instance.query("SHOW GRANTS FOR r2") == ""

    instance.query("ALTER USER u2 GRANTEES ANY")
    instance.query(restore, user="u2")
    assert instance.query("SHOW GRANTS FOR r2") == "GRANT r1 TO r2\n"


def test_restore_access_refuses_uuid_of_another_entity():
    # `u1` is a dependency of `prof1` and `u3` a dependent of it.
    instance.query("CREATE USER u1")
    instance.query("CREATE SETTINGS PROFILE prof1 TO u1")
    instance.query("CREATE USER u3 SETTINGS PROFILE prof1")
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.settings_profiles TO {backup_name}")
    instance.query("DROP SETTINGS PROFILE prof1")

    # A forged backup gives `u3` in `DEPENDENTS` the UUID of `u1` (same length, so the backup stays readable).
    u1_id = instance.query("SELECT id FROM system.users WHERE name = 'u1'").strip()
    u3_id = instance.query("SELECT id FROM system.users WHERE name = 'u3'").strip()
    access_files = glob.glob(
        os.path.join(get_path_to_backup(backup_name), "**/access*.txt"), recursive=True
    )
    assert len(access_files) == 1
    content = open(access_files[0]).read()
    assert "DEPENDENCIES" in content and "DEPENDENTS" in content
    assert content.count(u3_id) == 1 and u1_id in content
    with open(access_files[0], "w") as f:
        f.write(content.replace(u3_id, u1_id))

    # `u2` may alter `u3` but not `u1`.
    instance.query("CREATE USER u2")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("GRANT CREATE SETTINGS PROFILE ON *.* TO u2")
    instance.query("GRANT ALTER USER ON u3 TO u2")
    restore = f"RESTORE TABLE system.settings_profiles FROM {backup_name}"
    assert "have the same UUID" in instance.query_and_get_error(restore, user="u2")
    assert "`prof1`" not in instance.query("SHOW CREATE USER u1")
    assert (
        instance.query(
            "SELECT count() FROM system.settings_profiles WHERE name = 'prof1'"
        )
        == "0\n"
    )


@pytest.mark.parametrize(
    "setup,system_table,dropped,actor_grant,required,show,reference",
    [
        pytest.param(
            ["CREATE SETTINGS PROFILE prof1", "CREATE USER u1 SETTINGS PROFILE prof1"],
            "settings_profiles",
            "SETTINGS PROFILE prof1",
            "CREATE SETTINGS PROFILE ON *.*",
            "ALTER USER ON u1",
            "SHOW CREATE USER u1",
            "`prof1`",
            id="user",
        ),
        pytest.param(
            ["CREATE SETTINGS PROFILE prof1", "CREATE ROLE r1 SETTINGS PROFILE prof1"],
            "settings_profiles",
            "SETTINGS PROFILE prof1",
            "CREATE SETTINGS PROFILE ON *.*",
            "ALTER ROLE ON r1",
            "SHOW CREATE ROLE r1",
            "`prof1`",
            id="role",
        ),
        pytest.param(
            ["CREATE ROLE r1", "CREATE SETTINGS PROFILE prof1 TO r1"],
            "roles",
            "ROLE r1",
            "CREATE ROLE ON *.*",
            "ALTER SETTINGS PROFILE ON *.*",
            "SHOW CREATE SETTINGS PROFILE prof1",
            "TO r1",
            id="settings_profile",
        ),
        pytest.param(
            [
                "CREATE DATABASE test",
                "CREATE TABLE test.table (x UInt8) ENGINE = MergeTree ORDER BY x",
                "CREATE ROLE r1",
                "CREATE ROW POLICY rowpol1 ON test.table USING 1 TO r1",
            ],
            "roles",
            "ROLE r1",
            "CREATE ROLE ON *.*",
            "ALTER ROW POLICY ON test.table",
            "SHOW CREATE ROW POLICY rowpol1 ON test.table",
            "TO r1",
            id="row_policy",
        ),
        pytest.param(
            ["CREATE ROLE r1", "CREATE QUOTA q1 TO r1"],
            "roles",
            "ROLE r1",
            "CREATE ROLE ON *.*",
            "ALTER QUOTA ON *.*",
            "SHOW CREATE QUOTA q1",
            "TO r1",
            id="quota",
        ),
    ],
)
def test_restore_access_dependents_require_alter_access(
    setup, system_table, dropped, actor_grant, required, show, reference
):
    for query in setup:
        instance.query(query)
    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.{system_table} TO {backup_name}")
    instance.query(f"DROP {dropped}")
    assert reference not in instance.query(show)

    instance.query("CREATE USER u2")
    instance.query("GRANT READ ON DISK TO u2")
    instance.query(f"GRANT {actor_grant} TO u2")
    restore = f"RESTORE TABLE system.{system_table} FROM {backup_name}"
    error = instance.query_and_get_error(restore, user="u2")
    assert "ACCESS_DENIED" in error and required.split(" ON ")[0] in error
    assert reference not in instance.query(show)

    instance.query(f"GRANT {required} TO u2")
    instance.query(restore, user="u2")
    assert reference in instance.query(show)


def test_system_users_async():
    instance.query("CREATE USER u1 IDENTIFIED BY 'qwe123' SETTINGS custom_c = 3")

    backup_name = new_backup_name()
    id = instance.query(
        f"BACKUP DATABASE default, TABLE system.users, TABLE system.roles, TABLE system.settings_profiles, TABLE system.row_policies, TABLE system.quotas TO {backup_name} ASYNC"
    ).split("\t")[0]

    assert_eq_with_retry(
        instance,
        f"SELECT status, error FROM system.backups WHERE id='{id}'",
        TSV([["BACKUP_CREATED", ""]]),
    )

    instance.query("DROP USER u1")

    id = instance.query(
        f"RESTORE DATABASE default, TABLE system.users, TABLE system.roles, TABLE system.settings_profiles, TABLE system.row_policies, TABLE system.quotas FROM {backup_name} ASYNC"
    ).split("\t")[0]

    assert_eq_with_retry(
        instance,
        f"SELECT status, error FROM system.backups WHERE id='{id}'",
        TSV([["RESTORED", ""]]),
    )

    assert (
        instance.query("SHOW CREATE USER u1")
        == "CREATE USER u1 IDENTIFIED WITH sha256_password SETTINGS custom_c = 3\n"
    )


def test_projection():
    create_and_fill_table(n=3)

    instance.query("ALTER TABLE test.table ADD PROJECTION prjmax (SELECT MAX(x))")
    instance.query("INSERT INTO test.table VALUES (100, 'a'), (101, 'b')")

    assert (
        instance.query(
            "SELECT count() FROM system.projection_parts WHERE database='test' AND table='table' AND name='prjmax'"
        )
        == "2\n"
    )

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    assert os.path.exists(
        os.path.join(
            get_path_to_backup(backup_name), "data/test/table/1_5_5_0/data.bin"
        )
    )

    assert os.path.exists(
        os.path.join(
            get_path_to_backup(backup_name),
            "data/test/table/1_5_5_0/prjmax.proj/data.bin",
        )
    )

    instance.query("DROP TABLE test.table")

    assert (
        instance.query(
            "SELECT count() FROM system.projection_parts WHERE database='test' AND table='table' AND name='prjmax'"
        )
        == "0\n"
    )

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")

    assert instance.query("SELECT * FROM test.table ORDER BY x") == TSV(
        [[0, "0"], [1, "1"], [2, "2"], [100, "a"], [101, "b"]]
    )

    assert (
        instance.query(
            "SELECT count() FROM system.projection_parts WHERE database='test' AND table='table' AND name='prjmax'"
        )
        == "2\n"
    )


def test_restore_table_not_evaluate_table_defaults():
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.src(key Int64, value Int64) ENGINE=MergeTree ORDER BY key"
    )
    instance.query(
        "INSERT INTO test.src SELECT number as key, number * number AS value FROM numbers(1, 3)"
    )
    instance.query(
        "INSERT INTO test.src SELECT number as key, number * number AS value FROM numbers(6, 3)"
    )
    instance.query("CREATE USER u1")
    instance.query("GRANT SELECT ON test.src TO u1")
    instance.query(
        "CREATE DICTIONARY test.dict(key Int64, value Int64 DEFAULT -1) PRIMARY KEY key SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 DB 'test' TABLE 'src' USER u1)) LIFETIME(0) LAYOUT(FLAT())"
    )
    instance.query(
        "CREATE TABLE test.tbl(a Int64, b Int64 DEFAULT 0, c Int64 DEFAULT dictGet(test.dict, 'value', b)) ENGINE=MergeTree ORDER BY a"
    )
    instance.query(
        "INSERT INTO test.tbl (a, b) SELECT number, number + 1 FROM numbers(5)"
    )

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.users, DATABASE test TO {backup_name}")

    instance.query("DROP USER u1")

    instance.query(
        f"RESTORE TABLE system.users, DATABASE test AS test2 FROM {backup_name}"
    )

    # RESTORE should not try to load dictionary `test2.dict`
    assert instance.query("SELECT * FROM test2.tbl ORDER BY a") == TSV(
        [[0, 1, 1], [1, 2, 4], [2, 3, 9], [3, 4, -1], [4, 5, -1]]
    )

    assert (
        instance.query(
            "SELECT status FROM system.dictionaries WHERE name = 'dict' AND database = 'test2'"
        )
        == "NOT_LOADED\n"
    )

    # INSERT needs dictionary `test2.dict` and it will cause loading it.
    error = "necessary to have the grant SELECT ON test2.src"  # User `u1` has no privileges for reading `test2.src`
    assert error in instance.query_and_get_error(
        "INSERT INTO test2.tbl (a, b) SELECT number, number + 1 FROM numbers(5, 5)"
    )

    assert (
        instance.query(
            "SELECT status FROM system.dictionaries WHERE name = 'dict' AND database = 'test2'"
        )
        == "FAILED\n"
    )

    instance.query("GRANT SELECT ON test2.src TO u1")
    instance.query("SYSTEM RELOAD DICTIONARY test2.dict")

    assert (
        instance.query(
            "SELECT status FROM system.dictionaries WHERE name = 'dict' AND database = 'test2'"
        )
        == "LOADED\n"
    )

    instance.query(
        "INSERT INTO test2.tbl (a, b) SELECT number, number + 1 FROM numbers(5, 5)"
    )

    assert instance.query("SELECT * FROM test2.tbl ORDER BY a") == TSV(
        [
            [0, 1, 1],
            [1, 2, 4],
            [2, 3, 9],
            [3, 4, -1],
            [4, 5, -1],
            [5, 6, 36],
            [6, 7, 49],
            [7, 8, 64],
            [8, 9, -1],
            [9, 10, -1],
        ]
    )


def test_system_functions():
    instance.query("CREATE FUNCTION linear_equation AS (x, k, b) -> k*x + b;")

    instance.query("CREATE FUNCTION parity_str AS (n) -> if(n % 2, 'odd', 'even');")

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE system.functions TO {backup_name}")

    instance.query("DROP FUNCTION linear_equation")
    instance.query("DROP FUNCTION parity_str")

    instance.query(f"RESTORE TABLE system.functions FROM {backup_name}")

    assert instance.query(
        "SELECT number, linear_equation(number, 2, 1) FROM numbers(3)"
    ) == TSV([[0, 1], [1, 3], [2, 5]])

    assert instance.query("SELECT number, parity_str(number) FROM numbers(3)") == TSV(
        [[0, "even"], [1, "odd"], [2, "even"]]
    )
    instance.query("DROP FUNCTION linear_equation")
    instance.query("DROP FUNCTION parity_str")


def test_backup_partition():
    create_and_fill_table(n=30)

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.table PARTITIONS '1', '4' TO {backup_name}")

    instance.query("DROP TABLE test.table")

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")

    assert instance.query("SELECT * FROM test.table ORDER BY x") == TSV(
        [[1, "1"], [4, "4"], [11, "11"], [14, "14"], [21, "21"], [24, "24"]]
    )


def test_restore_partition():
    create_and_fill_table(n=30)

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("DROP TABLE test.table")

    instance.query(f"RESTORE TABLE test.table PARTITIONS '2', '3' FROM {backup_name}")

    assert instance.query("SELECT * FROM test.table ORDER BY x") == TSV(
        [[2, "2"], [3, "3"], [12, "12"], [13, "13"], [22, "22"], [23, "23"]]
    )


@pytest.mark.parametrize("exclude_system_log_tables", [False, True])
def test_backup_all(exclude_system_log_tables):
    create_and_fill_table()

    session_id = new_session_id()
    instance.http_query(
        "CREATE TEMPORARY TABLE temp_tbl(s String)", params={"session_id": session_id}
    )
    instance.http_query(
        "INSERT INTO temp_tbl VALUES ('q'), ('w'), ('e')",
        params={"session_id": session_id},
    )

    instance.query("CREATE FUNCTION two_and_half AS (x) -> x * 2.5")

    instance.query("CREATE USER u1 IDENTIFIED BY 'qwe123' SETTINGS custom_a = 1")

    backup_name = new_backup_name()

    exclude_from_backup = []
    if exclude_system_log_tables:
        # See the list of log tables in src/Interpreters/SystemLog.cpp
        log_tables = [
            "query_log",
            "query_metric_log",
            "query_thread_log",
            "part_log",
            "trace_log",
            "crash_log",
            "text_log",
            "metric_log",
            "filesystem_cache_log",
            "filesystem_read_prefetches_log",
            "asynchronous_metric_log",
            "opentelemetry_span_log",
            "query_views_log",
            "zookeeper_log",
            "session_log",
            "transactions_info_log",
            "processors_profile_log",
            "asynchronous_insert_log",
            "backup_log",
            "error_log",
            "blob_storage_log",
            "aggregated_zookeeper_log",
            "zookeeper_connection_log",
            "background_schedule_pool_log",
        ]
        exclude_from_backup += ["system." + table_name for table_name in log_tables]

    backup_command = f"BACKUP ALL {'EXCEPT TABLES ' + ','.join(exclude_from_backup) if exclude_from_backup else ''} TO {backup_name}"

    instance.http_query(backup_command, params={"session_id": session_id})

    instance.query("DROP TABLE test.table")
    instance.query("DROP FUNCTION two_and_half")
    instance.query("DROP USER u1")

    restore_settings = []
    if not exclude_system_log_tables:
        restore_settings.append("allow_non_empty_tables=true")
    restore_command = f"RESTORE ALL FROM {backup_name} {'SETTINGS ' + ', '.join(restore_settings) if restore_settings else ''}"

    session_id = new_session_id()
    instance.http_query(
        restore_command, params={"session_id": session_id}, method="POST"
    )

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"

    assert instance.http_query(
        "SELECT * FROM temp_tbl ORDER BY s", params={"session_id": session_id}
    ) == TSV([["e"], ["q"], ["w"]])

    assert instance.query("SELECT two_and_half(6)") == "15\n"

    assert (
        instance.query("SHOW CREATE USER u1")
        == "CREATE USER u1 IDENTIFIED WITH sha256_password SETTINGS custom_a = 1\n"
    )

    instance.query("DROP TABLE test.table")
    instance.query("DROP FUNCTION two_and_half")
    instance.query("DROP USER u1")


@pytest.mark.parametrize("include_database_name", [False, True])
def test_backup_database_except(include_database_name):
    create_and_fill_table()

    session_id = new_session_id()
    instance.query(
        "CREATE TABLE test.omit_table (s String) ENGINE = MergeTree ORDER BY s",
    )

    omit_table_name = "test.omit_table" if include_database_name else "omit_table"
    backup_name = new_backup_name()
    backup_command = (
        f"BACKUP DATABASE test EXCEPT TABLES {omit_table_name} TO {backup_name}"
    )

    instance.http_query(backup_command, params={"session_id": session_id})

    instance.query("DROP TABLE test.table")
    instance.query("DROP TABLE test.omit_table")

    restore_command = f"RESTORE ALL FROM {backup_name}"

    session_id = new_session_id()
    instance.http_query(
        restore_command, params={"session_id": session_id}, method="POST"
    )

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    assert instance.query("EXISTS TABLE test.omit_table") == "0\n"

    instance.query("DROP TABLE test.table")


def test_operation_id():
    create_and_fill_table(n=30)

    backup_name = new_backup_name()

    first_id = uuid.uuid4().hex

    [id, status] = instance.query(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS id='{first_id}' ASYNC"
    ).split("\t")

    assert id == first_id
    assert status == "CREATING_BACKUP\n" or status == "BACKUP_CREATED\n"

    assert_eq_with_retry(
        instance,
        f"SELECT status, error FROM system.backups WHERE id='{first_id}'",
        TSV([["BACKUP_CREATED", ""]]),
    )

    instance.query("DROP TABLE test.table")

    second_id = uuid.uuid4().hex

    [id, status] = instance.query(
        f"RESTORE TABLE test.table FROM {backup_name} SETTINGS id='{second_id}' ASYNC"
    ).split("\t")

    assert id == second_id
    assert status == "RESTORING\n" or status == "RESTORED\n"

    assert_eq_with_retry(
        instance,
        f"SELECT status, error FROM system.backups WHERE id='{second_id}'",
        TSV([["RESTORED", ""]]),
    )

    other_backup_name = new_backup_name()

    # It is not allowed to use the same ID again.
    expected_error = "there is another restore with the same ID"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE test.table TO {other_backup_name} SETTINGS id='{second_id}'"
    )

    # system.backups still keeps information about the previous operation.
    assert instance.query(
        f"SELECT status, error FROM system.backups WHERE id='{second_id}'"
    ) == TSV([["RESTORED", ""]])


def test_system_backups():
    # Backup
    create_and_fill_table(n=30)

    backup_name = new_backup_name()
    id = instance.query(f"BACKUP TABLE test.table TO {backup_name}").split("\t")[0]

    info = get_backup_info_from_system_backups(by_id=id)
    escaped_backup_name = backup_name.replace("'", "\\'")
    assert info.name == escaped_backup_name
    assert info.status == "BACKUP_CREATED"
    assert info.error == ""
    assert info.num_files > 0
    assert info.total_size > 0
    assert info.start_time < info.end_time
    assert 0 < info.num_entries and info.num_entries <= info.num_files
    assert info.uncompressed_size > 0
    assert info.compressed_size == info.uncompressed_size
    assert info.files_read == 0
    assert info.bytes_read == 0

    files_in_backup_folder = find_files_in_backup_folder(backup_name)
    assert info.num_entries == len(files_in_backup_folder) - 1
    assert info.uncompressed_size == sum(
        os.path.getsize(f) for f in files_in_backup_folder
    )

    # The concrete values can change.
    info.num_files == 91
    info.total_size == 4973
    info.num_entries == 55
    info.uncompressed_size == 19701

    instance.query("DROP TABLE test.table")

    # Restore
    restore_query_id = uuid.uuid4().hex
    id = instance.query(
        f"RESTORE TABLE test.table FROM {backup_name}", query_id=restore_query_id
    ).split("\t")[0]

    def verify_restore_info():
        restore_info = get_backup_info_from_system_backups(by_id=id)
        restore_events = get_events_for_query(restore_query_id)
        return (
            restore_info.name == escaped_backup_name
            and restore_info.status == "RESTORED"
            and restore_info.error == ""
            and restore_info.start_time < restore_info.end_time
            and restore_info.num_files == info.num_files
            and restore_info.total_size == info.total_size
            and restore_info.num_entries == info.num_entries
            and restore_info.uncompressed_size == info.uncompressed_size
            and restore_info.compressed_size == info.compressed_size
            and restore_info.files_read + restore_events["RestorePartsSkippedFiles"]
            == restore_info.num_files
            and restore_info.bytes_read + restore_events["RestorePartsSkippedBytes"]
            == restore_info.total_size
        )

    wait_condition(verify_restore_info, lambda x: x)

    # Failed backup.
    backup_name = new_backup_name()
    expected_error = "Table test.non_existent_table was not found"
    assert expected_error in instance.query_and_get_error(
        f"BACKUP TABLE test.non_existent_table TO {backup_name}"
    )

    escaped_backup_name = backup_name.replace("'", "\\'")
    info = get_backup_info_from_system_backups(by_name=escaped_backup_name)

    assert info.status == "BACKUP_FAILED"
    assert expected_error in info.error
    assert info.num_files == 0
    assert info.total_size == 0
    assert info.num_entries == 0
    assert info.uncompressed_size == 0
    assert info.compressed_size == 0
    assert info.files_read == 0
    assert info.bytes_read == 0


def test_system_backups_read_counters_survive_a_stale_publisher():
    # A restore publishes its progress from inside each of its concurrent tasks, and every task
    # snapshots the counters before publishing them. This holds one task after its snapshot until
    # its siblings have restored everything, so it publishes the oldest counts last.
    instance.query("CREATE DATABASE test")
    # More partitions than the default 16 of `restore_threads`: when the first task reaches the
    # publish point the queued parts are still unread, so its snapshot is below the final counts.
    instance.query(
        "CREATE TABLE test.table(x UInt32, y String) ENGINE=MergeTree ORDER BY y PARTITION BY x % 24"
    )
    instance.query(
        "INSERT INTO test.table SELECT number, toString(number) FROM numbers(240)"
    )

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    # An undisturbed restore reads exactly the same files from the same backup, so it gives the
    # counts the disturbed restore below has to end up with.
    undisturbed_id = instance.query(
        f"RESTORE TABLE test.table AS test.undisturbed FROM {backup_name}"
    ).split("\t")[0]
    undisturbed = get_backup_info_from_system_backups(by_id=undisturbed_id)
    assert undisturbed.files_read > 0
    assert undisturbed.bytes_read > 0

    def restore_jobs_scheduled():
        return int(
            instance.query(
                "SELECT value FROM system.metrics WHERE metric = 'RestoreThreadsScheduled'"
            )
        )

    # A restore reports RESTORED from inside its own job, so the one above can still be counted
    # here. The barrier below counts jobs, so let it drain first or the baseline would be too high.
    wait_condition(
        restore_jobs_scheduled, lambda scheduled: scheduled == 0, max_attempts=100
    )

    try:
        instance.query(
            "SYSTEM ENABLE FAILPOINT restore_pause_before_data_restore_tasks"
        )
        restore_id = instance.query(
            f"RESTORE TABLE test.table AS test.restored FROM {backup_name} SETTINGS async = 1"
        ).split("\t")[0]
        instance.query(
            "SYSTEM WAIT FAILPOINT restore_pause_before_data_restore_tasks PAUSE",
            timeout=60,
        )
        # No data restore task is scheduled yet, so only this restore's own job is counted.
        assert restore_jobs_scheduled() == 1

        # Arm the publish pauses only now that the earlier stages have joined, then let the data
        # restore tasks run: the first of them to publish is held with its own snapshot.
        instance.query(
            "SYSTEM ENABLE FAILPOINT backups_pause_before_publishing_progress"
        )
        instance.query(
            "SYSTEM ENABLE FAILPOINT restore_pause_before_publishing_final_progress"
        )
        instance.query(
            "SYSTEM NOTIFY FAILPOINT restore_pause_before_data_restore_tasks"
        )
        instance.query(
            "SYSTEM WAIT FAILPOINT backups_pause_before_publishing_progress PAUSE",
            timeout=60,
        )

        # Wait until the held task is the only one left: every sibling has published by then, so
        # releasing it makes its own snapshot the last published one instead of leaving a straggler
        # to publish after it. They restored the remaining parts, hence the full counts.
        wait_condition(
            restore_jobs_scheduled, lambda scheduled: scheduled == 2, max_attempts=100
        )
        assert (
            get_backup_info_from_system_backups(by_id=restore_id).files_read
            == undisturbed.files_read
        )

        # Releasing the held task makes it publish its stale snapshot last. The restore then stops
        # right before the publication that follows the join, which is the state a restore used to
        # end in, so the counters can be read there rather than raced against their repair.
        instance.query(
            "SYSTEM NOTIFY FAILPOINT backups_pause_before_publishing_progress"
        )
        instance.query(
            "SYSTEM WAIT FAILPOINT restore_pause_before_publishing_final_progress PAUSE",
            timeout=60,
        )
        held = get_backup_info_from_system_backups(by_id=restore_id)
        assert held.files_read == undisturbed.files_read
        assert held.bytes_read == undisturbed.bytes_read

        instance.query(
            "SYSTEM NOTIFY FAILPOINT restore_pause_before_publishing_final_progress"
        )
        restored = wait_condition(
            lambda: get_backup_info_from_system_backups(by_id=restore_id),
            lambda info: info.status == "RESTORED",
            max_attempts=100,
        )
        assert restored.error == ""
        assert restored.files_read == undisturbed.files_read
        assert restored.bytes_read == undisturbed.bytes_read
        assert instance.query("SELECT count() FROM test.restored") == "240\n"
    finally:
        instance.query(
            "SYSTEM DISABLE FAILPOINT restore_pause_before_data_restore_tasks"
        )
        instance.query(
            "SYSTEM DISABLE FAILPOINT backups_pause_before_publishing_progress"
        )
        instance.query(
            "SYSTEM DISABLE FAILPOINT restore_pause_before_publishing_final_progress"
        )


def test_mutation():
    create_and_fill_table(engine="MergeTree ORDER BY tuple()", n=5)

    instance.query(
        "INSERT INTO test.table SELECT number, toString(number) FROM numbers(5, 5)"
    )

    instance.query(
        "INSERT INTO test.table SELECT number, toString(number) FROM numbers(10, 5)"
    )

    # Complete the first mutation synchronously so it's fully applied to all parts.
    instance.query(
        "ALTER TABLE test.table UPDATE x=x+1 WHERE 1 SETTINGS mutations_sync=1"
    )

    # Stop merges to prevent subsequent mutations from being applied,
    # ensuring they remain pending and deterministically appear in the backup.
    instance.query("SYSTEM STOP MERGES test.table")

    instance.query("ALTER TABLE test.table UPDATE x=x+1 WHERE 1")
    instance.query("ALTER TABLE test.table UPDATE x=x+1 WHERE 1")

    backup_name = new_backup_name()
    instance.query(f"BACKUP TABLE test.table TO {backup_name}")

    instance.query("SYSTEM START MERGES test.table")

    assert not has_mutation_in_backup("0000000004", backup_name, "test", "table")
    assert has_mutation_in_backup("0000000005", backup_name, "test", "table")
    assert has_mutation_in_backup("0000000006", backup_name, "test", "table")
    assert not has_mutation_in_backup("0000000007", backup_name, "test", "table")

    instance.query("DROP TABLE test.table")

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")


def test_tables_dependency():
    instance.query("CREATE DATABASE test")
    instance.query("CREATE DATABASE test2")

    # For this test we use random names of tables to check they're created according to their dependency (not just in alphabetic order).
    random_table_names = [f"{chr(ord('A')+i)}" for i in range(0, 15)]
    random.shuffle(random_table_names)
    random_table_names = [
        random.choice(["test", "test2"]) + "." + table_name
        for table_name in random_table_names
    ]
    print(f"random_table_names={random_table_names}")
    t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14, t15 = tuple(
        random_table_names
    )

    # Create a materialized view and a dictionary with a local table as source.
    instance.query(
        f"CREATE TABLE {t1} (x Int64, y String) ENGINE=MergeTree ORDER BY tuple()"
    )

    instance.query(
        f"CREATE TABLE {t2} (x Int64, y String) ENGINE=MergeTree ORDER BY tuple()"
    )

    instance.query(f"CREATE MATERIALIZED VIEW {t3} TO {t2} AS SELECT x, y FROM {t1}")

    instance.query(
        f"CREATE DICTIONARY {t4} (x Int64, y String) PRIMARY KEY x SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() TABLE '{t1.split('.')[1]}' DB '{t1.split('.')[0]}')) LAYOUT(FLAT()) LIFETIME(4)"
    )

    instance.query(f"CREATE TABLE {t5} AS dictionary({t4})")

    instance.query(
        f"CREATE TABLE {t6}(x Int64, y String DEFAULT dictGet({t4}, 'y', x)) ENGINE=MergeTree ORDER BY tuple()"
    )

    instance.query(f"CREATE VIEW {t7} AS SELECT sum(x) FROM (SELECT x FROM {t6})")

    instance.query(
        f"CREATE DICTIONARY {t8} (x Int64, y String) PRIMARY KEY x SOURCE(CLICKHOUSE(TABLE '{t1.split('.')[1]}' DB '{t1.split('.')[0]}')) LAYOUT(FLAT()) LIFETIME(9)"
    )

    instance.query(f"CREATE TABLE {t9}(a Int64) ENGINE=Log")

    instance.query(
        f"CREATE VIEW {t10}(x Int64, y String) AS SELECT * FROM {t1} WHERE x IN {t9}"
    )

    instance.query(
        f"CREATE VIEW {t11}(x Int64, y String) AS SELECT * FROM {t2} WHERE x NOT IN (SELECT a FROM {t9})"
    )

    instance.query(
        f"CREATE TABLE {t12} AS {t1} ENGINE = Buffer({t2.split('.')[0]}, {t2.split('.')[1]}, 16, 10, 100, 10000, 1000000, 10000000, 100000000)"
    )

    instance.query(
        f"CREATE TABLE {t13} AS {t1} ENGINE = Buffer((SELECT '{t2.split('.')[0]}'), (SELECT '{t2.split('.')[1]}'), 16, 10, 100, 10000, 1000000, 10000000, 100000000)",
        settings={"allow_nondeterministic_engine_arguments": 1},
    )

    instance.query(
        f"CREATE TABLE {t14} AS {t1} ENGINE = Buffer('', {t2.split('.')[1]}, 16, 10, 100, 10000, 1000000, 10000000, 100000000)",
        database=t2.split(".")[0],
    )

    instance.query(
        f"CREATE TABLE {t15} AS {t1} ENGINE = Buffer('', '', 16, 10, 100, 10000, 1000000, 10000000, 100000000)"
    )

    # Make backup.
    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test, DATABASE test2 TO {backup_name}")

    # Drop everything in reversive order.
    def drop():
        instance.query(f"DROP TABLE {t15} SYNC")
        instance.query(f"DROP TABLE {t14} SYNC")
        instance.query(f"DROP TABLE {t13} SYNC")
        instance.query(f"DROP TABLE {t12} SYNC")
        instance.query(f"DROP TABLE {t11} SYNC")
        instance.query(f"DROP TABLE {t10} SYNC")
        instance.query(f"DROP TABLE {t9} SYNC")
        instance.query(f"DROP DICTIONARY {t8}")
        instance.query(f"DROP TABLE {t7} SYNC")
        instance.query(f"DROP TABLE {t6} SYNC")
        instance.query(f"DROP TABLE {t5} SYNC")
        instance.query(f"DROP DICTIONARY {t4}")
        instance.query(f"DROP TABLE {t3} SYNC")
        instance.query(f"DROP TABLE {t2} SYNC")
        instance.query(f"DROP TABLE {t1} SYNC")
        instance.query("DROP DATABASE test SYNC")
        instance.query("DROP DATABASE test2 SYNC")

    drop()

    # Restore everything.
    instance.query(f"RESTORE ALL FROM {backup_name}")

    # Check everything is restored.
    assert instance.query(
        "SELECT concat(database, '.', name) AS c FROM system.tables WHERE database IN ['test', 'test2'] ORDER BY c"
    ) == TSV(sorted(random_table_names))

    # Check logs.
    instance.query("SYSTEM FLUSH LOGS")
    expect_in_logs = [
        f"Table {t1} has no dependencies (level 0)",
        f"Table {t2} has no dependencies (level 0)",
        (
            f"Table {t3} has 2 dependencies: {t1}, {t2} (level 1)",
            f"Table {t3} has 2 dependencies: {t2}, {t1} (level 1)",
        ),
        f"Table {t4} has 1 dependencies: {t1} (level 1)",
        f"Table {t5} has 1 dependencies: {t4} (level 2)",
        f"Table {t6} has 1 dependencies: {t4} (level 2)",
        f"Table {t7} has 1 dependencies: {t6} (level 3)",
        f"Table {t8} has 1 dependencies: {t1} (level 1)",
        f"Table {t9} has no dependencies (level 0)",
        (
            f"Table {t10} has 2 dependencies: {t1}, {t9} (level 1)",
            f"Table {t10} has 2 dependencies: {t9}, {t1} (level 1)",
        ),
        (
            f"Table {t11} has 2 dependencies: {t2}, {t9} (level 1)",
            f"Table {t11} has 2 dependencies: {t9}, {t2} (level 1)",
        ),
        f"Table {t12} has 1 dependencies: {t2} (level 1)",
        f"Table {t13} has 1 dependencies: {t2} (level 1)",
        f"Table {t14} has 1 dependencies: {t2} (level 1)",
        f"Table {t15} has no dependencies (level 0)",
    ]
    log_content = instance.grep_in_log("BackupMetadataFinder:")
    for expect in expect_in_logs:
        assert any(
            f"BackupMetadataFinder: {x}" in log_content for x in tuple(expect)
        ), f"Expected one of {tuple(expect)} in log, but not found"

    drop()


def test_required_privileges_with_partial_revokes():
    backup_name = new_backup_name()
    instance.query("CREATE USER u1")
    instance.query("GRANT SELECT ON *.* TO u1")
    instance.query("REVOKE SELECT ON system.zookeeper* FROM u1")
    instance.query("REVOKE SELECT ON foo.* FROM u1")

    instance.query(f"BACKUP TABLE system.users TO {backup_name}")
    instance.query("DROP USER u1")

    instance.query("CREATE USER u2")
    instance.query("GRANT SELECT ON *.* TO u2 WITH GRANT OPTION")
    instance.query("GRANT CREATE USER ON *.* TO u2")
    # backup_name is a Disk(...) locator, so restoring from it needs the DISK source grant.
    instance.query("GRANT READ ON DISK TO u2")
    instance.query("REVOKE SELECT ON system.zookeeper* FROM u2")
    instance.query("REVOKE SELECT ON foo.* FROM u2")

    instance.query(f"RESTORE ALL FROM {backup_name}", user="u2")
    instance.query("DROP USER u1")

    instance.query("REVOKE SELECT ON f* FROM u2")
    # To restore the backup we should have the SELECT permission on any table except system.zookeeper* and foo.*, but now we don't have it on f*.
    assert "Not enough privileges" in instance.query_and_get_error(
        f"RESTORE ALL FROM {backup_name}", user="u2"
    )


def test_rmv_no_definer():
    backup_name = new_backup_name()
    instance.query("CREATE DATABASE test")
    instance.query("CREATE USER u1")
    instance.query("GRANT CURRENT GRANTS ON *.* TO u1")
    instance.query("CREATE TABLE test.src (x UInt64) ENGINE = MergeTree ORDER BY x")
    instance.query("CREATE TABLE test.tgt (x UInt64) ENGINE = MergeTree ORDER BY x")
    instance.query(
        "CREATE MATERIALIZED VIEW test.rmv REFRESH EVERY 6 HOUR TO test.tgt (id UInt64) DEFINER = u1 SQL SECURITY DEFINER AS SELECT * FROM test.src"
    )

    instance.query(f"BACKUP DATABASE test TO {backup_name}")
    instance.query("DROP TABLE test.rmv")
    instance.query("DROP USER u1")

    instance.query(f"RESTORE ALL FROM {backup_name}")

    assert (
        instance.query(
            "SELECT name FROM system.tables where database='test' AND name='rmv'"
        ).strip()
        == "rmv"
    )


# Test for the "clickhouse_backupview" utility.

test_backupview_dir = os.path.abspath(
    os.path.join(script_dir, "../../../utils/backupview/test")
)
if test_backupview_dir not in sys.path:
    sys.path.append(test_backupview_dir)
import test_backupview as test_backupview_module


def test_backupview():
    if instance.is_built_with_sanitizer():
        return  # This test is actually for clickhouse_backupview, not for ClickHouse itself.
    test_backupview_module.test_backupview_1()


@pytest.mark.parametrize(
    "engine", ["MergeTree", "Log", "TinyLog", "StripeLog", "Memory"]
)
def test_restore_table_with_checksum_data_file_name(engine):
    backup_name = new_backup_name()
    create_and_fill_table(engine=engine)

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS data_file_name_generator='checksum'"
    )

    instance.query("DROP TABLE test.table")
    assert instance.query("EXISTS test.table") == "0\n"

    instance.query(f"RESTORE TABLE test.table FROM {backup_name}")
    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"


def test_incremental_backup_with_checksum_data_file_name():
    backup_name = new_backup_name()
    incremental_backup_name = new_backup_name()
    create_and_fill_table()

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    instance.query(
        f"BACKUP TABLE test.table TO {backup_name} SETTINGS data_file_name_generator='checksum'"
    )

    instance.query("INSERT INTO test.table VALUES (65, 'a'), (66, 'b')")

    assert instance.query("SELECT count(), sum(x) FROM test.table") == "102\t5081\n"
    instance.query(
        f"BACKUP TABLE test.table TO {incremental_backup_name} SETTINGS base_backup = {backup_name}, data_file_name_generator='checksum'"
    )

    instance.query(
        f"RESTORE TABLE test.table AS test.table2 FROM {incremental_backup_name}"
    )
    assert instance.query("SELECT count(), sum(x) FROM test.table2") == "102\t5081\n"


def test_async_backup_restore_with_max_execution_time_zero():
    """
    Regression test: async BACKUP/RESTORE with max_execution_time = 0 in query SETTINGS
    was incorrectly cancelled by the max_execution_time from the user's profile, even when
    the query explicitly set max_execution_time = 0 to disable the timeout.

    Root cause: QueryStatus cached limits.max_execution_time at construction time from the
    original query settings (profile value). BackupsWorker called applySettingsChanges()
    to apply BACKUP/RESTORE SETTINGS, updating the context — but not the cached
    ProcessListElement, so the old profile-level timeout still fired via checkTimeLimit().
    CancellationChecker was also registered with the old timeout at insert time.

    The test uses a PAUSEABLE_ONCE failpoint to stall the background task long enough
    for the profile-level timeout (500ms) to fire, which reliably triggers the bug.
    The instance_with_short_timeout node has max_execution_time = 0.5 in its default profile.
    """
    import time

    inst = instance_with_short_timeout

    # Only the BACKUP/RESTORE queries under test may run under the node's 0.5s profile timeout.
    no_timeout = {"max_execution_time": 0}

    def query(sql):
        return inst.query(sql, settings=no_timeout)

    backup_name = new_backup_name()
    query("CREATE DATABASE IF NOT EXISTS test")
    query("CREATE TABLE test.table(x UInt32, y String) ENGINE=MergeTree ORDER BY y PARTITION BY x%10")
    query("INSERT INTO test.table SELECT number, toString(number) FROM numbers(100)")

    try:
        # Pause backup before it starts so the 500ms profile-level timeout fires.
        query("SYSTEM ENABLE FAILPOINT backup_pause_on_start")
        [backup_id, _] = inst.query(
            f"BACKUP TABLE test.table TO {backup_name}"
            " SETTINGS async = 1, max_execution_time = 0",
        ).split("\t")

        query("SYSTEM WAIT FAILPOINT backup_pause_on_start PAUSE")
        time.sleep(0.7)  # exceed the 500ms profile-level timeout
        query("SYSTEM NOTIFY FAILPOINT backup_pause_on_start")

        assert_eq_with_retry(
            inst,
            f"SELECT status, error FROM system.backups WHERE id='{backup_id}'",
            TSV([["BACKUP_CREATED", ""]]),
            settings=no_timeout,
        )

        # Same for RESTORE.
        query("DROP TABLE test.table")
        query("SYSTEM ENABLE FAILPOINT restore_pause_on_start")
        [restore_id, _] = inst.query(
            f"RESTORE TABLE test.table FROM {backup_name}"
            " SETTINGS async = 1, max_execution_time = 0",
        ).split("\t")

        query("SYSTEM WAIT FAILPOINT restore_pause_on_start PAUSE")
        time.sleep(0.7)
        query("SYSTEM NOTIFY FAILPOINT restore_pause_on_start")

        assert_eq_with_retry(
            inst,
            f"SELECT status, error FROM system.backups WHERE id='{restore_id}'",
            TSV([["RESTORED", ""]]),
            settings=no_timeout,
        )

        assert query("SELECT count(), sum(x) FROM test.table") == "100\t4950\n"
    finally:
        query("SYSTEM DISABLE FAILPOINT backup_pause_on_start")
        query("SYSTEM DISABLE FAILPOINT restore_pause_on_start")
        query("DROP DATABASE IF EXISTS test")


def test_structure_only_restores_access_entities_and_udfs():
    """Verifies three things:
    1. structure_only=true alone does NOT restore access entities, UDFs, or table data (backward compat).
    2. structure_only=true with restore_access_entities=true, restore_functions=true restores
       access entities and UDFs, but not table data.
    3. structure_only=true with restore_table_data=true restores table data but not access/UDFs.
    4. Explicit false values override the default to omit the selected categories."""
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.table(x UInt32, y String) ENGINE=MergeTree ORDER BY x"
    )
    instance.query(
        "INSERT INTO test.table SELECT number, toString(number) FROM numbers(100)"
    )

    instance.query("CREATE USER u1 IDENTIFIED BY 'qwe123' SETTINGS custom_a = 1")
    instance.query("CREATE ROLE r1")
    instance.query("GRANT r1 TO u1")
    instance.query("CREATE SETTINGS PROFILE prof1 SETTINGS custom_b = 2 TO u1")
    instance.query("CREATE ROW POLICY rowpol1 ON test.table USING x < 50 TO u1")
    instance.query("CREATE QUOTA q1 TO r1")
    instance.query("CREATE FUNCTION linear_equation AS (x, k, b) -> k * x + b")

    backup_name = new_backup_name()
    instance.query(
        f"BACKUP DATABASE test,"
        f" TABLE system.users, TABLE system.roles,"
        f" TABLE system.settings_profiles, TABLE system.row_policies, TABLE system.quotas,"
        f" TABLE system.functions"
        f" TO {backup_name}"
    )

    # Drop the row policy before the database so the referenced table still exists.
    instance.query("DROP ROW POLICY rowpol1 ON test.table")
    instance.query("DROP DATABASE test")
    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1")
    instance.query("DROP SETTINGS PROFILE prof1")
    instance.query("DROP QUOTA q1")
    instance.query("DROP FUNCTION linear_equation")

    # Phase 1: structure_only alone does NOT restore access/UDFs (backward compat)
    structure_only_restore_id = uuid.uuid4().hex
    instance.query(
        f"RESTORE ALL FROM {backup_name}"
        f" SETTINGS id='{structure_only_restore_id}', structure_only=true"
    )

    assert (
        instance.query(
            "SELECT settings['restore_table_data'], settings['restore_access_entities'], "
            f"settings['restore_functions'] FROM system.backups WHERE id = '{structure_only_restore_id}'"
        )
        == "0\t0\t0\n"
    )
    instance.query("SYSTEM FLUSH LOGS backup_log")
    assert (
        instance.query(
            "SELECT settings['restore_table_data'], settings['restore_access_entities'], "
            f"settings['restore_functions'] FROM system.backup_log WHERE id = '{structure_only_restore_id}' AND status = 'RESTORED'"
        )
        == "0\t0\t0\n"
    )

    assert instance.query("EXISTS test.table") == "1\n"
    assert instance.query("SELECT count() FROM test.table") == "0\n"
    assert instance.query("SELECT count() FROM system.users WHERE name = 'u1'") == "0\n"
    assert instance.query("SELECT count() FROM system.roles WHERE name = 'r1'") == "0\n"
    assert instance.query("SELECT count() FROM system.settings_profiles WHERE name = 'prof1'") == "0\n"
    assert instance.query("SELECT count() FROM system.row_policies WHERE short_name = 'rowpol1'") == "0\n"
    assert instance.query("SELECT count() FROM system.quotas WHERE name = 'q1'") == "0\n"
    assert instance.query("SELECT count() FROM system.functions WHERE name = 'linear_equation'") == "0\n"

    instance.query("DROP DATABASE test")

    # Phase 4: explicit false overrides the default and skips table data only.
    instance.query(
        f"RESTORE ALL FROM {backup_name}" f" SETTINGS restore_table_data='false'"
    )

    assert instance.query("EXISTS test.table") == "1\n"
    # The restored row policy applies right away and admits `u1` only, so `default` cannot read the
    # table until it is gone.
    instance.query("DROP ROW POLICY rowpol1 ON test.table")
    assert instance.query("SELECT count() FROM test.table") == "0\n"
    assert (
        instance.query("SHOW CREATE USER u1")
        == "CREATE USER u1 IDENTIFIED WITH sha256_password SETTINGS custom_a = 1\n"
    )
    assert instance.query("SELECT linear_equation(2, 3, 1)") == "7\n"

    instance.query("DROP FUNCTION linear_equation")
    instance.query("DROP DATABASE test")
    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1")
    instance.query("DROP SETTINGS PROFILE prof1")
    instance.query("DROP QUOTA q1")

    # Phase 5: explicit false skips access entities and UDFs while preserving table data.
    instance.query(
        f"RESTORE ALL FROM {backup_name}"
        f" SETTINGS restore_access_entities='false', restore_functions='false'"
    )

    assert instance.query("EXISTS test.table") == "1\n"
    assert instance.query("SELECT count() FROM test.table") == "100\n"
    assert instance.query("SELECT count() FROM system.users WHERE name = 'u1'") == "0\n"
    assert instance.query("SELECT count() FROM system.roles WHERE name = 'r1'") == "0\n"
    assert instance.query("SELECT count() FROM system.settings_profiles WHERE name = 'prof1'") == "0\n"
    assert instance.query("SELECT count() FROM system.row_policies WHERE short_name = 'rowpol1'") == "0\n"
    assert instance.query("SELECT count() FROM system.quotas WHERE name = 'q1'") == "0\n"
    assert instance.query("SELECT count() FROM system.functions WHERE name = 'linear_equation'") == "0\n"

    instance.query("DROP DATABASE test")

    plain_restore_id = uuid.uuid4().hex
    instance.query(f"RESTORE ALL FROM {backup_name} SETTINGS id='{plain_restore_id}'")
    assert (
        instance.query(
            "SELECT settings['restore_table_data'], settings['restore_access_entities'], "
            f"settings['restore_functions'] FROM system.backups WHERE id = '{plain_restore_id}'"
        )
        == "1\t1\t1\n"
    )
    instance.query("SYSTEM FLUSH LOGS backup_log")
    assert (
        instance.query(
            "SELECT settings['restore_table_data'], settings['restore_access_entities'], "
            f"settings['restore_functions'] FROM system.backup_log WHERE id = '{plain_restore_id}' AND status = 'RESTORED'"
        )
        == "1\t1\t1\n"
    )

    instance.query("DROP FUNCTION linear_equation")
    instance.query("DROP ROW POLICY rowpol1 ON test.table")
    instance.query("DROP DATABASE test")
    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1")
    instance.query("DROP SETTINGS PROFILE prof1")
    instance.query("DROP QUOTA q1")

    # Phase 2: structure_only + restore_access_entities + restore_functions.
    # Quoted string values ('true'/'1') also exercise string parsing of the settings.
    instance.query(
        f"RESTORE ALL FROM {backup_name}"
        f" SETTINGS structure_only=true, restore_access_entities='true', restore_functions='1'"
    )

    assert instance.query("EXISTS test.table") == "1\n"

    # All access entity types were restored
    assert (
        instance.query("SHOW CREATE ROW POLICY rowpol1")
        == "CREATE ROW POLICY rowpol1 ON test.`table` FOR SELECT USING x < 50 TO u1\n"
    )
    # The restored row policy applies right away and admits `u1` only, so `default` cannot read the
    # table until it is gone.
    instance.query("DROP ROW POLICY rowpol1 ON test.table")

    # Table exists but has no data
    assert instance.query("SELECT count() FROM test.table") == "0\n"

    assert (
        instance.query("SHOW CREATE USER u1")
        == "CREATE USER u1 IDENTIFIED WITH sha256_password SETTINGS custom_a = 1\n"
    )
    assert instance.query("SHOW GRANTS FOR u1") == "GRANT r1 TO u1\n"
    assert instance.query("SHOW CREATE ROLE r1") == "CREATE ROLE r1\n"
    assert (
        instance.query("SHOW CREATE SETTINGS PROFILE prof1")
        == "CREATE SETTINGS PROFILE `prof1` SETTINGS custom_b = 2 TO u1\n"
    )
    assert instance.query("SHOW CREATE QUOTA q1") == "CREATE QUOTA q1 TO r1\n"

    # UDF was restored
    assert instance.query("SELECT linear_equation(2, 3, 1)") == "7\n"

    instance.query("DROP FUNCTION linear_equation")

    instance.query("DROP DATABASE test")
    instance.query("DROP USER u1")
    instance.query("DROP ROLE r1")
    instance.query("DROP SETTINGS PROFILE prof1")
    instance.query("DROP QUOTA q1")

    # Phase 3: structure_only + restore_table_data restores data but not access/UDFs
    instance.query(
        f"RESTORE ALL FROM {backup_name}"
        f" SETTINGS structure_only=true, restore_table_data=true"
    )

    # Table data was restored
    assert instance.query("EXISTS test.table") == "1\n"
    assert instance.query("SELECT count() FROM test.table") == "100\n"

    # Access entities and UDFs were NOT restored
    assert instance.query("SELECT count() FROM system.users WHERE name = 'u1'") == "0\n"
    assert instance.query("SELECT count() FROM system.roles WHERE name = 'r1'") == "0\n"
    assert instance.query("SELECT count() FROM system.settings_profiles WHERE name = 'prof1'") == "0\n"
    assert instance.query("SELECT count() FROM system.row_policies WHERE short_name = 'rowpol1'") == "0\n"
    assert instance.query("SELECT count() FROM system.quotas WHERE name = 'q1'") == "0\n"
    assert instance.query("SELECT count() FROM system.functions WHERE name = 'linear_equation'") == "0\n"

    instance.query("DROP DATABASE test")


def test_restore_granular_settings_reject_out_of_range_values():
    """These flags control whether table data / access entities / UDFs are restored, so parsing
    must fail closed: only 0/1/true/false are accepted. An out-of-range value such as 2 or -1, a
    fractional value such as 0.5, or an unparseable string must raise rather than silently being
    coerced to true."""
    instance.query("CREATE DATABASE test")
    instance.query(
        "CREATE TABLE test.table(x UInt32) ENGINE=MergeTree ORDER BY x"
    )
    backup_name = new_backup_name()
    instance.query(f"BACKUP DATABASE test TO {backup_name}")
    instance.query("DROP DATABASE test")

    for bad_value in ["2", "-1", "0.5", "'yes'"]:
        for setting in ["restore_table_data", "restore_access_entities", "restore_functions"]:
            assert "Exception" in instance.query_and_get_error(
                f"RESTORE DATABASE test FROM {backup_name} SETTINGS {setting}={bad_value}"
            )

    # A valid restore still works after the rejected attempts.
    instance.query(f"RESTORE DATABASE test FROM {backup_name} SETTINGS restore_table_data=1")
    assert instance.query("EXISTS test.table") == "1\n"

    instance.query("DROP DATABASE test")
