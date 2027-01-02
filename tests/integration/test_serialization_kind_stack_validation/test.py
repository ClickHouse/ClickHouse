# A part can have only the serialization kinds Default and Sparse in `serialization.json`.
# A part or a backup with another kind stack must not load, and the server must stay alive.
#
# The test edits files of parts and backups on disk, so it is an integration test.
# Each edit keeps the length of `serialization.json`: then `checksums.txt` of the part and the
# `.backup` metadata stay valid, because the server checks only the sizes of these files.
# `RESTORE` is the exception: it compares the hashes of the files with `checksums.txt`, so the test
# restores with `check_parts = 0` to reach the check of the kind stack.
# Thus the test does not depend on the names of the column files.

import base64
import json

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node", main_configs=["configs/backups_disk.xml"], stay_alive=True
)

SPARSE_OVER_SPARSE_ERROR = "Serialization kind Sparse is out of order in a kind stack: While checking serialization info of column 's'"
DETACHED_MAP_ERROR = "Unexpected serialization kind Detached in the received data: While checking serialization info of column 'm'"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def exec_root(cmd):
    return node.exec_in_container(["bash", "-c", cmd], privileged=True, user="root")


def set_s_kind(kind):
    def edit(columns):
        for entry in columns:
            if entry["name"] == "s":
                entry["kind"] = kind
        return columns

    return edit


def set_m_kind(kind):
    # The entry of `k` goes away to keep the file length. A column without an entry is Default.
    def edit(columns):
        columns = [entry for entry in columns if entry["name"] != "k"]
        columns.append({"kind": kind, "name": "m", "num_defaults": 0, "num_rows": 100})
        return columns

    return edit


BAD_EDITS = [
    pytest.param(
        "sparse_over_sparse",
        set_s_kind("SparseOverSparse"),
        SPARSE_OVER_SPARSE_ERROR,
        id="sparse_over_sparse",
    ),
    pytest.param(
        "detached_map", set_m_kind("Detached"), DETACHED_MAP_ERROR, id="detached_map"
    ),
]

# The same edits with a valid kind. They must load, so the bad edits fail only because of the kind stack.
VALID_EDITS = [
    pytest.param("sparse", set_s_kind("Sparse"), id="sparse"),
    pytest.param("default_map", set_m_kind("Default"), id="default_map"),
]


def edit_serialization_json(path, edit):
    old = base64.b64decode(exec_root(f"base64 -w0 {path}")).decode()
    info = json.loads(old)
    # `exact_num_defaults` is only a hint. Without it, there is space for longer kind names.
    for entry in info["columns"]:
        entry.pop("exact_num_defaults", None)
    info["columns"] = edit(info["columns"])
    new = json.dumps(info, separators=(",", ":"))
    assert len(new) <= len(old), (old, new)
    new = new[:-1] + " " * (len(old) - len(new)) + "}"

    # Write a new file and do not change the old one: a file of a backup can be a hard link to a file of a table.
    encoded = base64.b64encode(new.encode()).decode()
    exec_root(
        f"echo {encoded} | base64 -d > {path}.tmp && chown --reference={path} {path}.tmp "
        f"&& chmod --reference={path} {path}.tmp && mv {path}.tmp {path}"
    )
    assert base64.b64decode(exec_root(f"base64 -w0 {path}")).decode() == new


def create_table(table, num_parts):
    # Each INSERT makes one Wide part in full storage, so `serialization.json` is a file.
    # Most values of `s` are 0, so `s` is Sparse.
    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node.query(f"""
        CREATE TABLE {table} (k UInt64, s UInt64, m Map(String, UInt64))
        ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
            ratio_of_defaults_for_sparse_serialization = 0.5
        """)
    node.query(f"SYSTEM STOP MERGES {table}")
    for i in range(num_parts):
        node.query(
            f"INSERT INTO {table} SELECT number + {i * 100}, if(number % 10 = 0, number, 0), map('a', number + {i * 1000}) FROM numbers(100)"
        )

    database, name = split_name(table)
    assert (
        node.query(
            f"SELECT DISTINCT column, serialization_kind FROM system.parts_columns "
            f"WHERE database = '{database}' AND table = '{name}' AND active AND column IN ('m', 's') ORDER BY column"
        )
        == "m\tDefault\ns\tSparse\n"
    )
    return node.query(
        f"SELECT name FROM system.parts WHERE database = '{database}' AND table = '{name}' AND active ORDER BY name"
    ).split()


def split_name(table):
    return table.split(".") if "." in table else ("default", table)


def totals(*parts):
    # The expected `count(), sum(s), sum(m.key_a), sum(m['a'])` for the parts with these numbers.
    count = 100 * len(parts)
    sum_m = sum(4950 + 100000 * i for i in parts)
    return f"{count}\t{450 * len(parts)}\t{sum_m}\t{sum_m}\n"


def select_totals(table):
    return node.query(f"SELECT count(), sum(s), sum(m.key_a), sum(m['a']) FROM {table}")


def check_server_is_alive():
    assert node.query("SELECT 1") == "1\n"
    for text in ("Logical error", "LOGICAL_ERROR", "Received signal"):
        assert not node.contains_in_log(text), f"'{text}' is in the server log"


@pytest.mark.parametrize("name, edit, error", BAD_EDITS)
def test_attach_part_with_bad_kind_stack(started_cluster, name, edit, error):
    table = f"t_attach_{name}"
    bad_part, _ = create_table(table, 2)
    node.query(f"ALTER TABLE {table} DETACH PART '{bad_part}'")
    path = node.query(
        f"SELECT path FROM system.detached_parts WHERE database = 'default' AND table = '{table}' AND name = '{bad_part}'"
    ).strip()
    edit_serialization_json(f"{path}/serialization.json", edit)

    message = node.query_and_get_error(f"ALTER TABLE {table} ATTACH PART '{bad_part}'")
    assert "INCORRECT_DATA" in message and error in message, message

    # The part stays in `detached`, and the reads see only the other part.
    assert (
        node.query(
            f"SELECT name FROM system.detached_parts WHERE database = 'default' AND table = '{table}'"
        ).strip()
        == bad_part
    )
    assert select_totals(table) == totals(1)
    node.query(f"DROP TABLE {table} SYNC")
    check_server_is_alive()


@pytest.mark.parametrize("name, edit", VALID_EDITS)
def test_attach_part_with_valid_edit(started_cluster, name, edit):
    table = f"t_attach_valid_{name}"
    part, _ = create_table(table, 2)
    node.query(f"ALTER TABLE {table} DETACH PART '{part}'")
    path = node.query(
        f"SELECT path FROM system.detached_parts WHERE database = 'default' AND table = '{table}' AND name = '{part}'"
    ).strip()
    edit_serialization_json(f"{path}/serialization.json", edit)

    node.query(f"ALTER TABLE {table} ATTACH PART '{part}'")
    assert select_totals(table) == totals(0, 1)
    node.query(f"DROP TABLE {table} SYNC")
    check_server_is_alive()


def test_bad_parts_on_startup(started_cluster):
    table = "t_startup"
    sparse_part, map_part, good_part = create_table(table, 3)
    paths = dict(
        line.split("\t")
        for line in node.query(
            f"SELECT name, path FROM system.parts WHERE database = 'default' AND table = '{table}' AND active"
        ).splitlines()
    )

    node.stop_clickhouse()
    edit_serialization_json(
        f"{paths[sparse_part]}/serialization.json", set_s_kind("SparseOverSparse")
    )
    edit_serialization_json(
        f"{paths[map_part]}/serialization.json", set_m_kind("Detached")
    )
    node.start_clickhouse()

    # The table loads without the bad parts, and they go to `detached` as broken.
    assert node.query(
        f"SELECT name, reason FROM system.detached_parts WHERE database = 'default' AND table = '{table}' ORDER BY name"
    ) == "".join(
        f"broken-on-start_{part}\tbroken-on-start\n"
        for part in sorted([sparse_part, map_part])
    )
    assert (
        node.query(
            f"SELECT name FROM system.parts WHERE database = 'default' AND table = '{table}' AND active"
        ).strip()
        == good_part
    )
    assert select_totals(table) == totals(2)
    node.query(f"DROP TABLE {table} SYNC")
    check_server_is_alive()


def make_edited_backup(backup, edit):
    node.query("DROP DATABASE IF EXISTS db_kind_src SYNC")
    node.query("CREATE DATABASE db_kind_src")
    create_table("db_kind_src.tab", 1)
    exec_root(f"rm -rf /backups/{backup}")
    node.query(f"BACKUP DATABASE db_kind_src TO Disk('backups', '{backup}')")
    node.query("DROP DATABASE db_kind_src SYNC")

    paths = exec_root(f"find /backups/{backup} -name serialization.json").split()
    assert len(paths) == 1, paths
    # The `.backup` metadata keeps the old checksum: the server uses it only to find the file, and does not check the data.
    edit_serialization_json(paths[0], edit)


@pytest.mark.parametrize("name, edit, error", BAD_EDITS)
def test_backup_with_bad_kind_stack(started_cluster, name, edit, error):
    backup = f"kind_{name}"
    make_edited_backup(backup, edit)

    node.query("DROP DATABASE IF EXISTS db_kind_restored SYNC")
    message = node.query_and_get_error(
        f"RESTORE DATABASE db_kind_src AS db_kind_restored FROM Disk('backups', '{backup}') SETTINGS check_parts = 0"
    )
    assert "BACKUP_DAMAGED" in message and error in message, message
    node.query("DROP DATABASE IF EXISTS db_kind_restored SYNC")

    # A `Backup` database reads the parts from the backup. The bad part does not load.
    node.query("DROP DATABASE IF EXISTS db_kind_backup SYNC")
    node.query(
        f"CREATE DATABASE db_kind_backup ENGINE = Backup('db_kind_src', Disk('backups', '{backup}'))"
    )
    assert select_totals("db_kind_backup.tab") == "0\t0\t0\t0\n"
    broken = node.grep_in_log("is broken and needs manual correction")
    assert any(
        "db_kind_backup.tab" in line and error in line for line in broken.splitlines()
    ), broken
    node.query("DROP DATABASE db_kind_backup SYNC")
    check_server_is_alive()


@pytest.mark.parametrize("name, edit", VALID_EDITS)
def test_backup_with_valid_edit(started_cluster, name, edit):
    backup = f"kind_valid_{name}"
    make_edited_backup(backup, edit)

    node.query("DROP DATABASE IF EXISTS db_kind_restored SYNC")
    node.query(
        f"RESTORE DATABASE db_kind_src AS db_kind_restored FROM Disk('backups', '{backup}') SETTINGS check_parts = 0"
    )
    assert select_totals("db_kind_restored.tab") == totals(0)
    node.query("DROP DATABASE db_kind_restored SYNC")

    node.query("DROP DATABASE IF EXISTS db_kind_backup SYNC")
    node.query(
        f"CREATE DATABASE db_kind_backup ENGINE = Backup('db_kind_src', Disk('backups', '{backup}'))"
    )
    assert select_totals("db_kind_backup.tab") == totals(0)
    node.query("DROP DATABASE db_kind_backup SYNC")
    check_server_is_alive()
