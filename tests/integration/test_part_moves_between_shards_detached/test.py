import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

s0 = cluster.add_instance(
    "s0",
    main_configs=["configs/merge_tree.xml"],
    with_zookeeper=True,
)
s1 = cluster.add_instance(
    "s1",
    main_configs=["configs/merge_tree.xml", "configs/storage_configuration.xml"],
    with_zookeeper=True,
    tmpfs=[
        "/jbod1:size=100M",
        "/jbod2:size=100M",
        "/write_once:size=100M",
        "/read_only:size=100M",
        "/zero_copy:size=100M",
    ],
)

PART = "all_0_0_0"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def create_tables(prefix, dst_settings="", columns="k UInt64, v String"):
    """Two INDEPENDENT tables, so the destination only ever receives the part through the
    MOVE PART TO SHARD under test. Both start empty, so both name their first part all_0_0_0.

    The name carries a fresh suffix: the assertions below read the shared server log, so a repeated
    run must not match the previous one's lines."""
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    for node, shard, settings in ((s0, "s0", ""), (s1, "s1", dst_settings)):
        node.query(
            f"""
            DROP TABLE IF EXISTS {name} SYNC;
            CREATE TABLE {name} ({columns})
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{name}_{shard}', 'r1')
            ORDER BY k SETTINGS old_parts_lifetime = 100000{settings}
        """
        )
        node.query(f"SYSTEM STOP MERGES {name}")
    return name


def drop_tables(name):
    for node in (s0, s1):
        node.query(f"DROP TABLE IF EXISTS {name} SYNC")


def detached_rows(node, name, columns="name, disk"):
    # Only published parts have a parsed, prefix-less name (reason = ''). A refused clone is
    # retried, and each retry stages and then deletes directories under detached/ whose names
    # carry a prefix or do not parse; those must not count as rows here.
    return node.query(
        f"SELECT {columns} FROM system.detached_parts WHERE database = currentDatabase()"
        f" AND table = '{name}' AND reason = '' ORDER BY name, disk"
    ).strip()


def logged_for_table(node, name, substring):
    """Whether `substring` was logged for THIS table. The log is shared by every test on the
    node, so the table name has to be part of the match."""
    lines = node.grep_in_log(substring)
    return any(f".{name} (" in line for line in lines.splitlines())


def published_to_detached(node, name):
    return logged_for_table(node, name, f"Cloned part {PART} to detached directory")


def reused_detached_part(node, name):
    return logged_for_table(node, name, "is already in the detached directory with the same checksum")


def wait_for_move_state(node, name, state, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        actual = node.query(
            f"SELECT state FROM system.part_moves_between_shards"
            f" WHERE database = currentDatabase() AND table = '{name}'"
        ).strip()
        if actual == state:
            return
        assert time.monotonic() < deadline, f"move state is {actual!r}, expected {state!r}"
        time.sleep(0.5)


def wait_for_clone_outcome(node, name, timeout=120):
    """Return once the destination has acted on the clone. Refusing is the wanted outcome and is
    reported on its queue entry, which is retried forever; publishing over the occupant and
    mistaking it for our own leftover are the two failure modes, and both are returned here so the
    caller rejects them by name instead of timing out."""
    deadline = time.monotonic() + timeout
    while True:
        exception = node.query(
            f"SELECT last_exception FROM system.replication_queue"
            f" WHERE database = currentDatabase() AND table = '{name}'"
            f" AND type = 'CLONE_PART_FROM_SHARD'"
        ).strip()
        if (
            "DIRECTORY_ALREADY_EXISTS" in exception
            or published_to_detached(node, name)
            or reused_detached_part(node, name)
        ):
            return
        assert time.monotonic() < deadline, f"clone did not run, last exception: {exception!r}"
        time.sleep(0.5)


def move_to_shard(name):
    s0.query(
        f"ALTER TABLE {name} MOVE PART '{PART}' TO SHARD '/clickhouse/tables/{name}_s1'"
    )


def set_read_only(read_only, timeout=60):
    """Make the `read_only` disk's filesystem read-only (a read-only bind mount over it) or writable
    again, and wait until the disk check thread reports it."""
    mode = "ro" if read_only else "rw"
    deadline = time.monotonic() + timeout
    if read_only:
        s1.exec_in_container(["mount", "--bind", "/read_only", "/read_only"], user="root")
    # The check thread writes a probe file there, so the remount can fail as busy for a moment.
    while True:
        try:
            s1.exec_in_container(["mount", "-o", f"remount,{mode},bind", "/read_only"], user="root")
            break
        except Exception:
            assert time.monotonic() < deadline, f"cannot remount /read_only as {mode}"
            time.sleep(0.5)
    if not read_only:
        s1.exec_in_container(["umount", "/read_only"], user="root", nothrow=True)
    while True:
        actual = s1.query("SELECT is_read_only FROM system.disks WHERE name = 'read_only'").strip()
        if actual == str(int(read_only)):
            return
        assert time.monotonic() < deadline, f"disk read_only reports is_read_only = {actual}"
        time.sleep(0.2)


def test_move_does_not_destroy_foreign_detached_part(started_cluster):
    """The destination parked its own part under the name the incoming clone wants."""
    name = create_tables("t_conflict")

    s0.query(f"INSERT INTO {name} VALUES (1, 'from_s0')")
    s1.query(f"INSERT INTO {name} VALUES (2, 'parked_on_s1')")
    s1.query(f"ALTER TABLE {name} DETACH PART '{PART}'")
    detached_bytes = s1.query(
        f"SELECT bytes_on_disk FROM system.detached_parts WHERE database = currentDatabase()"
        f" AND table = '{name}' AND name = '{PART}'"
    ).strip()

    move_to_shard(name)
    wait_for_clone_outcome(s1, name)

    assert not published_to_detached(s1, name), "clone published over an occupied name"
    assert not reused_detached_part(s1, name), "a foreign part was mistaken for our own leftover"
    # Still exactly one detached/<part>, same size, and it still holds the parked row.
    assert detached_rows(s1, name, "name") == PART
    assert (
        s1.query(
            f"SELECT bytes_on_disk FROM system.detached_parts WHERE database = currentDatabase()"
            f" AND table = '{name}' AND name = '{PART}'"
        ).strip()
        == detached_bytes
    )
    s1.query(f"ALTER TABLE {name} ATTACH PART '{PART}'")
    assert s1.query(f"SELECT v FROM {name} WHERE k = 2").strip() == "parked_on_s1"

    # The refusal is recoverable: freeing the name lets the retried entry finish the move.
    wait_for_move_state(s0, name, "DONE")
    assert s0.query(f"SELECT count() FROM {name}").strip() == "0"
    assert s1.query(f"SELECT k, v FROM {name} ORDER BY k").strip() == "1\tfrom_s0\n2\tparked_on_s1"

    drop_tables(name)


def test_move_refuses_conflict_on_another_disk(started_cluster):
    """The conflicting directory sits on another disk of the destination's policy.

    `rename`'s own guard only looks at the clone's own disk, so without a table-wide check the
    clone publishes and two logical detached/<part> exist until ATTACH consumes one."""
    name = create_tables("t_disks", dst_settings=", storage_policy = 'two_disks'")

    s0.query(f"INSERT INTO {name} VALUES (1, 'from_s0')")
    s1.query(f"INSERT INTO {name} VALUES (2, 'parked_on_s1')")
    s1.query(f"ALTER TABLE {name} MOVE PART '{PART}' TO DISK 'jbod2'")
    s1.query(f"ALTER TABLE {name} DETACH PART '{PART}'")
    # The clone reserves from the first volume, so the two sides are provably on different disks -
    # otherwise this degenerates into the single-disk case above.
    assert detached_rows(s1, name) == f"{PART}\tjbod2"

    move_to_shard(name)
    wait_for_clone_outcome(s1, name)

    assert not published_to_detached(s1, name), "clone published over an occupied name"
    assert not reused_detached_part(s1, name), "a foreign part was mistaken for our own leftover"
    assert detached_rows(s1, name) == f"{PART}\tjbod2"

    s1.query(f"ALTER TABLE {name} ATTACH PART '{PART}'")
    wait_for_move_state(s0, name, "DONE")
    assert s1.query(f"SELECT k, v FROM {name} ORDER BY k").strip() == "1\tfrom_s0\n2\tparked_on_s1"

    drop_tables(name)


def test_move_reuses_its_own_published_part(started_cluster):
    """A checksum-identical occupant is this entry's own earlier publication, so the retried
    entry must accept it: refusing here would stall the move before DESTINATION_ATTACH.

    FETCH PART leaves exactly what an interrupted attempt of the clone leaves - the same part,
    fetched from the same replica, under its canonical detached name."""
    name = create_tables("t_leftover")

    s0.query(f"INSERT INTO {name} VALUES (1, 'from_s0')")
    s1.query(f"ALTER TABLE {name} FETCH PART '{PART}' FROM '/clickhouse/tables/{name}_s0'")
    assert detached_rows(s1, name, "name") == PART

    move_to_shard(name)
    wait_for_move_state(s0, name, "DONE")

    assert reused_detached_part(s1, name), "the identical occupant was not reused"
    assert not published_to_detached(s1, name), "the clone republished over an identical occupant"
    assert s0.query(f"SELECT count() FROM {name}").strip() == "0"
    assert s1.query(f"SELECT k, v FROM {name} ORDER BY k").strip() == "1\tfrom_s0"

    drop_tables(name)


@pytest.mark.parametrize(
    "disk, is_read_only_and_write_once",
    [
        # Plain metadata makes the disk write-once.
        ("write_once", "0\t1"),
        # A local disk whose filesystem turned read-only. `getDetachedParts` skips the two
        # independently, so each needs its own case.
        ("read_only", "1\t0"),
    ],
)
def test_move_refuses_conflict_on_a_disk_attach_cannot_see(
    started_cluster, disk, is_read_only_and_write_once
):
    """The occupant sits on a disk that `getDetachedParts` deliberately skips.

    `DESTINATION_ATTACH` builds its candidates from that enumeration, so accepting such an
    occupant as this entry's own publication would report success here and then fail at attach
    time with an unrelated-looking NO_REPLICA_HAS_PART. Reuse has to mean "the publication attach
    will consume", so the clone must refuse here instead."""
    name = create_tables("t_hidden", dst_settings=f", storage_policy = 'with_{disk}'")

    s0.query(f"INSERT INTO {name} VALUES (1, 'from_s0')")
    # Neither disk accepts FETCH PART or MOVE PART, which is why such an occupant only ever arrives
    # as a directory - "produced on another machine", as getDetachedParts puts it, or left there
    # before the filesystem turned read-only. The copy is byte-identical to the part the move will
    # fetch, so only the disk makes it unreusable.
    src_part = s0.query(
        f"SELECT path FROM system.parts WHERE database = currentDatabase()"
        f" AND table = '{name}' AND active"
    ).strip().rstrip("/")
    dst_uuid = s1.query(
        f"SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase()"
        f" AND name = '{name}'"
    ).strip()
    detached_dir = f"/{disk}/store/{dst_uuid[:3]}/{dst_uuid}/detached"
    occupant = f"{detached_dir}/{PART}"
    started_cluster.copy_file_from_container_to_container(s0, src_part, s1, "/tmp/")
    s1.exec_in_container(
        ["bash", "-c", f"mkdir -p {detached_dir} && cp -r /tmp/{PART} {occupant}"]
    )

    try:
        if disk == "read_only":
            set_read_only(True)
        assert (
            s1.query(f"SELECT is_read_only, is_write_once FROM system.disks WHERE name = '{disk}'").strip()
            == is_read_only_and_write_once
        )
        # The premise of the whole test: the probe finds it, the enumeration does not.
        assert detached_rows(s1, name) == "", "the occupant must be invisible to getDetachedParts"

        move_to_shard(name)
        wait_for_clone_outcome(s1, name)

        assert not reused_detached_part(s1, name), "an occupant ATTACH cannot see was reused"
        assert not published_to_detached(s1, name), "clone published over an occupied name"
        assert "DIRECTORY_ALREADY_EXISTS" in s1.query(
            f"SELECT last_exception FROM system.replication_queue"
            f" WHERE database = currentDatabase() AND table = '{name}'"
            f" AND type = 'CLONE_PART_FROM_SHARD'"
        ), "the refusal has to name the conflict on this entry, not stall later at attach"
        # Never modified, never removed.
        assert (
            s1.exec_in_container(["bash", "-c", f"cd {occupant} && md5sum * | sort"])
            == s1.exec_in_container(["bash", "-c", f"cd /tmp/{PART} && md5sum * | sort"])
        )
    finally:
        if disk == "read_only":
            set_read_only(False)

    drop_tables(name)


@pytest.mark.parametrize(
    "prefix, columns, insert, unchecked_file, edit",
    [
        # A different declared type: the data files read as something else.
        (
            "t_columns", "k UInt64, v String", "SELECT 1, 'from_s0'",
            "columns.txt", "s/`k` UInt64/`k` Int64/",
        ),
        # A different AggregateFunction serialization version: same type, other state encoding.
        # `AggregateFunction(1, ...)` and `AggregateFunction(...)` parse to types that compare
        # equal, because `IDataType::equals` drops the version - so only the bytes tell them
        # apart, and version 0 of groupBitmap omits the leading flag version 1 writes.
        (
            "t_version",
            "k UInt64, v String, s AggregateFunction(1, groupBitmap, UInt32)",
            "SELECT 1, 'from_s0', groupBitmapState(toUInt32(1))",
            "columns.txt", "s/AggregateFunction(1, groupBitmap/AggregateFunction(0, groupBitmap/",
        ),
        # A different substream order: a Compact part's marks are indexed by the positions this
        # file records, so reordering two of them makes the same bytes read as other subcolumns.
        # The edit is a permutation, not a rename, so the file stays valid.
        (
            "t_substreams", "k UInt64, v String, t Tuple(a String, b String)",
            "SELECT 1, 'from_s0', ('x', 'y')",
            "columns_substreams.txt",
            "/^\\tt%2Ea$/{h;d};/^\\tt%2Eb\\.size$/{G}",
        ),
        # The same, one level down: what the parent's checksums roll up for a projection is the
        # projection's own total checksum, which excludes its columns.txt as the parent's does.
        (
            "t_projection",
            "k UInt64, v String, PROJECTION p (SELECT v, count() GROUP BY v)",
            "SELECT 1, 'from_s0'",
            "p.proj/columns.txt", "s/`v` String/`v` FixedString(7)/",
        ),
        # A different metadata version: it decides which ALTER conversions count as applied to
        # this data, so the same bytes are read through a different schema.
        (
            "t_metadata_version", "k UInt64, v String", "SELECT 1, 'from_s0'",
            "metadata_version.txt", "s/^0$/1/",
        ),
        # An unreadable default codec: with every column coded explicitly, nothing else records
        # it, so `ATTACH_PART` cannot load the part.
        (
            "t_default_codec", "k UInt64 CODEC(ZSTD(1)), v String CODEC(ZSTD(1))",
            "SELECT 1, 'from_s0'", "default_compression_codec.txt", "d",
        ),
    ],
)
def test_move_refuses_occupant_with_same_checksum_and_other_metadata(
    started_cluster, prefix, columns, insert, unchecked_file, edit
):
    """The occupant's data files are byte-identical, but the metadata describing them is not.

    Neither `columns.txt` nor `columns_substreams.txt` is part of the checksums, so such an
    occupant shares the incoming part's total checksum. `ATTACH_PART` filters detached candidates
    by that checksum alone, so accepting it here attaches a part whose data reads differently and
    `SOURCE_DROP` then deletes the only correct copy."""
    name = create_tables(prefix, columns=columns)

    s0.query(f"INSERT INTO {name} {insert}")
    # An interrupted attempt of this very clone is what the reuse branch exists for, so start from
    # exactly that - then change only the unchecked file, leaving the checksums identical.
    s1.query(f"ALTER TABLE {name} FETCH PART '{PART}' FROM '/clickhouse/tables/{name}_s0'")
    occupant = s1.query(
        f"SELECT path FROM system.detached_parts WHERE database = currentDatabase()"
        f" AND table = '{name}' AND name = '{PART}'"
    ).strip().rstrip("/")
    before_checksums = s1.exec_in_container(["bash", "-c", f"cd {occupant} && md5sum checksums.txt"])
    before = s1.exec_in_container(["bash", "-c", f"cat {occupant}/{unchecked_file}"])
    s1.exec_in_container(["bash", "-c", f"sed -i '{edit}' {occupant}/{unchecked_file}"])
    edited = s1.exec_in_container(["bash", "-c", f"cat {occupant}/{unchecked_file}"])
    # The premise: the file really changed, and checksums.txt - which is what the total checksum
    # is computed from - did not, so the checksums still match on both sides.
    assert edited != before, f"the edit did not change {unchecked_file}"
    assert s1.exec_in_container(["bash", "-c", f"cd {occupant} && md5sum checksums.txt"]) == before_checksums

    move_to_shard(name)
    wait_for_clone_outcome(s1, name)

    assert not reused_detached_part(s1, name), "an occupant with other metadata was reused"
    assert not published_to_detached(s1, name), "clone published over an occupied name"
    assert "DIRECTORY_ALREADY_EXISTS" in s1.query(
        f"SELECT last_exception FROM system.replication_queue"
        f" WHERE database = currentDatabase() AND table = '{name}'"
        f" AND type = 'CLONE_PART_FROM_SHARD'"
    ), "the refusal has to name the conflict on this entry"
    assert s1.exec_in_container(["bash", "-c", f"cat {occupant}/{unchecked_file}"]) == edited

    # Recoverable: dropping the occupant lets the retried entry finish the move with the part the
    # source actually holds.
    s1.query(
        f"ALTER TABLE {name} DROP DETACHED PART '{PART}'", settings={"allow_drop_detached": 1}
    )
    wait_for_move_state(s0, name, "DONE")
    assert s1.query(f"SELECT k, v FROM {name} ORDER BY k").strip() == "1\tfrom_s0"

    drop_tables(name)


def test_move_refuses_occupant_with_other_invalidated_system_columns(started_cluster):
    """`invalidated_system_columns.txt` is excluded from the checksums as well. It names the
    physically stored `_block_number` / `_block_offset` values the part disclaims, so an occupant
    that differs only there is not this entry's publication either."""
    name = create_tables("t_invalidated")

    s0.query(f"INSERT INTO {name} VALUES (1, 'from_s0')")
    s1.query(f"ALTER TABLE {name} FETCH PART '{PART}' FROM '/clickhouse/tables/{name}_s0'")
    occupant = s1.query(
        f"SELECT path FROM system.detached_parts WHERE database = currentDatabase()"
        f" AND table = '{name}' AND name = '{PART}'"
    ).strip().rstrip("/")
    before_checksums = s1.exec_in_container(["bash", "-c", f"cd {occupant} && md5sum checksums.txt"])
    # A plain INSERT writes no such file, so the occupant gains one and nothing else changes.
    s1.exec_in_container(
        ["bash", "-c", f"cd {occupant} && test ! -e invalidated_system_columns.txt"
         f" && printf '_block_number\\n' > invalidated_system_columns.txt"]
    )
    assert s1.exec_in_container(["bash", "-c", f"cd {occupant} && md5sum checksums.txt"]) == before_checksums

    move_to_shard(name)
    wait_for_clone_outcome(s1, name)

    assert not reused_detached_part(s1, name), "an occupant with other invalidated columns was reused"
    assert not published_to_detached(s1, name), "clone published over an occupied name"
    assert "DIRECTORY_ALREADY_EXISTS" in s1.query(
        f"SELECT last_exception FROM system.replication_queue"
        f" WHERE database = currentDatabase() AND table = '{name}'"
        f" AND type = 'CLONE_PART_FROM_SHARD'"
    ), "the refusal has to name the conflict on this entry"

    s1.query(
        f"ALTER TABLE {name} DROP DETACHED PART '{PART}'", settings={"allow_drop_detached": 1}
    )
    wait_for_move_state(s0, name, "DONE")
    assert s1.query(f"SELECT k, v FROM {name} ORDER BY k").strip() == "1\tfrom_s0"

    drop_tables(name)


ZERO_COPY = ", storage_policy = 'zero_copy', allow_remote_fs_zero_copy_replication = 1"


def zero_copy_objects():
    # Removed objects are deleted in the background.
    s1.query("SYSTEM WAIT BLOBS CLEANUP 'zero_copy'")
    return int(s1.exec_in_container(["bash", "-c", "find /zero_copy -type f | wc -l"]).strip())


def zero_copy_objects_between_attempts(name, attempts, timeout=120):
    """The object count once `attempts` clone attempts have run and none is running. An attempt
    starting during the count changes `num_tries`, so the count is retaken."""
    query = (
        f"SELECT num_tries, is_currently_executing FROM system.replication_queue"
        f" WHERE database = currentDatabase() AND table = '{name}'"
        f" AND type = 'CLONE_PART_FROM_SHARD'"
    )
    deadline = time.monotonic() + timeout
    while True:
        before = s1.query(query).strip()
        if before and int(before.split("\t")[0]) >= attempts and before.split("\t")[1] == "0":
            count = zero_copy_objects()
            if s1.query(query).strip() == before:
                return int(before.split("\t")[0]), count
        assert time.monotonic() < deadline, f"clone attempts: {before!r}, expected {attempts}"
        time.sleep(0.1)


def test_refused_clone_removes_its_objects_with_zero_copy(started_cluster):
    """A full copy fetched onto a zero-copy disk owns its objects. The refusal is retried until
    the name is freed, so each discarded copy has to take its objects with it."""
    name = create_tables("t_zero_copy_refused", dst_settings=ZERO_COPY)

    s0.query(f"INSERT INTO {name} SELECT number, toString(number) FROM numbers(1000)")
    s1.query(f"INSERT INTO {name} VALUES (2, 'parked_on_s1')")
    s1.query(f"ALTER TABLE {name} DETACH PART '{PART}'")

    move_to_shard(name)
    tries, first = zero_copy_objects_between_attempts(name, 2)
    later_tries, later = zero_copy_objects_between_attempts(name, tries + 3)
    assert later == first, f"{later - first} objects left by attempts {tries + 1}..{later_tries}"
    assert not published_to_detached(s1, name), "clone published over an occupied name"

    s1.query(
        f"ALTER TABLE {name} DROP DETACHED PART '{PART}'", settings={"allow_drop_detached": 1}
    )
    wait_for_move_state(s0, name, "DONE")
    assert s1.query(f"SELECT count() FROM {name}").strip() == "1000"

    drop_tables(name)


def test_move_without_conflict(started_cluster):
    """Control: passes on unpatched master too, so the suite above is specific to the conflict."""
    name = create_tables("t_control")

    s0.query(f"INSERT INTO {name} VALUES (1, 'from_s0')")

    move_to_shard(name)
    wait_for_move_state(s0, name, "DONE")

    assert s0.query(f"SELECT count() FROM {name}").strip() == "0"
    assert s1.query(f"SELECT k, v FROM {name} ORDER BY k").strip() == "1\tfrom_s0"
    assert detached_rows(s1, name, "name") == ""

    drop_tables(name)
