import logging
import shlex
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster

logging.getLogger().setLevel(logging.INFO)
logging.getLogger().addHandler(logging.StreamHandler())

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.d/storage_policy.xml"],
    stay_alive=True,
    with_minio=True,
    # UNIQUE KEY reads and writes both open a transaction, and `TransactionLog` loads from
    # Keeper, so every query here needs one.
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
    # The tests operate on local part/metadata files directly; with the remote
    # database disk ("db disk" CI flavor) the table metadata .sql lives in S3
    # and the metadata edit below would have nothing to sed.
    with_remote_database_disk=False,
)

# The default `storage_policy` has a disk without append support, so `RESET SETTING storage_policy` switches to it.
node_plain_rewritable_default = cluster.add_instance(
    "node_plain_rewritable_default",
    main_configs=[
        "configs/config.d/storage_policy.xml",
        "configs/config.d/merge_tree_default_policy.xml",
    ],
    with_minio=True,
    with_zookeeper=True,
    keeper_required_feature_flags=[
        "filtered_list",
        "multi_read",
        "list_with_stat_and_data",
        "check_stat",
        "create_if_not_exists",
        "try_remove",
    ],
)

# The default profile limits reads, and the dense-index rebuild must not inherit that.
node_read_limits = cluster.add_instance(
    "node_read_limits",
    user_configs=["configs/users.d/read_limits.xml"],
    with_zookeeper=True,
    keeper_required_feature_flags=[
        "filtered_list",
        "multi_read",
        "list_with_stat_and_data",
        "check_stat",
    ],
    with_remote_database_disk=False,
)

UK_SETTINGS = {"enable_unique_key": "1"}

EXPECTED_ROWS = "10\ta\n20\tb\n30\tc\n"


def bash(node, command):
    return node.exec_in_container(["bash", "-c", command], privileged=True, user="root")


def get_active_part_path(node, table):
    # Only meaningful for local disks: `system.parts.path` is relative for
    # object storage. The tests that edit files on disk all use local tables.
    # Requiring exactly one active part also guards against a stray background
    # merge silently turning this into a two-line result.
    rows = node.query(
        f"SELECT path FROM system.parts WHERE database = 'default' AND table = '{table}' AND active"
    ).splitlines()
    assert len(rows) == 1, f"Expected exactly one active part, got {rows}"
    path = rows[0].strip()
    assert path.startswith("/"), f"Path is relative: {path}"
    return path


def file_exists(node, path):
    return bash(node, f"test -f {shlex.quote(path)} && echo yes || echo no").strip() == "yes"


def file_size(node, path):
    return int(bash(node, f"stat -c%s {shlex.quote(path)}").strip())


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_unique_key_sst_roundtrip_on_s3(started_cluster):
    # UNIQUE KEY on S3: SST sidecar read/write through IDataPartStorage.
    # The SST reader/writer goes through IDataPartStorage::readFile/writeFile,
    # so it works on any disk type. This test verifies the round-trip on S3.
    node.query("DROP TABLE IF EXISTS uk_s3_roundtrip")
    node.query(
        """
        CREATE TABLE uk_s3_roundtrip (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS disk = 's3_disk', min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query(
        "INSERT INTO uk_s3_roundtrip VALUES (10, 'a'), (20, 'b'), (30, 'c')",
        settings=UK_SETTINGS,
    )
    assert node.query("SELECT id, v FROM uk_s3_roundtrip ORDER BY id") == EXPECTED_ROWS

    # DETACH + ATTACH: load-time validation reads the SST sidecar back from
    # S3 through IDataPartStorage.
    node.query("DETACH TABLE uk_s3_roundtrip SYNC")
    node.query("ATTACH TABLE uk_s3_roundtrip", settings=UK_SETTINGS)
    assert (
        node.query(
            """
            SELECT count() FROM system.parts
            WHERE database = currentDatabase() AND table = 'uk_s3_roundtrip' AND active
            """
        )
        == "1\n"
    )
    assert node.query("SELECT id, v FROM uk_s3_roundtrip ORDER BY id") == EXPECTED_ROWS

    node.query("DROP TABLE uk_s3_roundtrip")


def test_unique_key_on_s3_survives_restart(started_cluster):
    # Restart the whole node: parts are re-loaded from S3 and the SST sidecar
    # is re-read on startup.
    node.query("DROP TABLE IF EXISTS uk_s3_restart")
    node.query(
        """
        CREATE TABLE uk_s3_restart (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS disk = 's3_disk', min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query(
        "INSERT INTO uk_s3_restart VALUES (10, 'a'), (20, 'b'), (30, 'c')",
        settings=UK_SETTINGS,
    )

    node.restart_clickhouse()
    assert node.query("SELECT id, v FROM uk_s3_restart ORDER BY id") == EXPECTED_ROWS

    node.query("DROP TABLE uk_s3_restart")


def test_unique_key_switch_policy_to_s3(started_cluster):
    # Route a UNIQUE KEY table's parts to remote storage after creation. UK
    # tables reject `ALTER ... PARTITION` (so no `MOVE PARTITION`) and
    # `MODIFY SETTING disk` can't switch a local table to S3 (its single-disk
    # temp policy fails checkCompatibleWith), so the only supported path is
    # `MODIFY SETTING storage_policy` to `s3_extending` - a policy that keeps
    # the old `default` volume/disk (for checkCompatibleWith) and puts S3 first,
    # so new inserts (and their `unique_key_index.sst`) land on S3.
    node.query("DROP TABLE IF EXISTS uk_local SYNC")
    node.query(
        """
        CREATE TABLE uk_local (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
                 max_bytes_to_merge_at_max_space_in_pool = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query(
        "INSERT INTO uk_local VALUES (10, 'a'), (20, 'b'), (30, 'c')",
        settings=UK_SETTINGS,
    )

    node.query(
        "ALTER TABLE uk_local MODIFY SETTING storage_policy = 's3_extending'",
        settings=UK_SETTINGS,
    )

    # The pre-ALTER part stays on the local disk and remains readable.
    assert node.query("SELECT id, v FROM uk_local ORDER BY id") == EXPECTED_ROWS

    # A new insert writes its part (and `unique_key_index.sst`) onto the S3 disk.
    node.query("INSERT INTO uk_local VALUES (40, 'd')", settings=UK_SETTINGS)

    # Locate the new part by the row it holds (`_part`). Merges are disabled for
    # this table, so the part named by the subquery is still the active one.
    assert node.query(
        "SELECT disk_name FROM system.parts WHERE database = 'default' AND table = 'uk_local'"
        " AND active AND name = (SELECT _part FROM uk_local WHERE id = 40)"
    ).strip() == "s3_disk"

    # And it reads back through the S3-backed SST.
    assert node.query("SELECT id, v FROM uk_local ORDER BY id") == "10\ta\n20\tb\n30\tc\n40\td\n"

    node.query("DROP TABLE uk_local SYNC")


def test_unique_key_switch_policy_to_plain_rewritable_is_rejected(started_cluster):
    # A `plain_rewritable` disk does not support writing with append, which a UNIQUE KEY table
    # needs, so a policy that adds one is rejected like a CREATE on that disk.
    node.query("DROP TABLE IF EXISTS uk_local_pr SYNC")
    node.query(
        """
        CREATE TABLE uk_local_pr (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
                 max_bytes_to_merge_at_max_space_in_pool = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query(
        "INSERT INTO uk_local_pr VALUES (10, 'a'), (20, 'b'), (30, 'c')",
        settings=UK_SETTINGS,
    )

    assert "SUPPORT_IS_DISABLED" in node.query_and_get_error(
        "ALTER TABLE uk_local_pr MODIFY SETTING storage_policy = 'plain_rewritable_extending'",
        settings=UK_SETTINGS,
    )

    assert node.query("SELECT id, v FROM uk_local_pr ORDER BY id") == EXPECTED_ROWS

    node.query("DROP TABLE uk_local_pr SYNC")


def test_unique_key_reset_policy_to_plain_rewritable_is_rejected(started_cluster):
    n = node_plain_rewritable_default
    n.query("DROP TABLE IF EXISTS uk_reset_pr SYNC")
    n.query(
        """
        CREATE TABLE uk_reset_pr (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS storage_policy = 'default'
        """,
        settings=UK_SETTINGS,
    )
    n.query(
        "INSERT INTO uk_reset_pr VALUES (10, 'a'), (20, 'b'), (30, 'c')",
        settings=UK_SETTINGS,
    )

    assert "SUPPORT_IS_DISABLED" in n.query_and_get_error(
        "ALTER TABLE uk_reset_pr RESET SETTING storage_policy",
        settings=UK_SETTINGS,
    )

    assert n.query("SELECT id, v FROM uk_reset_pr ORDER BY id") == EXPECTED_ROWS

    n.query("DROP TABLE uk_reset_pr SYNC")


def test_unique_key_sst_checksums(started_cluster):
    # Converted from stateless test 04836_unique_key_sst_checksums.sh (stateless
    # tests must not modify the server's data on disk).
    #
    # UNIQUE KEY load-time dense-index lifecycle on the local disk, now that
    # `unique_key_index.sst` is recorded in `checksums.txt`:
    # 1. Normal round-trip: a valid SST survives DETACH + ATTACH.
    # 2. Size-preserving corruption: passes the load-time size check (hashes are not
    #    verified at load), caught when the SST is opened, rebuilt.
    # 3. Missing SST with a checksum entry: rejected by the size check, part
    #    detached as broken (fail closed; no rebuild - the entry makes it a plain
    #    consistency failure).
    # 4. Missing SST with NO checksum entry (old-version part, or a sidecar lost
    #    on restore): nothing for the consistency check to reject, so load-time
    #    validation rebuilds the index and the part stays active.
    # 5. Readonly startup: rebuild is impossible, so a corrupt SST fails the ATTACH
    #    with UNIQUE_KEY_DENSE_INDEX_UNREADABLE and leaves the file untouched.
    #
    # The table carries a sparsely-serialized all-default UK column, so the Section 2
    # rebuild also covers the `ColumnSparse` densify path in `readUniqueKeyColumns`.
    node.query("DROP TABLE IF EXISTS uk_sst_checksums SYNC")

    # Wide part + sparse serialization forcing: compact parts have no per-column
    # serialization kinds, so only a wide part stores the all-default column `a`
    # sparsely; `id` keeps the compound key unique.
    # Merges are disabled: the test locates the single active part by path and
    # then edits its files, so a background merge replacing that part mid-test
    # would make the path stale.
    node.query(
        """
        CREATE TABLE uk_sst_checksums (a UInt64, id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (a, id)
        ORDER BY (a, id)
        SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1, ratio_of_defaults_for_sparse_serialization = 0.9,
                 max_bytes_to_merge_at_max_space_in_pool = 1
        """,
        settings=UK_SETTINGS,
    )

    node.query("INSERT INTO uk_sst_checksums SELECT 0, number, toString(number) FROM numbers(500)")

    # sparse_uk_column_stored
    assert node.query(
        "SELECT if(serialization_kind = 'Sparse', 'yes', 'no') FROM system.parts_columns"
        " WHERE database = 'default' AND table = 'uk_sst_checksums' AND active AND column = 'a'"
    ) == "yes\n"

    part_path = get_active_part_path(node, "uk_sst_checksums")

    # sst_present
    assert file_exists(node, part_path + "unique_key_index.sst")

    # sst_in_checksums
    assert bash(node, f"grep -qa unique_key_index.sst {shlex.quote(part_path + 'checksums.txt')} && echo yes || echo no").strip() == "yes"

    node.query("DETACH TABLE uk_sst_checksums")
    node.query("ATTACH TABLE uk_sst_checksums", settings={"send_logs_level": "error"})

    # active_parts_after_attach / rows_after_attach
    assert node.query("SELECT count() FROM system.parts WHERE database = 'default' AND table = 'uk_sst_checksums' AND active") == "1\n"
    assert node.query("SELECT count(), sum(id) FROM uk_sst_checksums") == "500\t124750\n"

    # --- Size-preserving corruption: overwrite the end of the footer without changing
    # the length. The load-time size check passes, so the open detects the
    # damage and the load rebuilds the file.
    part_path = get_active_part_path(node, "uk_sst_checksums")
    full_size = file_size(node, part_path + "unique_key_index.sst")
    sst_path = shlex.quote(part_path + "unique_key_index.sst")
    node.query("DETACH TABLE uk_sst_checksums")
    bash(node, f"printf 'XXXXXXXXXXXXXXXX' | dd of={sst_path} bs=1 seek={full_size - 16} conv=notrunc status=none")

    # sst_size_unchanged_after_damage
    assert file_size(node, part_path + "unique_key_index.sst") == full_size

    node.query("ATTACH TABLE uk_sst_checksums", settings={"send_logs_level": "none"})

    # active_parts_after_corrupt_rebuild / rows_after_corrupt_rebuild
    assert node.query("SELECT count() FROM system.parts WHERE database = 'default' AND table = 'uk_sst_checksums' AND active") == "1\n"
    assert node.query("SELECT count(), sum(id) FROM uk_sst_checksums") == "500\t124750\n"

    # damaged_bytes_rewritten
    assert "XXXXXXXXXXXXXXXX" not in bash(node, f"tail -c 16 {sst_path} | tr -cd 'X'")

    # --- Missing SST: the checksum entry turns it into a plain consistency failure.
    part_path = get_active_part_path(node, "uk_sst_checksums")
    sst_path = shlex.quote(part_path + "unique_key_index.sst")
    node.query("DETACH TABLE uk_sst_checksums")
    bash(node, f"rm -f {sst_path}")
    # `none` (not `error`): the load logs <Error> "Part is broken" while moving
    # the part to detached, and that level would be shipped to the client.
    node.query("ATTACH TABLE uk_sst_checksums", settings={"send_logs_level": "none"})

    # active_parts_after_missing_sst / detached_parts_after_missing_sst
    assert node.query("SELECT count() FROM system.parts WHERE database = 'default' AND table = 'uk_sst_checksums' AND active") == "0\n"
    assert node.query("SELECT count() > 0 FROM system.detached_parts WHERE database = 'default' AND table = 'uk_sst_checksums'") == "1\n"

    node.query("DROP TABLE uk_sst_checksums SYNC")

    # --- Missing SST with no checksum entry: an old-version part or a restore
    # that lost the sidecar has neither the file nor the `checksums.txt` entry,
    # so the consistency check has nothing to reject and the load-time validation
    # rebuilds the index instead of detaching the part. Simulated by giving an
    # existing plain-MergeTree part (written without UK, so its `checksums.txt`
    # legitimately has no SST entry) a UNIQUE KEY via a metadata edit between
    # DETACH and ATTACH - the "UNIQUE KEY added by ALTER" case.
    node.query("DROP TABLE IF EXISTS uk_noentry SYNC")
    node.query(
        """
        CREATE TABLE uk_noentry (id UInt64, v String)
        ENGINE = MergeTree
        ORDER BY (id)
        SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
        """
    )
    node.query("INSERT INTO uk_noentry VALUES (10, 'a'), (20, 'b'), (30, 'c')")

    # no_sst_before_uk
    assert not file_exists(node, get_active_part_path(node, "uk_noentry") + "unique_key_index.sst")

    # `metadata_path` is relative to the server root (`/var/lib/clickhouse`).
    metadata_sql = "/var/lib/clickhouse/" + node.query(
        "SELECT metadata_path FROM system.tables WHERE database = 'default' AND name = 'uk_noentry'"
    ).strip()
    node.query("DETACH TABLE uk_noentry")
    bash(node, f"sed -i 's/^ORDER BY/UNIQUE KEY (id)\\nORDER BY/' {shlex.quote(metadata_sql)}")
    node.query("ATTACH TABLE uk_noentry", settings=UK_SETTINGS)

    # active_part_after_rebuild / rows_after_rebuild
    assert node.query("SELECT count() FROM system.parts WHERE database = 'default' AND table = 'uk_noentry' AND active") == "1\n"
    assert node.query("SELECT id, v FROM uk_noentry ORDER BY id") == "10\ta\n20\tb\n30\tc\n"

    # sst_rebuilt_on_attach
    assert file_exists(node, get_active_part_path(node, "uk_noentry") + "unique_key_index.sst")

    node.query("DROP TABLE uk_noentry SYNC")

    # --- Readonly startup. Default part format (compact for this small insert) to
    # cover that path too. Validation still runs (read-only I/O) but rebuild is
    # impossible, so a corrupt SST must fail the ATTACH. The corruption preserves
    # the size, otherwise the part is rejected before the readonly branch.
    node.query("DROP TABLE IF EXISTS uk_sst_ro SYNC")
    node.query(
        """
        CREATE TABLE uk_sst_ro (id UInt64, v String)
        ENGINE = MergeTree UNIQUE KEY (id) ORDER BY (id)
        SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query("INSERT INTO uk_sst_ro SELECT number, toString(number) FROM numbers(200)")
    node.query("ALTER TABLE uk_sst_ro MODIFY SETTING table_readonly = 1")

    ro_path = get_active_part_path(node, "uk_sst_ro")
    ro_full_size = file_size(node, ro_path + "unique_key_index.sst")
    ro_sst = shlex.quote(ro_path + "unique_key_index.sst")
    ro_sst_keep = shlex.quote(ro_path + "unique_key_index.sst.keep")
    node.query("DETACH TABLE uk_sst_ro")
    bash(node, f"cp {ro_sst} {ro_sst_keep}")
    bash(node, f"printf 'XXXXXXXXXXXXXXXX' | dd of={ro_sst} bs=1 seek={ro_full_size - 16} conv=notrunc status=none")

    # readonly_attach_with_corrupt_sst_fails
    assert "UNIQUE_KEY_DENSE_INDEX_UNREADABLE" in node.query_and_get_error("ATTACH TABLE uk_sst_ro")

    # corrupt_sst_left_in_place
    assert file_size(node, ro_path + "unique_key_index.sst") == ro_full_size

    bash(node, f"mv {ro_sst_keep} {ro_sst}")
    node.query("ATTACH TABLE uk_sst_ro", settings={"send_logs_level": "error"})

    # readonly_attach_after_restore
    assert node.query("SELECT count() FROM uk_sst_ro") == "200\n"

    node.query("ALTER TABLE uk_sst_ro MODIFY SETTING table_readonly = 0")
    node.query("DROP TABLE uk_sst_ro SYNC")


def test_unique_key_check_detects_a_corrupt_bitmap(started_cluster):
    # CHECK TABLE re-hashes the delete bitmap pack through its `checksums.txt` entry: the pack is listed,
    # CHECK passes, then fails once a byte of the pack is flipped.
    node.query("DROP TABLE IF EXISTS uk_bitmap_check SYNC")
    node.query(
        """
        CREATE TABLE uk_bitmap_check (k UInt64, v UInt64)
        ENGINE = MergeTree ORDER BY k UNIQUE KEY (k)
        SETTINGS min_bytes_for_wide_part = 0, max_bytes_to_merge_at_max_space_in_pool = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query("INSERT INTO uk_bitmap_check SELECT number, 0 FROM numbers(8)")
    # The second INSERT overwrites four keys, so all_2_2_0 holds a bitmap for all_1_1_0.
    node.query("INSERT INTO uk_bitmap_check SELECT number, 1 FROM numbers(4)")

    holder = node.query(
        "SELECT path FROM system.parts WHERE database = 'default' AND table = 'uk_bitmap_check'"
        " AND active AND name = 'all_2_2_0'"
    ).strip()
    bitmaps = bash(node, f"find {shlex.quote(holder)} -maxdepth 1 -name 'delete_bitmap*'").split()

    # bitmap_written
    assert bitmaps == [f"{holder}delete_bitmaps.packed"], f"Expected the pack in {holder}, got {bitmaps}"
    bitmap = bitmaps[0]

    # check_before: red if the pack is not listed in `checksums.txt` (an unlisted file fails CHECK)
    check_settings = {"check_query_single_value_result": 1, "send_logs_level": "none"}
    assert node.query("CHECK TABLE uk_bitmap_check", settings=check_settings) == "1\n"

    # Flip the last byte, covered by the trailing CRC and by the checksum entry.
    size = file_size(node, bitmap)
    bash(node, f"printf '\\xff' | dd of={shlex.quote(bitmap)} bs=1 seek={size - 1} count=1 conv=notrunc status=none")

    # corrupt_detected
    answer, error = node.query_and_get_answer_with_error("CHECK TABLE uk_bitmap_check", settings=check_settings)
    assert answer == "0\n" or "CHECKSUM_DOESNT_MATCH" in error or "BAD_SIZE_OF_FILE" in error, (answer, error)

    node.query("DROP TABLE uk_bitmap_check SYNC")


def test_unique_key_on_a_non_plain_engine_still_loads(started_cluster):
    # Servers before the plain-MergeTree restriction accepted UNIQUE KEY family-wide, so such
    # metadata exists and must stay attachable -- an unattachable table cannot be dropped either.
    # Simulated as in the missing-SST case above: DETACH, edit the stored .sql, short-syntax
    # ATTACH, which is the replay level the fresh-definition gate has to let through.
    node.query("DROP TABLE IF EXISTS uk_old_engine SYNC")
    node.query(
        """
        CREATE TABLE uk_old_engine (id UInt64, v String, ver UInt64)
        ENGINE = ReplacingMergeTree(ver)
        ORDER BY (id)
        """
    )
    node.query("INSERT INTO uk_old_engine VALUES (10, 'a', 1), (20, 'b', 1), (30, 'c', 1)")

    metadata_sql = "/var/lib/clickhouse/" + node.query(
        "SELECT metadata_path FROM system.tables WHERE database = 'default' AND name = 'uk_old_engine'"
    ).strip()
    node.query("DETACH TABLE uk_old_engine")
    bash(node, f"sed -i 's/^ORDER BY/UNIQUE KEY (id)\\nORDER BY/' {shlex.quote(metadata_sql)}")

    # attach_of_stored_non_plain_definition
    node.query("ATTACH TABLE uk_old_engine", settings={"send_logs_level": "error"})
    assert node.query("SELECT id, v FROM uk_old_engine ORDER BY id") == EXPECTED_ROWS

    # ... and through the startup path, which is where an upgrade actually meets it.
    node.restart_clickhouse()
    assert node.query("SELECT id, v FROM uk_old_engine ORDER BY id") == EXPECTED_ROWS

    # A definition supplied now is still rejected, at both levels that count as fresh.
    assert "BAD_ARGUMENTS" in node.query_and_get_error(
        "CREATE TABLE uk_new_engine (id UInt64, v String, ver UInt64) "
        "ENGINE = ReplacingMergeTree(ver) ORDER BY id UNIQUE KEY (id)",
        settings=UK_SETTINGS,
    )
    assert "BAD_ARGUMENTS" in node.query_and_get_error(
        "ATTACH TABLE uk_new_engine UUID '00000000-0000-0000-0000-00000a104046' "
        "(id UInt64, v String, ver UInt64) "
        "ENGINE = ReplacingMergeTree(ver) ORDER BY id UNIQUE KEY (id)",
        settings=UK_SETTINGS,
    )

    node.query("DROP TABLE uk_old_engine SYNC")


def wait_for(condition, description, retries=120, sleep_time=0.5):
    for _ in range(retries):
        if condition():
            return
        time.sleep(sleep_time)
    assert condition(), f"Timed out waiting for {description}"


# `async_insert` is on by default; it would run the probe in a background flush with another
# query_id, hiding its cache events from the INSERT's query_log row.
SYNC_UK_SETTINGS = {**UK_SETTINGS, "async_insert": 0}


def cache_events(qid):
    hits, misses = node.query(
        f"""
        SELECT ProfileEvents['UniqueKeySSTReaderCacheHits'], ProfileEvents['UniqueKeySSTReaderCacheMisses']
        FROM system.query_log WHERE query_id = '{qid}' AND type = 'QueryFinish'
        """
    ).strip().split("\t")
    return int(hits), int(misses)


def test_unique_key_sst_reader_cache_follows_background_move(started_cluster):
    # A background move keeps the part name, UUID and SST checksum, but the part now lives
    # on another disk, and the old copy is removed. The reader cache must not hand the moved
    # part the reader opened on the old location, so the first probe after the move is a miss.
    node.query("DROP TABLE IF EXISTS uk_move SYNC")
    node.query(
        """
        CREATE TABLE uk_move (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS storage_policy = 'uk_local_to_s3', assign_part_uuids = 1,
                 min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query("SYSTEM STOP MOVES uk_move")
    node.query("SYSTEM STOP MERGES uk_move")
    node.query("INSERT INTO uk_move VALUES (10, 'a'), (20, 'b'), (30, 'c')", settings=UK_SETTINGS)
    base_name, base_uuid = node.query(
        "SELECT name, toString(uuid) FROM system.parts WHERE database = 'default' AND table = 'uk_move' AND active"
    ).strip().split("\t")
    assert base_uuid != "00000000-0000-0000-0000-000000000000"

    # Probe the still-local part while the move is paused before the swap: this caches a
    # reader on the location that is about to go away. The old copy is removed, and its cache
    # entry with it, when its last reference drops; a running SELECT keeps it alive past the
    # swap, so the probe after the move would find that entry if the key ignored the location.
    holder_query_id = f"uk_move_holder_{uuid.uuid4().hex}"
    pre_move_query_id = f"uk_move_pre_{uuid.uuid4().hex}"
    holder = None
    node.query("SYSTEM ENABLE FAILPOINT stop_moving_part_before_swap_with_active")
    try:
        try:
            node.query("SYSTEM START MOVES uk_move")
            node.query("SYSTEM WAIT FAILPOINT stop_moving_part_before_swap_with_active PAUSE", timeout=120)
            holder = node.get_query_request(
                "SELECT sleepEachRow(60) FROM uk_move SETTINGS function_sleep_max_microseconds_per_block = 0",
                query_id=holder_query_id,
                timeout=600,
            )
            wait_for(
                lambda: node.query(
                    f"SELECT read_rows > 0 FROM system.processes WHERE query_id = '{holder_query_id}'"
                ) == "1\n",
                "the holder SELECT to read the old copy",
            )
            node.query("INSERT INTO uk_move VALUES (10, 'x')", settings=SYNC_UK_SETTINGS, query_id=pre_move_query_id)
        finally:
            node.query("SYSTEM DISABLE FAILPOINT stop_moving_part_before_swap_with_active")

        wait_for(
            lambda: node.query(
                f"SELECT disk_name, toString(uuid) FROM system.parts WHERE database = 'default' AND table = 'uk_move' AND active AND name = '{base_name}'"
            ) == f"s3_disk\t{base_uuid}\n",
            "the base part to move to S3",
        )

        # Probe the moved parts: the reader must be opened on S3, never reused from the old location.
        query_id = f"uk_move_probe_{uuid.uuid4().hex}"
        node.query("INSERT INTO uk_move VALUES (20, 'y')", settings=SYNC_UK_SETTINGS, query_id=query_id)
    finally:
        if holder is not None:
            node.query(f"KILL QUERY WHERE query_id = '{holder_query_id}' SYNC")
            holder.wait_and_read_output()
    node.query("SYSTEM FLUSH LOGS query_log")

    # The pre-move probe did populate the cache with the local-location reader.
    assert cache_events(pre_move_query_id)[1] > 0

    hits, misses = cache_events(query_id)
    assert hits == 0, f"probe after move reused a cached reader (hits={hits})"
    assert misses > 0

    assert node.query("SELECT id, v FROM uk_move ORDER BY id") == "10\tx\n20\ty\n30\tc\n"

    node.query("DROP TABLE uk_move SYNC")


SST_READER_CACHE_CONFIG = "/etc/clickhouse-server/config.d/uk_sst_reader_cache_size.xml"


def test_unique_key_sst_reader_cache_reload_to_zero_disables_it(started_cluster):
    # Reload with size 0 drops the cache, as startup with size 0 does: probes open readers
    # directly instead of missing in an empty cache. A non-zero reload brings it back.
    node.query("DROP TABLE IF EXISTS uk_reload SYNC")
    node.query(
        "CREATE TABLE uk_reload (id UInt64, v String) ENGINE = MergeTree UNIQUE KEY (id) ORDER BY (id)",
        settings=UK_SETTINGS,
    )
    node.query("INSERT INTO uk_reload VALUES (10, 'a'), (20, 'b'), (30, 'c')", settings=UK_SETTINGS)
    node.query("INSERT INTO uk_reload VALUES (10, 'x')", settings=SYNC_UK_SETTINGS)

    def probe():
        query_id = f"uk_reload_{uuid.uuid4().hex}"
        node.query("INSERT INTO uk_reload VALUES (20, 'y')", settings=SYNC_UK_SETTINGS, query_id=query_id)
        node.query("SYSTEM FLUSH LOGS query_log")
        return cache_events(query_id)

    try:
        node.replace_config(
            SST_READER_CACHE_CONFIG,
            "<clickhouse><unique_key_sst_reader_cache_size_bytes>0</unique_key_sst_reader_cache_size_bytes></clickhouse>",
        )
        node.query("SYSTEM RELOAD CONFIG")
        assert node.query(
            "SELECT value FROM system.server_settings WHERE name = 'unique_key_sst_reader_cache_size_bytes'"
        ) == "0\n"
        assert probe() == (0, 0)
    finally:
        bash(node, f"rm -f {SST_READER_CACHE_CONFIG}")
        node.query("SYSTEM RELOAD CONFIG")

    assert probe()[1] > 0

    node.query("DROP TABLE uk_reload SYNC")


def test_unique_key_sst_roundtrip_on_encrypted_disk(started_cluster):
    # UNIQUE KEY on an encrypted local disk: the load-time SST validation reads
    # `unique_key_index.sst` through `ReadBufferFromEncryptedFile`, whose
    # readBigAt decrypts ciphertext fetched via positional reads.
    node.query("DROP TABLE IF EXISTS uk_encrypted SYNC")
    node.query(
        """
        CREATE TABLE uk_encrypted (id UInt64, v String)
        ENGINE = MergeTree
        UNIQUE KEY (id)
        ORDER BY (id)
        SETTINGS disk = 'encrypted_disk', min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1
        """,
        settings=UK_SETTINGS,
    )
    node.query(
        "INSERT INTO uk_encrypted VALUES (10, 'a'), (20, 'b'), (30, 'c')",
        settings=UK_SETTINGS,
    )
    assert node.query("SELECT id, v FROM uk_encrypted ORDER BY id") == EXPECTED_ROWS

    # DETACH + ATTACH: load-time validation opens the encrypted SST
    # through positional reads.
    node.query("DETACH TABLE uk_encrypted SYNC")
    node.query("ATTACH TABLE uk_encrypted", settings=UK_SETTINGS)
    assert (
        node.query(
            """
            SELECT count() FROM system.parts
            WHERE database = currentDatabase() AND table = 'uk_encrypted' AND active
            """
        )
        == "1\n"
    )
    assert node.query("SELECT id, v FROM uk_encrypted ORDER BY id") == EXPECTED_ROWS

    node.query("DROP TABLE uk_encrypted SYNC")


def test_unique_key_rebuild_ignores_profile_read_limits(started_cluster):
    # The default profile of this node sets read limits and forces the primary key, the partition
    # key, a skipping index and a projection. The rebuild of a missing SST on ATTACH reads the whole
    # part, and must not fail on those settings and detach the healthy part as broken.
    no_limits = {
        "max_rows_to_read": 0,
        "force_primary_key": 0,
        "force_index_by_date": 0,
        "force_optimize_projection": 0,
        "force_optimize_projection_name": "",
    }
    node_read_limits.query("DROP TABLE IF EXISTS uk_read_limits SYNC")
    node_read_limits.query(
        """
        CREATE TABLE uk_read_limits (id UInt64, v String, INDEX id_idx id TYPE minmax GRANULARITY 1)
        ENGINE = MergeTree
        PARTITION BY id % 2
        ORDER BY (id)
        SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
        """
    )
    node_read_limits.query(
        "INSERT INTO uk_read_limits SELECT number, toString(number) FROM numbers(4096)",
        settings=no_limits,
    )

    metadata_sql = "/var/lib/clickhouse/" + node_read_limits.query(
        "SELECT metadata_path FROM system.tables WHERE database = 'default' AND name = 'uk_read_limits'"
    ).strip()
    node_read_limits.query("DETACH TABLE uk_read_limits")
    bash(node_read_limits, f"sed -i 's/^ORDER BY/UNIQUE KEY (id)\\nORDER BY/' {shlex.quote(metadata_sql)}")
    node_read_limits.query("ATTACH TABLE uk_read_limits", settings=UK_SETTINGS)

    assert node_read_limits.query(
        "SELECT count() FROM system.detached_parts WHERE database = 'default' AND table = 'uk_read_limits'"
    ) == "0\n"
    assert node_read_limits.query(
        "SELECT count() FROM system.parts WHERE database = 'default' AND table = 'uk_read_limits' AND active"
    ) == "2\n"
    assert node_read_limits.query(
        "SELECT count(), sum(id) FROM uk_read_limits WHERE id < 100000", settings=no_limits
    ) == "4096\t8386560\n"

    node_read_limits.query("DROP TABLE uk_read_limits SYNC")
