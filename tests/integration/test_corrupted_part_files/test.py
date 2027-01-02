#!/usr/bin/env python3
"""Tests for files inside part directories being damaged or removed, and how
loading / fetching / CHECK TABLE reacts.

Converted from stateless tests (which must not modify the server's data on disk):
  - 02253_empty_part_checksums.sh
  - 02255_broken_parts_chain_on_start.sh
  - 02444_async_broken_outdated_part_loading.sh
  - 04235_corrupted_columns_substreams_detection.sh
  - 04323_text_index_marks_empty_part.sh
  - 04506_packed_part_fetch_checksum.sh
  - 02346_text_index_corrupted_positions.sh
  - 04545_empty_columns_txt_not_fatal.sh
  - 05229_zero_length_columns_txt_replicated.sh
"""

import base64
import shlex
import struct

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance("node1", with_zookeeper=True, stay_alive=True)
node2 = cluster.add_instance("node2", with_zookeeper=True)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        yield cluster
    finally:
        cluster.shutdown()


def bash(node, command):
    return node.exec_in_container(["bash", "-c", command], privileged=True, user="root")


def get_part_path(node, table, part_name):
    path = node.query(f"SELECT path FROM system.parts WHERE database = 'default' AND table = '{table}' AND name = '{part_name}'").strip()
    # ensure that path is absolute before removing anything under it
    assert path.startswith("/"), f"Path is relative: {path}"
    return path


def get_active_part_path(node, table):
    path = node.query(f"SELECT path FROM system.parts WHERE database = 'default' AND table = '{table}' AND active").strip()
    assert path.startswith("/"), f"Path is relative: {path}"
    return path


def file_exists(node, path):
    return bash(node, f"test -f {shlex.quote(path)} && echo yes || echo no").strip() == "yes"


def file_nonempty(node, path):
    return bash(node, f"test -s {shlex.quote(path)} && echo yes || echo no").strip() == "yes"


def file_size(node, path):
    return int(bash(node, f"stat -c%s {shlex.quote(path)}").strip())


def drop_text_index_caches(node):
    # Edits keep the file size, so only cached content can hide them.
    node.query(
        "SYSTEM DROP TEXT INDEX CACHES; SYSTEM DROP MARK CACHE; SYSTEM DROP UNCOMPRESSED CACHE;"
        " SYSTEM DROP MMAP CACHE; SYSTEM DROP PAGE CACHE"
    )


def cold_query(node, query, settings):
    drop_text_index_caches(node)
    return node.query(query, settings=settings).strip()


def cold_query_error(node, query, settings):
    drop_text_index_caches(node)
    return node.query_and_get_error(query, settings=settings)


def patch_file(node, path, backup, offset, data):
    # Restores `path` from `backup`, then overwrites the bytes at `offset` with `data`, keeping the size.
    bash(
        node,
        f"cp {backup} {path} && printf '{data}' | dd of={path} bs=1 seek={offset} conv=notrunc status=none",
    )


def test_empty_part_checksums(started_cluster):
    # Converted from stateless test 02253_empty_part_checksums.sh.
    # add_minmax_index_for_numeric_columns=0: Adds extra files, which changes the hashes
    # min_bytes_for_full_part_storage=0: the test deletes the part dir on local fs; packed storage would
    # pack it into a single data.packed archive, so the part check then fails to open it
    node1.query("DROP TABLE IF EXISTS rmt_empty_part SYNC")
    node1.query(
        """
        CREATE TABLE rmt_empty_part (a UInt8, b Int16, c Float32, d String, e Array(UInt8), f Nullable(UUID), g Tuple(UInt8, UInt16))
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_corrupted_part_files/empty_part_checksums', '1') ORDER BY a PARTITION BY b % 10
        SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 0, cleanup_delay_period_random_add = 0, compress_marks = 1, compress_primary_key = 1, serialization_info_version = 'basic',
        cleanup_thread_preferred_points_per_iteration = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, remove_empty_parts = 0, replace_long_file_name_to_hash = 0,
        add_minmax_index_for_numeric_columns = 0
        """
    )

    node1.query(
        "INSERT INTO rmt_empty_part SELECT rand(1), 0, 1 / rand(3), toString(rand(4)), [rand(5), rand(6)], rand(7) % 2 ? NULL : generateUUIDv4(), (rand(8), rand(9)) FROM numbers(1000)",
        settings={"insert_keeper_fault_injection_probability": 0},
    )

    assert node1.query("CHECK TABLE rmt_empty_part SETTINGS check_query_single_value_result = 1") == "1\n"
    assert node1.query("SELECT count() FROM rmt_empty_part") == "1000\n"

    path = get_part_path(node1, "rmt_empty_part", "0_0_0_0")
    bash(node1, f"rm -rf {path}")

    # detach the broken part, replace it with empty one
    assert node1.query("CHECK TABLE rmt_empty_part SETTINGS check_query_single_value_result = 1") == "0\n"
    assert node1.query("SELECT count() FROM rmt_empty_part") == "0\n"

    node1.query("SYSTEM SYNC REPLICA rmt_empty_part", settings={"receive_timeout": 60})

    # the empty part should pass the check
    assert node1.query("CHECK TABLE rmt_empty_part SETTINGS check_query_single_value_result = 1") == "1\n"
    assert node1.query("SELECT count() FROM rmt_empty_part") == "0\n"

    assert (
        node1.query("SELECT name, part_type, hash_of_all_files, hash_of_uncompressed_files, uncompressed_hash_of_compressed_files FROM system.parts WHERE database = 'default' AND table = 'rmt_empty_part'")
        == "0_0_0_0\tWide\t85adbaf60cad8c08f040d4cb27830cf4\te73297470a3016870e8f281b48b2dd68\tb324ada5cd6bb14402c1e59200bd003a\n"
    )

    node1.query("DROP TABLE rmt_empty_part SYNC")


def test_broken_parts_chain_on_start(started_cluster):
    # Converted from stateless test 02255_broken_parts_chain_on_start.sh.
    node1.query("DROP TABLE IF EXISTS rmt1 SYNC")
    node1.query("DROP TABLE IF EXISTS rmt2 SYNC")

    node1.query(
        "CREATE TABLE rmt1 (a int, b int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_corrupted_part_files/broken_parts_chain', 'r1') ORDER BY a SETTINGS old_parts_lifetime = 100500"
    )
    node1.query(
        "CREATE TABLE rmt2 (a int, b int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_corrupted_part_files/broken_parts_chain', 'r2') ORDER BY a SETTINGS old_parts_lifetime = 100500"
    )

    node1.query("INSERT INTO rmt1 VALUES (1, 1), (1, 2), (1, 3)", settings={"insert_keeper_fault_injection_probability": 0})
    node1.query("ALTER TABLE rmt1 UPDATE b = b * 10 WHERE 1 SETTINGS mutations_sync = 1")
    node1.query("SYSTEM SYNC REPLICA rmt2")
    assert node1.query("SELECT 1, *, _part FROM rmt2 ORDER BY b") == "1\t1\t10\tall_0_0_0_1\n1\t1\t20\tall_0_0_0_1\n1\t1\t30\tall_0_0_0_1\n"

    # Break both parts of the mutation chain: the mutated (active) part and its source (outdated) part.
    for part_name in ["all_0_0_0", "all_0_0_0_1"]:
        path = get_part_path(node1, "rmt1", part_name)
        bash(node1, f"rm -f {path}data.bin")

    # The original emulated a server restart with DETACH TABLE ... SYNC + ATTACH TABLE
    # (the test is about broken parts chain "on start"), so a real restart is the faithful equivalent.
    node1.restart_clickhouse()

    # Retry because right after restart the replica may still be initializing (readonly).
    node1.query_with_retry("SYSTEM SYNC REPLICA rmt1")
    assert node1.query("SELECT 1, *, _part FROM rmt1 ORDER BY b") == "1\t1\t10\tall_0_0_0_1\n1\t1\t20\tall_0_0_0_1\n1\t1\t30\tall_0_0_0_1\n"

    node1.query("TRUNCATE TABLE rmt1")

    # The original filtered system.replicas by its unique test database only; the table filter is the
    # equivalent isolation in the shared 'default' database.
    assert node1.query("SELECT table, lost_part_count FROM system.replicas WHERE database = 'default' AND table IN ('rmt1', 'rmt2') AND lost_part_count != 0") == ""

    node1.query("DROP TABLE rmt1 SYNC")
    node1.query("DROP TABLE rmt2 SYNC")


def test_async_broken_outdated_part_loading(started_cluster):
    # Converted from stateless test 02444_async_broken_outdated_part_loading.sh.
    node1.query("DROP TABLE IF EXISTS rmt_outdated SYNC")
    node1.query("CREATE TABLE rmt_outdated (n int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_corrupted_part_files/async_broken_outdated', '1') ORDER BY n SETTINGS old_parts_lifetime = 600")

    node1.query("INSERT INTO rmt_outdated VALUES (1)", settings={"insert_keeper_fault_injection_probability": 0})
    node1.query("INSERT INTO rmt_outdated VALUES (2)", settings={"insert_keeper_fault_injection_probability": 0})

    node1.query("SYSTEM SYNC REPLICA rmt_outdated PULL")
    node1.query("OPTIMIZE TABLE rmt_outdated FINAL", settings={"optimize_throw_if_noop": 1})
    node1.query("SYSTEM SYNC REPLICA rmt_outdated")
    assert node1.query("SELECT 1, *, _part FROM rmt_outdated ORDER BY n") == "1\t1\tall_0_1_1\n1\t2\tall_0_1_1\n"

    # Break the outdated part all_1_1_0 (kept on disk by old_parts_lifetime), which is covered
    # by the active merged part all_0_1_1.
    # Note: the original had `rm -f "$path/*.bin"` where the quotes prevented glob expansion,
    # so the removal was accidentally a no-op; here the glob expands and the outdated part is
    # actually broken, as the test intends.
    path = get_part_path(node1, "rmt_outdated", "all_1_1_0")
    bash(node1, f"rm -f {path}*.bin")

    # DETACH TABLE ... SYNC is kept as-is (not a restart): its interplay with the asynchronous
    # loading of outdated parts is the mechanism under test.
    node1.query("DETACH TABLE rmt_outdated SYNC")
    node1.query("ATTACH TABLE rmt_outdated")
    assert node1.query("SELECT 2, *, _part FROM rmt_outdated ORDER BY n") == "2\t1\tall_0_1_1\n2\t2\tall_0_1_1\n"

    node1.query("TRUNCATE TABLE rmt_outdated")

    node1.query("DETACH TABLE rmt_outdated SYNC")
    node1.query("ATTACH TABLE rmt_outdated")

    # The original filtered system.replicas by its unique test database only; the table filter is the
    # equivalent isolation in the shared 'default' database.
    assert node1.query("SELECT table, lost_part_count FROM system.replicas WHERE database = 'default' AND table = 'rmt_outdated' AND lost_part_count != 0") == ""

    node1.query("DROP TABLE rmt_outdated SYNC")


def test_corrupted_columns_substreams_detection(started_cluster):
    # Converted from stateless test 04235_corrupted_columns_substreams_detection.sh.
    #
    # Test that corrupted columns_substreams.txt (from a historical rename bug) is detected
    # and safely discarded at load time, allowing the part to work correctly without it.
    # Tests both simple types (Array) and types with dynamic substreams (JSON).

    # ---- Test 1: Array(UInt32) column ----

    node1.query("DROP TABLE IF EXISTS t_corrupted_substreams SYNC")

    node1.query(
        """
        CREATE TABLE t_corrupted_substreams
        (
            id UInt64,
            arr Array(UInt32)
        )
        ENGINE = MergeTree ORDER BY id
        SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
                 enable_block_number_column = 0, enable_block_offset_column = 0,
                 replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1
        """
    )

    node1.query("INSERT INTO t_corrupted_substreams SELECT number, [number, number + 1] FROM numbers(10)")

    # Data before corruption.
    assert node1.query("SELECT count(), sum(id), sum(length(arr)) FROM t_corrupted_substreams") == "10\t45\t20\n"

    # Get the data path of the active part.
    data_path = get_active_part_path(node1, "t_corrupted_substreams")

    # Detach the table so we can modify files on disk.
    node1.query("DETACH TABLE t_corrupted_substreams")

    # Corrupt columns_substreams.txt by writing substream names that simulate the rename bug:
    # substream names like "arrwrong" instead of "arr" or "arr.size0".
    corrupted_content = "columns substreams version: 1\n2 columns:\n1 substreams for column `id`:\n\tid\n1 substreams for column `arr`:\n\tarrwrongprefix\n"
    bash(node1, f"printf '%s' {shlex.quote(corrupted_content)} > {data_path}columns_substreams.txt")

    # Attach the table - this triggers loadColumnsSubstreams which should detect the corruption,
    # log a warning, and discard the corrupted data.
    node1.query("ATTACH TABLE t_corrupted_substreams")

    # Data after attach with corrupted file.
    assert node1.query("SELECT count(), sum(id), sum(length(arr)) FROM t_corrupted_substreams") == "10\t45\t20\n"

    # CHECK TABLE should also work (falls back to enumerateStreams since columns_substreams was discarded).
    assert node1.query("CHECK TABLE t_corrupted_substreams SETTINGS check_query_single_value_result = 1") == "1\n"

    # DETACH/ATTACH partition should also work.
    node1.query("ALTER TABLE t_corrupted_substreams DETACH PARTITION tuple()")
    node1.query("ALTER TABLE t_corrupted_substreams ATTACH PARTITION tuple()")

    # Data after partition reattach.
    assert node1.query("SELECT count(), sum(id), sum(length(arr)) FROM t_corrupted_substreams") == "10\t45\t20\n"

    node1.query("DROP TABLE t_corrupted_substreams SYNC")

    # ---- Test 2: JSON column (dynamic substreams, exercises enumerate_dynamic_streams = false fallback) ----

    node1.query("DROP TABLE IF EXISTS t_corrupted_substreams_json SYNC")

    node1.query(
        """
        CREATE TABLE t_corrupted_substreams_json
        (
            id UInt64,
            data JSON
        )
        ENGINE = MergeTree ORDER BY id
        SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
                 enable_block_number_column = 0, enable_block_offset_column = 0,
                 replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1
        """,
    )

    node1.query("""INSERT INTO t_corrupted_substreams_json VALUES (1, '{"a": 1, "b": "hello"}'), (2, '{"a": 2, "c": [1, 2, 3]}')""")

    # JSON data before corruption.
    assert node1.query("SELECT id, data.a FROM t_corrupted_substreams_json ORDER BY id") == "1\t1\n2\t2\n"

    # Get the data path of the active part.
    data_path_json = get_active_part_path(node1, "t_corrupted_substreams_json")

    # Detach the table so we can modify files on disk.
    node1.query("DETACH TABLE t_corrupted_substreams_json")

    # Corrupt columns_substreams.txt by writing a wrong prefix for the data column substreams.
    corrupted_content_json = "columns substreams version: 1\n2 columns:\n1 substreams for column `id`:\n\tid\n1 substreams for column `data`:\n\tdatawrongprefix.object_structure\n"
    bash(node1, f"printf '%s' {shlex.quote(corrupted_content_json)} > {data_path_json}columns_substreams.txt")

    # Attach the table - corruption detected, file discarded, falls back to enumerate_dynamic_streams = false.
    node1.query("ATTACH TABLE t_corrupted_substreams_json")

    # JSON data after attach with corrupted file.
    assert node1.query("SELECT id, data.a FROM t_corrupted_substreams_json ORDER BY id") == "1\t1\n2\t2\n"

    assert node1.query("CHECK TABLE t_corrupted_substreams_json SETTINGS check_query_single_value_result = 1") == "1\n"

    # DETACH/ATTACH partition should also work.
    node1.query("ALTER TABLE t_corrupted_substreams_json DETACH PARTITION tuple()")
    node1.query("ALTER TABLE t_corrupted_substreams_json ATTACH PARTITION tuple()")

    # JSON data after partition reattach.
    assert node1.query("SELECT id, data.a FROM t_corrupted_substreams_json ORDER BY id") == "1\t1\n2\t2\n"

    node1.query("DROP TABLE t_corrupted_substreams_json SYNC")


def test_text_index_marks_empty_part(started_cluster):
    # Converted from stateless test 04323_text_index_marks_empty_part.sh.
    node1.query("DROP TABLE IF EXISTS t_text_idx_empty SYNC")

    node1.query(
        """
        CREATE TABLE t_text_idx_empty
        (
            s FixedString(37),
            INDEX idx s TYPE text(tokenizer = array()) GRANULARITY 100000000
        )
        ENGINE = MergeTree
        ORDER BY tuple()
        -- min_bytes_for_full_part_storage=0: the test edits/removes raw part files (skp_idx_idx.mrk4,
        -- checksums.txt); a packed part keeps them inside the single data.packed archive, not on disk.
        -- remove_empty_parts=0: the whole test operates on the empty part left by the DELETE mutation;
        -- otherwise the cleanup thread may drop it before the checks below see it in system.parts.
        SETTINGS prewarm_mark_cache = true, compress_marks = 0, min_bytes_for_full_part_storage = 0,
                 remove_empty_parts = 0
        """
    )

    node1.query("INSERT INTO t_text_idx_empty SELECT toFixedString(toString(number), 37) FROM numbers(5)")
    node1.query("INSERT INTO t_text_idx_empty SELECT toFixedString(toString(number + 5), 37) FROM numbers(5)")
    node1.query("OPTIMIZE TABLE t_text_idx_empty FINAL")
    node1.query("ALTER TABLE t_text_idx_empty DELETE WHERE 1 SETTINGS mutations_sync = 2")

    data_path = node1.query("SELECT data_paths[1] FROM system.tables WHERE database = 'default' AND table = 't_text_idx_empty'").strip()
    part_name = node1.query("SELECT name FROM system.parts WHERE database = 'default' AND table = 't_text_idx_empty' AND active").strip()
    part_dir = data_path + part_name

    assert node1.query("SELECT rows, marks FROM system.parts WHERE database = 'default' AND table = 't_text_idx_empty' AND active") == "0\t0\n"

    node1.query("DETACH TABLE t_text_idx_empty")

    bash(node1, f"printf '\\x00' >> {part_dir}/skp_idx_idx.mrk4")
    bash(node1, f"rm {part_dir}/checksums.txt")

    node1.query("ATTACH TABLE t_text_idx_empty", settings={"send_logs_level": "fatal"})

    node1.query("SYSTEM PREWARM MARK CACHE t_text_idx_empty")
    assert node1.query("SELECT count() FROM t_text_idx_empty") == "0\n"
    assert node1.query("SELECT count() FROM t_text_idx_empty WHERE has(['anything'], s)") == "0\n"

    node1.query("DROP TABLE t_text_idx_empty SYNC")


def test_text_index_corrupted_positions(started_cluster):
    # Converted from stateless test 02346_text_index_corrupted_positions.sh.
    # A damaged positions stream (.pos) must raise an error, not answer hasPhrase from the garbage it
    # decodes. .pos is uncompressed, so the bytes edited here reach the decoder, not a checksum.
    node1.query("DROP TABLE IF EXISTS t_pos SYNC")

    node1.query(
        """
        CREATE TABLE t_pos
        (
            k UInt64,
            s String,
            INDEX txt(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1) GRANULARITY 1
        )
        ENGINE = MergeTree ORDER BY k
        -- min_bytes_for_full_part_storage=0: the test edits the raw skp_idx_txt.pos.idx file, which a
        -- packed part keeps inside data.packed instead of on disk.
        -- Without a posting list codec the phrase is evaluated on the column and never reads .pos.
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 100,
                 replace_long_file_name_to_hash = 0, min_bytes_for_full_part_storage = 0,
                 allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'pfor'
        """,
        settings={"enable_full_text_index": 1},
    )

    # Selective (100 of 2000 rows) so the reader takes the positional path, not the selectivity fallback.
    node1.query(
        "INSERT INTO t_pos SELECT number, if(number < 100, 'needle alpha beta',"
        " concat('hello', number % 50, ' world', number % 50)) FROM numbers(2000)"
    )

    pos = get_active_part_path(node1, "t_pos") + "skp_idx_txt.pos.idx"
    assert file_nonempty(node1, pos)

    # Kept outside the part directory: the server removes files it does not recognise from a part.
    backup = "/tmp/t_pos_positions.orig"
    bash(node1, f"cp {pos} {backup}")
    size = file_size(node1, pos)

    index_settings = {
        "use_skip_indexes": 1,
        "use_skip_indexes_on_data_read": 1,
        "query_plan_direct_read_from_text_index": 1,
        "use_query_condition_cache": 0,
    }
    query = "SELECT count() FROM t_pos WHERE hasPhrase(s, 'needle alpha')"

    # Control: the intact index agrees with a plain scan, else the cases below would prove nothing.
    expected = node1.query(query, settings={"use_skip_indexes": 0}).strip()
    assert cold_query(node1, query, index_settings) == expected

    # Every case keeps the file size. Shrinking it would leave the part's cached size stale, so the
    # query would fail on the seek rather than on the bytes under test.

    # Zeroed directory: the stored document count no longer matches the dictionary's.
    bash(node1, f"head -c {size} /dev/zero > {pos}")
    assert "CORRUPTED_DATA" in cold_query_error(node1, query, index_settings)

    # Oversized declared sizes: high bits set in the directory's leading bytes inflate every count.
    patch_file(node1, pos, backup, 0, "\\xff\\xff\\xff\\xff")
    assert "CORRUPTED_DATA" in cold_query_error(node1, query, index_settings)

    # A block size past this token's 6-byte blob but inside the file: only a bound taken from the
    # token's own length rejects it. Byte 2 is the first token's block size, asserted so the fixture
    # fails loudly if it ever drifts.
    bash(node1, f"cp {backup} {pos}")
    assert bash(node1, f"od -An -tu1 -N 3 {pos}").split() == ["100", "1", "3"]
    patch_file(node1, pos, backup, 2, "\\x64")
    assert "CORRUPTED_DATA" in cold_query_error(node1, query, index_settings)

    # Restored: the query works again, so the failures came from the bytes, not a broken table.
    bash(node1, f"cp {backup} {pos}")
    assert cold_query(node1, query, index_settings) == expected

    bash(node1, f"rm -f {backup}")
    node1.query("DROP TABLE t_pos SYNC")


def test_text_index_corrupted_postings_rank_cursor(started_cluster):
    # With rank cursors, phrase search must reject a posting segment off the segment size and positions whose
    # document count differs from the posting list, not address the wrong position lists.
    node1.query("DROP TABLE IF EXISTS t_pst SYNC")

    node1.query(
        """
        CREATE TABLE t_pst
        (
            k UInt64,
            s String,
            INDEX txt(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_block_size = 256) GRANULARITY 1
        )
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 100,
                 replace_long_file_name_to_hash = 0, min_bytes_for_full_part_storage = 0,
                 allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'pfor'
        """,
        settings={"enable_full_text_index": 1},
    )

    pst_backup = "/tmp/t_pst_postings.orig"
    pos_backup = "/tmp/t_pst_positions.orig"
    try:
        # 'aaa' is in every row, so its segments cover 256 rows each, and it sorts first, so its postings start
        # the .pst file and its positions the .pos file. 'zzz' is rare and only after row 1024, so the walk loads
        # segment 0 and then segment 4.
        node1.query(
            "INSERT INTO t_pst SELECT number, concat('aaa bbb', if(number >= 1024 AND number % 40 = 7, ' zzz aaa', ''))"
            " FROM numbers(2000)"
        )

        part = get_active_part_path(node1, "t_pst")
        pst = part + "skp_idx_txt.pst.idx"
        pos = part + "skp_idx_txt.pos.idx"
        bash(node1, f"cp {pst} {pst_backup} && cp {pos} {pos_backup}")

        index_settings = {
            "use_skip_indexes": 1,
            "use_skip_indexes_on_data_read": 1,
            "query_plan_direct_read_from_text_index": 1,
            "use_query_condition_cache": 0,
            "text_index_postings_intersection_algorithm": "leapfrog",
        }
        query = "SELECT count() FROM t_pst WHERE hasPhrase(s, 'zzz aaa')"
        expected = node1.query(query, settings={"use_skip_indexes": 0}).strip()
        assert cold_query(node1, query, index_settings) == expected

        # Segment header: codec, payload bytes, doc count (256 is a 2-byte varint), first row id, then the payload
        # and the block index: block count, then last row ids and offsets, one varint each per block.
        data = [int(x) for x in bash(node1, f"od -An -tu1 -v -N 256 {pst}").split()]

        def varint(offset):
            value, shift = 0, 0
            while True:
                byte = data[offset]
                offset += 1
                value |= (byte & 0x7F) << shift
                shift += 7
                if byte < 0x80:
                    return value, offset

        def segment_end(offset):
            offset = varint(offset)[1]
            payload, offset = varint(offset)
            offset = varint(varint(offset)[1])[1]
            num_blocks, offset = varint(offset + payload)
            for _ in range(2 * num_blocks):
                offset = varint(offset)[1]
            return offset

        segment_4 = 0
        for _ in range(4):
            segment_4 = segment_end(segment_4)
        assert data[segment_4 : segment_4 + 4] == [2, 20, 128, 2]

        # Segment 4 is loaded, so a count off the segment size is rejected.
        patch_file(node1, pst, pst_backup, segment_4 + 2, "\\xff\\x01")
        assert (
            "posting segment 4 holds 255 documents instead of 256"
            in cold_query_error(node1, query, index_settings)
        )
        bash(node1, f"cp {pst_backup} {pst}")

        # The positions of 'aaa' start with its document count (2000, a 2-byte varint) and its 16 blocks.
        assert bash(node1, f"od -An -tu1 -N 3 {pos}").split() == ["208", "15", "16"]
        patch_file(node1, pos, pos_backup, 0, "\\xcf")
        assert (
            "stored document count 1999 does not match the posting list (2000)"
            in cold_query_error(node1, query, index_settings)
        )
        bash(node1, f"cp {pos_backup} {pos}")

        assert cold_query(node1, query, index_settings) == expected
    finally:
        bash(node1, f"rm -f {pst_backup} {pos_backup}")
        node1.query("DROP TABLE IF EXISTS t_pst SYNC")


def test_text_index_cached_segment_of_another_token(started_cluster):
    # The postings cache keys a segment by its offset in the .pst file, while the row range of the segment comes from
    # the token in the dictionary. A dictionary that points two tokens with different row ranges at one segment must
    # be rejected for the second token also when the first token has put the segment into the cache.
    node1.query("DROP TABLE IF EXISTS t_alias SYNC")

    node1.query(
        """
        CREATE TABLE t_alias
        (
            n UInt32,
            s String,
            INDEX txt(s) TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 256)
        )
        ENGINE = MergeTree ORDER BY n
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                 replace_long_file_name_to_hash = 0, min_bytes_for_full_part_storage = 0
        """,
        settings={"enable_full_text_index": 1},
    )

    dct_backup = "/tmp/t_alias_dictionary.orig"
    dct_patched = "/tmp/t_alias_dictionary.patched"
    try:
        # 'aaa' is in rows 8191 and 8194..8692, 'bbb' in rows 8192 and 8194..8692. Each has two segments, of 256 and
        # 244 rows, and their first segments differ only in the first row id.
        node1.query(
            "INSERT INTO t_alias SELECT number, multiIf(number = 8191, 'aaa', number = 8192, 'bbb',"
            " number BETWEEN 8194 AND 8692, 'aaa bbb', '') FROM numbers(10000)"
        )

        dct = get_active_part_path(node1, "t_alias") + "skp_idx_txt.dct.idx"
        bash(node1, f"cp {dct} {dct_backup}")
        raw = base64.b64decode(bash(node1, f"/usr/bin/clickhouse compressor --decompress < {dct} | base64 -w0"))

        def varint(offset):
            value, shift = 0, 0
            while True:
                byte = raw[offset]
                offset += 1
                value |= (byte & 0x7F) << shift
                shift += 7
                if byte < 0x80:
                    return value, offset

        # The dictionary block: its format and the number of tokens, the front-coded tokens, then for each token
        # the header, the cardinality and the number of segments, and the offset, the first and the last row id of
        # each segment, one varint each.
        tokens = bytes([1, 2, 3]) + b"aaa" + bytes([0, 3]) + b"bbb"
        assert raw.startswith(tokens)
        offset = len(tokens)
        infos = []
        for _ in range(2):
            info = []
            for _ in range(9):
                value, end = varint(offset)
                info.append((value, offset, end))
                offset = end
            infos.append(info)

        values = [[value for value, _, _ in info] for info in infos]
        assert values[0][1:6] == [500, 2, 0, 8191, 8448]
        assert values[1][1:3] == [500, 2] and values[1][3] > 0 and values[1][4:6] == [8192, 8448]

        # Points the first segment of 'bbb' at the first segment of 'aaa'. The recompressed block is written over
        # the start of the file, so the size of the file, which the part keeps, does not change.
        _, begin, end = infos[1][3]
        patched = raw[:begin] + b"\x00" + raw[end:]
        bash(
            node1,
            f"echo {base64.b64encode(patched).decode()} | base64 -d | /usr/bin/clickhouse compressor > {dct_patched}",
        )
        assert file_size(node1, dct_patched) <= file_size(node1, dct)
        bash(node1, f"dd if={dct_patched} of={dct} conv=notrunc status=none")

        query_aaa = "SELECT count(), min(n), max(n) FROM t_alias WHERE hasToken(s, 'aaa')"
        # The read starts at row 8192, the first row of the second granule.
        query_bbb = "SELECT count(), min(n), max(n) FROM t_alias WHERE hasToken(s, 'bbb') AND n >= 8192"
        error = "while its row range is [8192, 8448]"

        for mode in ["lazy", "materialize"]:
            settings = {
                "text_index_posting_list_apply_mode": mode,
                "use_query_condition_cache": 0,
                "use_text_index_header_cache": 0,
                "use_text_index_tokens_cache": 0,
            }

            # Without the cache, 'bbb' reads the segment of 'aaa' itself.
            assert error in cold_query_error(node1, query_bbb, {**settings, "use_text_index_postings_cache": 0})

            # 'aaa' puts its segment into the cache, and 'bbb' takes it from there.
            assert cold_query(node1, query_aaa, settings) == "500\t8191\t8692"
            assert error in node1.query_and_get_error(query_bbb, settings=settings)

        # Restored: the query works again, so the failures came from the dictionary, not a broken table.
        bash(node1, f"cp {dct_backup} {dct}")
        assert cold_query(node1, query_bbb, {}) == "500\t8192\t8692"
    finally:
        bash(node1, f"rm -f {dct_backup} {dct_patched}")
        node1.query("DROP TABLE IF EXISTS t_alias SYNC")


def test_vector_similarity_index_damaged(started_cluster):
    # The search follows the slots, levels and sizes stored in the index file, so the load must refuse each damaged one.
    node1.query("DROP TABLE IF EXISTS t_vector SYNC")

    # Two connections per node put a part of the 40 nodes on upper levels. 'NONE' keeps the size of the file.
    node1.query(
        """
        CREATE TABLE t_vector
        (
            k UInt64,
            v Array(Float32),
            INDEX idx v TYPE vector_similarity('hnsw', 'L2Distance', 4, 'bf16', 2, 32)
        )
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
                 packed_skip_index_max_bytes = 0, replace_long_file_name_to_hash = 0, default_compression_codec = 'NONE'
        """
    )

    backup = "/tmp/t_vector_index.orig"
    try:
        node1.query("INSERT INTO t_vector SELECT number, [number, number + 1, number * 2, 40 - number] FROM numbers(40)")
        search = (
            "SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;"
            " SELECT k FROM t_vector ORDER BY L2Distance(v, [1., 2, 3, 4]) LIMIT 3"
        )
        expected = cold_query(node1, search, {})
        assert len(expected.splitlines()) == 3

        index = get_active_part_path(node1, "t_vector") + "skp_idx_idx.idx"
        bash(node1, f"cp {index} {backup}")
        raw = base64.b64decode(bash(node1, f"/usr/bin/clickhouse compressor --decompress < {index} | base64 -w0"))

        def write_index(data):
            # The recompressed block carries a valid checksum.
            bash(
                node1,
                f"echo {base64.b64encode(data).decode()} | base64 -d"
                f" | /usr/bin/clickhouse compressor --codec NONE > {index}",
            )

        # The same bytes come back, so every damaged file below keeps the size too.
        write_index(raw)
        bash(node1, f"cmp {index} {backup}")

        # The number of rows and the bytes per vector, the vectors, a 64-byte header, the graph header, the level of
        # each node, the nodes.
        rows, cols = struct.unpack_from("<2I", raw, 16)
        head = 24 + rows * cols
        graph = head + 64
        size, connectivity, connectivity_base, _, entry = struct.unpack_from("<5Q", raw, graph)
        levels_begin = graph + 40
        levels = struct.unpack_from(f"<{size}h", raw, levels_begin)

        # A node is its key (8 bytes), its level (2) and one list per level: the number of neighbors and their slots.
        nodes, end = [], levels_begin + 2 * size
        for level in levels:
            nodes.append(end)
            end += 10 + 4 + 4 * connectivity_base + level * (4 + 4 * connectivity)
        assert end == len(raw)

        def count(offset):
            return struct.unpack_from("<I", raw, offset)[0]

        # The first non-empty lists on level 0 and on level 1, and a node that has only level 0.
        base = next(node + 10 for node in nodes if count(node + 10))
        upper_lists = [node + 14 + 4 * connectivity_base for node, level in zip(nodes, levels) if level]
        upper = next(offset for offset in upper_lists if count(offset))
        low = levels.index(0)

        def load_error(data):
            write_index(data)
            # Every allocation is tracked, or the query log can show 0 bytes for such a small query.
            return cold_query_error(node1, search, {"log_comment": "t_vector_damaged", "max_untracked_memory": 0})

        def damaged_error(offset, field, *values):
            damaged = bytearray(raw)
            struct.pack_into(field, damaged, offset, *values)
            return load_error(damaged)

        no_count = 2**64 - 1
        for offset, field, values, message in [
            (base + 4, "<I", [size], "neighbor slot exceeds node count"),
            (base, "<I", [0xFFFF], "neighbors count exceeds connectivity"),
            (nodes[0] + 8, "<h", [levels[0] + 1], "node level does not match the levels list"),
            (graph + 32, "<Q", [size], "entry slot exceeds node count"),
            (graph + 24, "<Q", [levels[entry] + 1], "max level exceeds entry node level"),
            (levels_begin + 2 * low, "<h", [-1], "node level is out of range"),
            (upper + 4, "<I", [low], "neighbor is not on the level"),
            (head + 33, "<Q", [8], "vector size does not match the dimensions"),
            (head + 13, "<B", [0xEE], "unknown metric or scalar kind"),
            (graph + 8, "<2Q", [no_count, no_count], "connectivity exceeds the neighbors count range"),
            # The size in bytes wraps around to the right one.
            (head + 33, "<Q", [2**60 + 4], "vector size does not match the dimensions"),
            (head + 41, "<B", [54], "the multi flag is not a boolean"),
            (16, "<2I", [2**28, 0], "stored vectors are empty"),
        ]:
            error = damaged_error(offset, field, *values)
            assert "INCORRECT_DATA" in error and f"Error: File is corrupted: {message}" in error

        # usearch loads these: hamming over u16, which it cannot convert the reference vector to, and cosine over bf16.
        for kinds, message in [
            ((ord("b"), 16), "The scalar kind is not supported"),
            ((ord("c"), 4), "The metric of the stored vector similarity index (cos) does not match the index definition (l2sq)"),
        ]:
            error = damaged_error(head + 13, "<2B", *kinds)
            assert "INCORRECT_DATA" in error and message in error

        # The key of a node is the number of its row.
        nearest = int(expected.splitlines()[0])
        node = next(node for node in nodes if struct.unpack_from("<Q", raw, node)[0] == nearest)
        error = damaged_error(node, "<Q", size)
        assert "INCORRECT_DATA" in error and f"returned row {size}, but its granule has {rows} rows" in error

        # Declared sizes far beyond the end of the file: the rows, the nodes, the neighbor slots of a node.
        for offset, field, value in [(16, "<I", 2**29), (graph, "<Q", 3 * 2**40), (graph + 16, "<Q", 2**29)]:
            assert "CANNOT_READ_ALL_DATA" in damaged_error(offset, field, value)

        # No rows, but 512 MiB per vector. The vectors are cut out, and the padding keeps the size of the file.
        vector_size = 2**29 - 2
        empty = bytearray(raw[:16] + struct.pack("<2I", 0, vector_size) + raw[head:] + bytes(rows * cols))
        struct.pack_into("<Q", empty, 24 + 33, vector_size // 2)  # dimensions, 2 bytes each
        struct.pack_into("<Q", empty, 24 + 64, 0)  # the number of nodes
        error = load_error(empty)
        assert "INCORRECT_DATA" in error and "The index has no vectors" in error

        # The declared sizes were not allocated. Sanitizer builds do not track the memory of usearch and cannot show it.
        node1.query("SYSTEM FLUSH LOGS query_log")
        memory = node1.query("SELECT max(memory_usage) FROM system.query_log WHERE log_comment = 't_vector_damaged'")
        assert 0 < int(memory) < 100 * 2**20

        # Restored: the search works again, so the failures came from the index file, not a broken table.
        bash(node1, f"cp {backup} {index}")
        assert cold_query(node1, search, {}) == expected
    finally:
        bash(node1, f"rm -f {backup}")
        node1.query("DROP TABLE IF EXISTS t_vector SYNC")


def test_packed_part_fetch_checksum(started_cluster):
    # Converted from stateless test 04506_packed_part_fetch_checksum.sh.
    # The source table (with the packed part, corrupted on the local filesystem) lives on node1
    # and the destination table fetches from it over the interserver protocol from node2.
    node1.query("DROP TABLE IF EXISTS packed_fetch_src SYNC")
    node2.query("DROP TABLE IF EXISTS packed_fetch_dst SYNC")

    # Source holds a packed part; destination fetches it with ALTER ... FETCH PART.
    # min_bytes_for_full_part_storage forces packed storage (the whole part in a single data.packed).
    node1.query(
        """
        CREATE TABLE packed_fetch_src (a UInt64, s String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_corrupted_part_files/packed_fetch', 'src') ORDER BY a
        SETTINGS min_bytes_for_full_part_storage = '1G', min_bytes_for_wide_part = 0, old_parts_lifetime = 100000
        """
    )
    node2.query(
        """
        CREATE TABLE packed_fetch_dst (a UInt64, s String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/test_corrupted_part_files/packed_fetch_dst', 'dst') ORDER BY a
        SETTINGS min_bytes_for_full_part_storage = '1G', min_bytes_for_wide_part = 0, old_parts_lifetime = 100000
        """
    )
    node1.query("INSERT INTO packed_fetch_src VALUES (1, 'hello'), (2, 'world')", settings={"insert_keeper_fault_injection_probability": 0})

    data_path = get_active_part_path(node1, "packed_fetch_src")

    # Sanity check: the part must actually be packed for this test to be meaningful.
    assert node1.query("SELECT part_storage_type FROM system.parts WHERE database = 'default' AND table = 'packed_fetch_src' AND active") == "Packed\n"

    # Corrupt a byte inside a column data file (.bin) of the single data.packed archive. checksums.txt
    # stays intact, so the part is still loadable but its contents no longer match the checksums it
    # advertises. Locate the file by the .bin extension, not by an exact stem: the on-disk stem is the
    # column name only when it is short enough; with replace_long_file_name_to_hash and a small
    # max_file_name_length the stem is replaced by its hash, but the .bin extension is kept.
    # Pick the largest .bin so the 4 bytes land squarely inside a checksummed region.
    listing = bash(node1, f"clickhouse packed-io -i {data_path}data.packed --list 2>/dev/null | awk '$1 ~ /\\.bin$/ {{ print $3, $4 }}' | sort -k2 -n | tail -1")
    bin_offset, bin_size = (int(x) for x in listing.split())
    bash(node1, f"printf '\\xAA\\xBB\\xCC\\xDD' | dd of={data_path}data.packed bs=1 seek={bin_offset + bin_size // 2} count=4 conv=notrunc 2>/dev/null")

    # Fetching the corrupted packed part must be rejected by checksum verification, exactly as it is for
    # full part storage. If verification is skipped, the corrupted part is silently accepted into
    # detached/ and would be propagated across replicas.
    node2.query_and_get_error("ALTER TABLE packed_fetch_dst FETCH PART 'all_0_0_0' FROM '/clickhouse/tables/test_corrupted_part_files/packed_fetch'")

    assert node2.query("SELECT count() FROM system.detached_parts WHERE database = 'default' AND table = 'packed_fetch_dst'") == "0\n"

    node1.query("DROP TABLE packed_fetch_src SYNC")
    node2.query("DROP TABLE packed_fetch_dst SYNC")


# The tests below are converted from stateless test 04545_empty_columns_txt_not_fatal.sh.
#
# writeColumns rewrites columns.txt in place (no atomic rename, no fsync), so an interrupted rewrite
# plus a power loss can leave a zero-byte columns.txt in a committed part directory. An empty
# columns.txt used to throw on load (NamesAndTypesList::readText begins with assertString) and
# detach the whole part as broken, losing every row of an otherwise-intact part. It must instead be
# treated like an absent columns.txt: for a wide part the column list (including any persistent
# virtual columns the part carries) is rebuilt from metadata.
#
# Each case manipulates one part's columns.txt by an absolute path captured once, so every table
# must hold exactly one active part with no covered sibling: merges are stopped and the insert block
# size is pinned so that a single insert produces a single part.

# A single part per insert, whatever the server's block-size defaults are.
ONE_PART_PER_INSERT = {
    "max_insert_threads": 1,
    "min_insert_block_size_rows": 100000,
    "min_insert_block_size_bytes": 0,
    "max_block_size": 100000,
}

# The recovery under test rebuilds a wide part's column list from the stream files present in the
# part directory, so the part must be wide and unpacked. Persistent virtual columns are off unless a
# case asks for them.
WIDE_PART_SETTINGS = """min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
                 min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
                 enable_block_number_column = 0, enable_block_offset_column = 0"""


def create_wide_part_table(table, columns, order_by, extra_settings=""):
    node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node1.query(
        f"""
        CREATE TABLE {table} ({columns})
        ENGINE = MergeTree ORDER BY {order_by}
        SETTINGS {WIDE_PART_SETTINGS}{extra_settings}
        """
    )


def truncate_file(node, path):
    bash(node, f": > {shlex.quote(path)}")


def assert_no_detached_parts(table):
    # A part lost to a failed rebuild is detached as broken, and a row-count or digest oracle alone
    # can miss that: for a part produced by a mutation the entry is still in the mutations list, so
    # the server replays it from the source part and the query results match again while the part
    # under test is gone. Measured on master, which destroys the mutated part twice (first
    # CANNOT_PARSE_INPUT on the empty file, then CORRUPTED_DATA because its own rebuild drops
    # _row_exists) and still answers 500 rows with the expected digest.
    assert node1.query(f"SELECT count() FROM system.detached_parts WHERE database = 'default' AND table = '{table}'") == "0\n"


def single_wide_part_path(table):
    # The fixture is only meaningful on a single wide part in full storage: a compact part keeps its
    # column list nowhere else, and a packed part has no per-column stream files to rebuild from.
    assert node1.query(f"SELECT count() FROM system.parts WHERE database = 'default' AND table = '{table}' AND active") == "1\n"
    assert node1.query(f"SELECT part_type, part_storage_type FROM system.parts WHERE database = 'default' AND table = '{table}' AND active") == "Wide\tFull\n"
    return get_active_part_path(node1, table)


def empty_columns_txt_reload_cycle(table, digest_query, expect_digest, expect_columns_txt):
    """Empty columns.txt, then absent columns.txt, must both leave the part intact.

    The assertions are server-side (row counts and per-column digests) plus one read of the
    quiescent, detached part directory: a rebuild that only lived in memory would leave columns.txt
    empty on disk, and a rebuild that dropped a physical column would read that column back as
    default values while keeping the row count.
    """
    data_path = single_wide_part_path(table)
    assert node1.query(digest_query) == expect_digest

    # An empty (zero-byte) columns.txt must not brick the part.
    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(digest_query) == expect_digest

    # The rebuilt list must have reached disk, so the part loads from the file next time.
    node1.query(f"DETACH TABLE {table}")
    assert bash(node1, f"cat {shlex.quote(data_path + 'columns.txt')}") == expect_columns_txt
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(digest_query) == expect_digest

    # An absent columns.txt must still self-heal (regression guard for the pre-existing path).
    node1.query(f"DETACH TABLE {table}")
    bash(node1, f"rm -f {shlex.quote(data_path + 'columns.txt')}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(digest_query) == expect_digest

    node1.query(f"DROP TABLE {table} SYNC")


def empty_columns_txt_digest_cycle(table, digest_query, expect_digest):
    """Same as above for a column whose values, not the file content, are the oracle.

    A count()-only oracle cannot catch a column dropped from the rebuilt list: the row count
    survives and every value is silently synthesized as a default.
    """
    data_path = single_wide_part_path(table)
    assert node1.query(digest_query) == expect_digest

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(digest_query) == expect_digest

    # Persistence proof: reload from disk and re-digest.
    node1.query(f"DETACH TABLE {table}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(digest_query) == expect_digest

    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_txt_plain_part(started_cluster):
    table = "t_empty_columns"
    create_wide_part_table(table, "a UInt64, s String", "a")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, toString(number) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    empty_columns_txt_reload_cycle(
        table,
        f"SELECT count(), sum(a), sum(cityHash64(s)) FROM {table}",
        "1000\t499500\t12688800205083956790\n",
        "columns format version: 1\n2 columns:\n`a` UInt64\n`s` String\n",
    )


def test_empty_columns_txt_persistent_virtual_columns(started_cluster):
    # The part physically carries _block_number and _block_offset, which getAllPhysical() does not
    # report; the rebuild must append them in the order writeColumns wrote them (physical columns
    # first) or columns_substreams.txt validation detaches the part.
    table = "t_empty_columns_bn"
    create_wide_part_table(
        table,
        "a UInt64, s String",
        "a",
        ", enable_block_number_column = 1, enable_block_offset_column = 1",
    )
    # Two inserts plus OPTIMIZE FINAL produce a merged part that physically writes the two columns.
    # Merges are stopped only afterwards, so the captured part directory does not move.
    node1.query(f"INSERT INTO {table} SELECT number, toString(number) FROM numbers(500)", settings=ONE_PART_PER_INSERT)
    node1.query(f"INSERT INTO {table} SELECT number + 500, toString(number) FROM numbers(500)", settings=ONE_PART_PER_INSERT)
    node1.query(f"OPTIMIZE TABLE {table} FINAL")
    node1.query(f"SYSTEM STOP MERGES {table}")

    empty_columns_txt_reload_cycle(
        table,
        f"SELECT count(), sum(a), sum(cityHash64(s)) FROM {table}",
        "1000\t499500\t12444261028201855304\n",
        "columns format version: 1\n4 columns:\n`a` UInt64\n`s` String\n`_block_number` UInt64\n`_block_offset` UInt64\n",
    )


def test_empty_columns_txt_lightweight_delete_mask(started_cluster):
    # The rebuild must keep _row_exists, otherwise the deletion mask is silently dropped and the
    # deleted rows reappear.
    table = "t_empty_columns_ld"
    create_wide_part_table(table, "a UInt64, s String", "a")
    node1.query(f"INSERT INTO {table} SELECT number, toString(number) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)
    # Materialize the deletion mask, then stop merges so the mutated part directory does not move.
    node1.query(f"DELETE FROM {table} WHERE a % 2 = 0", settings={"mutations_sync": 2})
    node1.query(f"SYSTEM STOP MERGES {table}")

    empty_columns_txt_reload_cycle(
        table,
        f"SELECT count(), sum(a), sum(cityHash64(s)) FROM {table}",
        "500\t250000\t6753304225218678229\n",
        "columns format version: 1\n3 columns:\n`a` UInt64\n`s` String\n`_row_exists` UInt8\n",
    )


def test_empty_columns_txt_tuple_column(started_cluster):
    # SerializationTuple emits only element streams and no <column>.bin, so presence detection must
    # enumerate the column's streams instead of probing one fixed path, or the whole Tuple is
    # dropped from the rebuilt list and read back as defaults.
    table = "t_empty_columns_tuple"
    create_wide_part_table(table, "a UInt64, t Tuple(x UInt64, y String)", "a")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, (number * 2, toString(number)) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    empty_columns_txt_digest_cycle(table, f"SELECT sum(t.x) FROM {table}", "999000\n")


def test_empty_columns_txt_map_column(started_cluster):
    # A Map column likewise has no <column>.bin: only size, key and value streams.
    table = "t_empty_columns_map"
    create_wide_part_table(table, "a UInt64, m Map(String, UInt64)", "a")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, map('k', number * 3) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    empty_columns_txt_digest_cycle(table, f"SELECT sum(m['k']) FROM {table}", "1498500\n")


def test_empty_columns_txt_bucketed_map_column(started_cluster):
    # A bucketed Map writes m.buckets_info, m.0.size0, m.0.keys, ..., none of which match the
    # default serialization's streams (m.size0, m.keys, ...). Presence detection must not assume the
    # default serialization, or the column is judged absent and dropped, and columns_substreams.txt
    # validation then detaches the part.
    table = "t_empty_columns_map_bucketed"
    create_wide_part_table(
        table,
        "a UInt64, m Map(String, UInt64)",
        "a",
        ", map_serialization_version = 'with_buckets',"
        " map_serialization_version_for_zero_level_parts = 'with_buckets',"
        " max_buckets_in_map = 11, map_buckets_strategy = 'constant'",
    )
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, map('k', number * 3) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    empty_columns_txt_digest_cycle(table, f"SELECT sum(m['k']) FROM {table}", "1498500\n")


def test_empty_columns_txt_shared_nested_offsets(started_cluster):
    # With share_nested_offsets a Nested column added by ALTER (n.b) has no data of its own; its
    # only on-disk stream is the offsets stream owned by n.a. The rebuild must decide presence from
    # a column's own streams, not from any stream that merely exists, or n.b is wrongly included and
    # columns_substreams.txt validation detaches the part.
    table = "t_empty_columns_nested"
    create_wide_part_table(table, "id UInt64, `n.a` Array(UInt64)", "id", ", share_nested_offsets = 1")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, [number, number + 1] FROM numbers(1000)", settings=ONE_PART_PER_INSERT)
    node1.query(f"ALTER TABLE {table} ADD COLUMN `n.b` Array(String)")

    data_path = single_wide_part_path(table)
    assert node1.query(f"SELECT sum(arraySum(n.a)) FROM {table}") == "1000000\n"

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")

    # A single active part proves validation passed, i.e. the data-less n.b was not included.
    assert node1.query(f"SELECT count() FROM system.parts WHERE database = 'default' AND table = '{table}' AND active") == "1\n"
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT sum(arraySum(n.a)) FROM {table}") == "1000000\n"

    # Persistence proof: reload from disk and re-digest.
    node1.query(f"DETACH TABLE {table}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT sum(arraySum(n.a)) FROM {table}") == "1000000\n"

    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_txt_discarded_substreams_refused(started_cluster):
    # columns_substreams.txt present but discarded as corrupted: recovery must refuse instead of
    # inferring presence from the default serialization. A bucketed Map is stored as m.buckets_info,
    # m.0.keys, ..., so the default streams are absent, the column would be judged missing, and
    # writeColumns would persist that omission, leaving an intact column reading back as all-default
    # values. Refusing detaches the part, which is recoverable.
    #
    # The asserted outcome (nothing active, the part kept in detached) is also what a server that
    # simply fails to parse the empty file produces, so this case pins the deliberate refusal; it is
    # not an oracle for the recovery itself.
    table = "t_empty_columns_discarded"
    create_wide_part_table(
        table,
        "a UInt64, m Map(String, UInt64)",
        "a",
        ", map_serialization_version = 'with_buckets',"
        " map_serialization_version_for_zero_level_parts = 'with_buckets',"
        " max_buckets_in_map = 11, map_buckets_strategy = 'constant'",
    )
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, map('k', number * 3) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    data_path = single_wide_part_path(table)
    assert node1.query(f"SELECT sum(m['k']) FROM {table}") == "1498500\n"

    node1.query(f"DETACH TABLE {table}")
    # Give the first substream a prefix that does not match its column: the rename-bug corruption
    # that loadColumnsSubstreams discards for wide parts. Rewriting whichever substream comes first
    # keeps this independent of the stream names the serialization versions produce.
    bash(node1, f"sed -i '0,/^\\t/s/^\\t.*/\\tnot_a_valid_prefix/' {shlex.quote(data_path + 'columns_substreams.txt')}")
    truncate_file(node1, data_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")

    # The replica may then cover the lost part with an empty one, so check rows rather than parts.
    assert node1.query(f"SELECT count() FROM {table}") == "0\n"
    # The part is kept for recovery rather than deleted.
    assert node1.query(f"SELECT count() FROM system.detached_parts WHERE database = 'default' AND table = '{table}'") == "1\n"
    # Pin the branch: the part state above is also what the other refusals and an unfixed server
    # produce, so without this the case passes with the discarded-substreams guard removed.
    assert node1.contains_in_log("was discarded as corrupted")

    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_txt_without_substreams_file(started_cluster):
    # columns_substreams.txt is the primary presence oracle, but a part predating it must still
    # recover by enumerating each column's own streams. Remove both files so the fallback is
    # exercised, on a Tuple that a single-fixed-path probe would wrongly drop.
    table = "t_empty_columns_fallback"
    create_wide_part_table(table, "a UInt64, t Tuple(x UInt64, y String)", "a")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, (number * 2, toString(number)) FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    data_path = single_wide_part_path(table)
    assert node1.query(f"SELECT sum(t.x) FROM {table}") == "999000\n"

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    bash(node1, f"rm -f {shlex.quote(data_path + 'columns_substreams.txt')}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT sum(t.x) FROM {table}") == "999000\n"

    # Persistence proof: reload from disk and re-digest.
    node1.query(f"DETACH TABLE {table}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT sum(t.x) FROM {table}") == "999000\n"

    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_txt_without_substreams_file_shared_offsets(started_cluster):
    # On the legacy no-substreams path a column's presence is decided by enumerating its own
    # streams. With share_nested_offsets the offsets stream is named after the Nested table, so it
    # exists as soon as any sibling has data: accepting it lists a data-less n.b in the rebuilt
    # columns.txt and CHECK TABLE then reports NO_FILE_IN_DATA_PART.
    table = "t_empty_columns_shared_offsets"
    create_wide_part_table(table, "id UInt64, `n.a` Array(UInt64)", "id", ", share_nested_offsets = 1")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, [number, number + 1] FROM numbers(1000)", settings=ONE_PART_PER_INSERT)
    node1.query(f"ALTER TABLE {table} ADD COLUMN `n.b` Array(String)")

    data_path = single_wide_part_path(table)
    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    bash(node1, f"rm -f {shlex.quote(data_path + 'columns_substreams.txt')}")
    node1.query(f"ATTACH TABLE {table}")

    # CHECK TABLE returns 1 for a table with no parts at all, so assert the part is still there.
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT sum(arraySum(n.a)) FROM {table}") == "1000000\n"
    assert node1.query(f"CHECK TABLE {table} SETTINGS check_query_single_value_result = 1") == "1\n"
    node1.query(f"DROP TABLE {table} SYNC")

    # Control: the same shape with n.b written with data must keep n.b, so the rule above rejects
    # only streams the column does not own.
    control = "t_empty_columns_shared_offsets_data"
    create_wide_part_table(control, "id UInt64, `n.a` Array(UInt64), `n.b` Array(String)", "id", ", share_nested_offsets = 1")
    node1.query(f"SYSTEM STOP MERGES {control}")
    node1.query(f"INSERT INTO {control} SELECT number, [number, number + 1], ['x', 'y'] FROM numbers(1000)", settings=ONE_PART_PER_INSERT)

    control_path = single_wide_part_path(control)
    node1.query(f"DETACH TABLE {control}")
    truncate_file(node1, control_path + "columns.txt")
    bash(node1, f"rm -f {shlex.quote(control_path + 'columns_substreams.txt')}")
    node1.query(f"ATTACH TABLE {control}")

    assert_no_detached_parts(control)
    assert node1.query(f"SELECT sum(arraySum(n.a)), sum(length(n.b)) FROM {control}") == "1000000\t2000\n"
    assert node1.query(f"CHECK TABLE {control} SETTINGS check_query_single_value_result = 1") == "1\n"
    node1.query(f"DROP TABLE {control} SYNC")


def renamed_column_part(table):
    """A wide part that predates a still-pending ALTER RENAME COLUMN.

    RENAME COLUMN renames files in a mutation, so with merges stopped the part keeps `arr` on disk
    and is read as `arr2` through AlterConversions. A list rebuilt from the current metadata can
    only look for `arr2`, and Array has no serialization.json entry, so nothing further in the load
    notices that the rebuild dropped the column.
    """
    create_wide_part_table(table, "a UInt64, arr Array(UInt64)", "a")
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, [number, number + 1] FROM numbers(1000)", settings=ONE_PART_PER_INSERT)
    node1.query(f"ALTER TABLE {table} RENAME COLUMN arr TO arr2", settings={"alter_sync": 0})

    data_path = single_wide_part_path(table)
    assert node1.query(f"SELECT count(), sum(arraySum(arr2)) FROM {table}") == "1000\t1000000\n"
    return data_path


def assert_renamed_part_left_for_recovery(table, log_message):
    """The part must be detached with its data and its emptied columns.txt as they were.

    A row count is not the oracle here: loading the part without `arr` keeps all 1000 rows and
    answers `arr2` as default values, and the pending rename then materializes that loss into a new
    part. The rebuilt list must also not have reached disk, or the next load repeats it.
    """
    assert node1.query(f"SELECT count(), sum(arraySum(arr2)) FROM {table}") == "0\t0\n"
    detached = node1.query(f"SELECT path FROM system.detached_parts WHERE database = 'default' AND table = '{table}'").strip()
    assert detached.startswith("/"), f"Part was not detached: {detached}"
    detached = detached.rstrip("/") + "/"
    assert bash(node1, f"stat -c %s {shlex.quote(detached + 'columns.txt')}").strip() == "0"
    assert file_exists(node1, detached + "arr.bin")
    assert node1.contains_in_log(log_message)


def test_empty_columns_txt_renamed_column(started_cluster):
    # columns_substreams.txt names the columns the part wrote, so the rebuilt list is checked
    # against it and the part is kept for recovery instead of losing the renamed column.
    table = "t_empty_columns_renamed"
    data_path = renamed_column_part(table)

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")

    assert_renamed_part_left_for_recovery(table, "it stores columns")
    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_txt_projection_part(started_cluster):
    # A projection lists the parent virtuals it stores among its own physical columns, so a rebuild
    # that appends the persistent virtuals unconditionally writes `_block_number` twice; the
    # projection then fails to load with DUPLICATE_COLUMN and is marked broken.
    table = "t_empty_columns_projection"
    create_wide_part_table(
        table,
        "id UInt64, v UInt64",
        "id",
        ", enable_block_number_column = 1, enable_block_offset_column = 1,"
        " allow_commit_order_projection = 1, deduplicate_merge_projection_mode = 'rebuild'",
    )
    node1.query(f"ALTER TABLE {table} ADD PROJECTION p (SELECT id, v, _block_number ORDER BY v)")
    node1.query(f"INSERT INTO {table} SELECT number, number * 2 FROM numbers(300)", settings=ONE_PART_PER_INSERT)
    node1.query(f"INSERT INTO {table} SELECT number + 300, number FROM numbers(300)", settings=ONE_PART_PER_INSERT)
    # Merge so the projection is materialized in one part, then freeze the layout.
    node1.query(f"OPTIMIZE TABLE {table} FINAL")
    node1.query(f"SYSTEM STOP MERGES {table}")

    proj_path = node1.query(f"SELECT path FROM system.projection_parts WHERE database = 'default' AND table = '{table}' AND active").strip()
    assert proj_path.startswith("/"), f"Projection path is relative: {proj_path}"
    assert node1.query(f"SELECT count(), sum(v) FROM {table}") == "600\t134550\n"

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, proj_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")

    assert node1.query(f"SELECT count() FROM system.projection_parts WHERE database = 'default' AND table = '{table}' AND active AND NOT is_broken") == "1\n"
    assert bash(node1, f"grep -c '^`_block_number`' {shlex.quote(proj_path + 'columns.txt')}").strip() == "1"
    assert node1.query(f"SELECT count(), sum(v) FROM {table}") == "600\t134550\n"

    node1.query(f"DROP TABLE {table} SYNC")


# The tests below are converted from stateless test 05229_zero_length_columns_txt_replicated.sh.
#
# ReplicatedMergeTree loads its parts with require_part_metadata = true, where a rebuilt column list
# is only accepted when columns_substreams.txt recorded the part's own column list and the rebuilt
# list matches it exactly. Without that record there is nothing to verify the rebuilt list against,
# so the part is still detached as broken and re-fetched from a healthy replica.


def create_wide_part_replicated_table(table):
    node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node1.query(
        f"""
        CREATE TABLE {table} (id UInt64, val UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table}', 'r1') ORDER BY id
        SETTINGS {WIDE_PART_SETTINGS}
        """
    )
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(f"INSERT INTO {table} SELECT number, number + 1 FROM numbers(500)", settings=ONE_PART_PER_INSERT)


def test_empty_columns_txt_replicated(started_cluster):
    table = "t_empty_columns_replicated"
    create_wide_part_replicated_table(table)

    data_path = single_wide_part_path(table)
    assert node1.query(f"SELECT count(), sum(val) FROM {table}") == "500\t125250\n"

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT count(), sum(val) FROM {table}") == "500\t125250\n"

    # Persistence proof: reload from disk and re-digest.
    node1.query(f"DETACH TABLE {table}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT count(), sum(val) FROM {table}") == "500\t125250\n"

    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_txt_replicated_without_substreams_file(started_cluster):
    # Nothing verifies the rebuilt list, so the part must stay broken rather than be loaded with a
    # list that may silently miss a column lost together with columns.txt.
    table = "t_empty_columns_replicated_unverifiable"
    create_wide_part_replicated_table(table)

    data_path = single_wide_part_path(table)
    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns.txt")
    bash(node1, f"rm -f {shlex.quote(data_path + 'columns_substreams.txt')}")
    node1.query(f"ATTACH TABLE {table}")

    # The replica may then cover the lost part with an empty one, so check rows rather than parts.
    assert node1.query(f"SELECT count() FROM {table}") == "0\n"
    assert node1.query(f"SELECT count() FROM system.detached_parts WHERE database = 'default' AND table = '{table}'") == "1\n"
    assert node1.contains_in_log("columns_substreams.txt to rebuild it from")

    node1.query(f"DROP TABLE {table} SYNC")


def test_empty_columns_substreams_txt_replicated(started_cluster):
    # columns_substreams.txt is not covered by the part checksums, so a power loss can leave it empty
    # while the rest of the part is intact. It must be taken as absent - also under
    # require_part_metadata - instead of detaching the part: this replica is the only one, so a
    # detached part would not be re-fetched and its rows would be gone. The MergeTree case is covered
    # by stateless test 05814_zero_length_columns_substreams_txt.sh.
    table = "t_empty_columns_substreams_replicated"
    create_wide_part_replicated_table(table)

    data_path = single_wide_part_path(table)
    assert node1.query(f"SELECT count(), sum(val) FROM {table}") == "500\t125250\n"

    node1.query(f"DETACH TABLE {table}")
    truncate_file(node1, data_path + "columns_substreams.txt")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT count(), sum(val) FROM {table}") == "500\t125250\n"
    assert node1.query(f"CHECK TABLE {table} SETTINGS check_query_single_value_result = 1") == "1\n"
    assert node1.contains_in_log("Ignoring empty columns_substreams.txt in part all_0_0_0")

    # The file stays empty on disk, so the next load must take the same path.
    node1.query(f"DETACH TABLE {table}")
    node1.query(f"ATTACH TABLE {table}")
    assert_no_detached_parts(table)
    assert node1.query(f"SELECT count(), sum(val) FROM {table}") == "500\t125250\n"

    node1.query(f"DROP TABLE {table} SYNC")


NESTED_COLUMNS = "id UInt64, `n.a` Array(UInt64), `n.c` Array(String)"
NESTED_DIGEST = "SELECT count(), sum(arraySum(n.a)), sum(length(n.c)) FROM {}"
COMPACT_PART_SETTINGS = """min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = '10G',
                 min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
                 write_marks_for_substreams_in_compact_parts = 0"""


def create_nested_table(table, share_nested_offsets, part_settings):
    node1.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node1.query(
        f"""
        CREATE TABLE {table} ({NESTED_COLUMNS}) ENGINE = MergeTree ORDER BY id
        SETTINGS share_nested_offsets = {share_nested_offsets}, {part_settings}
        """
    )
    node1.query(f"SYSTEM STOP MERGES {table}")
    node1.query(
        f"INSERT INTO {table} SELECT number, range(number % 3), arrayMap(x -> toString(x), range(number % 3)) FROM numbers(1000)",
        settings=ONE_PART_PER_INSERT,
    )
    assert node1.query(NESTED_DIGEST.format(table)) == "1000\t333\t999\n"


def detach_single_part(table):
    name = node1.query(f"SELECT name FROM system.parts WHERE database = 'default' AND table = '{table}' AND active").strip()
    node1.query(f"ALTER TABLE {table} DETACH PART '{name}'")
    path = node1.query(f"SELECT path FROM system.detached_parts WHERE database = 'default' AND table = '{table}' AND name = '{name}'").strip()
    assert path.startswith("/"), f"Path is relative: {path}"
    return name, path.rstrip("/") + "/"


def remove_columns_substreams(path):
    bash(node1, f"rm -f {shlex.quote(path + 'columns_substreams.txt')}")
    assert not file_exists(node1, path + "columns_substreams.txt")


def copy_detached_part(source_path, table, name):
    detached = node1.query(f"SELECT data_paths[1] FROM system.tables WHERE database = 'default' AND name = '{table}'").strip() + "detached/"
    bash(node1, f"cp -a {shlex.quote(source_path.rstrip('/'))} {shlex.quote(detached + name)}")


def check_copy_is_refused(source, target, target_share_nested_offsets, part_settings):
    # A copy of the only part of `source`, without columns_substreams.txt, is refused by a table with
    # the other layout and stays in its `detached`.
    create_nested_table(target, target_share_nested_offsets, part_settings)
    node1.query(f"TRUNCATE TABLE {target}")
    _, path = detach_single_part(source)
    remove_columns_substreams(path)
    copy_detached_part(path, target, "all_100_100_0")
    error = node1.query_and_get_error(f"ALTER TABLE {target} ATTACH PART 'all_100_100_0'")
    written = "false" if target_share_nested_offsets else "true"
    assert "BAD_ARGUMENTS" in error and f"was written with share_nested_offsets = {written}" in error, error
    assert node1.query(f"SELECT name FROM system.detached_parts WHERE database = 'default' AND table = '{target}'") == "all_100_100_0\n"
    node1.query(f"DROP TABLE {target} SYNC")


def test_attach_part_without_columns_substreams_share_nested_offsets(started_cluster):
    # ATTACH PART checks that a part has the share_nested_offsets layout of the table. A part
    # without a usable columns_substreams.txt (written before 25.8, or the file was discarded or
    # lost) is judged by its stream files if it is Wide, and taken as sharing the sizes if it is
    # Compact.
    shared = "t_attach_no_substreams_shared"
    unshared = "t_attach_no_substreams_unshared"

    # Wide, shared sizes, no file: attaches back; a copy into a table with own sizes is refused.
    create_nested_table(shared, 1, WIDE_PART_SETTINGS)
    name, path = detach_single_part(shared)
    remove_columns_substreams(path)
    node1.query(f"ALTER TABLE {shared} ATTACH PART '{name}'")
    assert node1.query(NESTED_DIGEST.format(shared)) == "1000\t333\t999\n"

    check_copy_is_refused(shared, unshared, 0, WIDE_PART_SETTINGS)
    node1.query(f"DROP TABLE {shared} SYNC")

    # Wide, own sizes, the file discarded as corrupted and then absent: attaches back; a copy into a
    # table that shares the sizes is refused.
    create_nested_table(unshared, 0, WIDE_PART_SETTINGS)
    name, path = detach_single_part(unshared)
    bash(node1, f"sed -i '0,/^\\t/s/^\\t.*/\\tnot_a_valid_prefix/' {shlex.quote(path + 'columns_substreams.txt')}")
    node1.query(f"ALTER TABLE {unshared} ATTACH PART '{name}'")
    assert node1.query(NESTED_DIGEST.format(unshared)) == "1000\t333\t999\n"
    # The record was discarded, so the stream files decided.
    assert node1.contains_in_log(f"{unshared} .*Ignoring corrupted columns_substreams.txt")
    name, path = detach_single_part(unshared)
    remove_columns_substreams(path)
    node1.query(f"ALTER TABLE {unshared} ATTACH PART '{name}'")
    assert node1.query(NESTED_DIGEST.format(unshared)) == "1000\t333\t999\n"

    check_copy_is_refused(unshared, shared, 1, WIDE_PART_SETTINGS)
    node1.query(f"DROP TABLE {unshared} SYNC")

    # Compact, shared sizes, no file or an empty one: attaches back; a copy into a table with own
    # sizes is refused.
    create_nested_table(shared, 1, COMPACT_PART_SETTINGS)
    assert node1.query(f"SELECT part_type FROM system.parts WHERE database = 'default' AND table = '{shared}' AND active") == "Compact\n"
    name, path = detach_single_part(shared)
    assert file_nonempty(node1, path + "columns_substreams.txt")
    truncate_file(node1, path + "columns_substreams.txt")
    node1.query(f"ALTER TABLE {shared} ATTACH PART '{name}'")
    assert node1.query(NESTED_DIGEST.format(shared)) == "1000\t333\t999\n"
    name, path = detach_single_part(shared)
    remove_columns_substreams(path)
    node1.query(f"ALTER TABLE {shared} ATTACH PART '{name}'")
    assert node1.query(NESTED_DIGEST.format(shared)) == "1000\t333\t999\n"

    check_copy_is_refused(shared, unshared, 0, COMPACT_PART_SETTINGS)
    node1.query(f"DROP TABLE {shared} SYNC")
