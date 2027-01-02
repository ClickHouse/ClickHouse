import logging
import os
import time

import pytest

from helpers.cluster import ClickHouseCluster, is_arm

logging.getLogger().setLevel(logging.INFO)
logging.getLogger().addHandler(logging.StreamHandler())

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

# The Hive test cluster runs the `lgboustc/hive_test` image, which is amd64-only. On ARM runners it
# can only start under (very slow) QEMU emulation, so the Hadoop + Hive metastore + HiveServer2 JVM
# stack never becomes reachable within the test budget and the `started_cluster` fixture times out
# regardless of how generous the timeout is. Skip on ARM, matching the other tests that depend on
# amd64-only images (e.g. `test_mysql57_database_engine`).
if is_arm():
    pytestmark = pytest.mark.skip
else:
    # Even on amd64 the Hive cluster brings up a full Hadoop + Hive metastore + HiveServer2 JVM
    # stack, which on a loaded (cpus=3) CI runner can take longer than the default per-test timeout
    # of 900s to become reachable - the `started_cluster` fixture then exhausts the budget while
    # polling the metastore in `prepare_hive_data.sh` and the test fails before any assertion runs.
    # Give the whole module a more generous budget (matching other heavy external-service tests such
    # as `test_storage_rabbitmq` and `test_backup_restore_new`).
    pytestmark = pytest.mark.timeout(1800)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "h0_0_0",
            main_configs=["configs/config.xml"],
            extra_configs=["configs/hdfs-site.xml"],
            with_hive=True,
            stay_alive=True,
        )

        logging.info("Starting cluster ...")
        cluster.start()

        hive_container = cluster.get_instance_docker_id("hdfs1")
        cluster.copy_file_to_container(
            hive_container,
            os.path.join(SCRIPT_DIR, "data", "prepare_hive_data.sh"),
            "/prepare_hive_data.sh",
        )
        # The Hive metastore / HiveServer2 may still be starting up; retry the data
        # preparation (the script is idempotent) until the hive CLI can talk to it.
        last_error = None
        for _ in range(20):
            try:
                cluster.exec_in_container(hive_container, ["bash", "-c", "bash /prepare_hive_data.sh"])
                last_error = None
                break
            except Exception as e:  # noqa: BLE001
                last_error = e
                time.sleep(15)
        if last_error is not None:
            raise last_error
        yield cluster
    finally:
        cluster.shutdown()


def query_with_retry(node, query, retries=20, sleep=10):
    # The Hive metastore can take a while to accept connections after the cluster
    # starts; StorageHive connects lazily on the first read, so retry until it succeeds.
    last_error = None
    for _ in range(retries):
        try:
            return node.query(query)
        except Exception as e:  # noqa: BLE001
            last_error = e
            time.sleep(sleep)
    raise last_error


def test_select_without_where(started_cluster):
    # Regression test for https://github.com/ClickHouse/ClickHouse/issues/102636:
    # `SELECT * FROM hive_table` without a WHERE clause passed a null filter to
    # StorageHive, which dereferenced it and terminated the server with a
    # segmentation fault. A query with a WHERE clause happened to avoid the crash.
    node = started_cluster.instances["h0_0_0"]

    node.query("DROP TABLE IF EXISTS default.hive_demo")
    node.query(
        """
        CREATE TABLE default.hive_demo (`id` Nullable(String), `score` Nullable(Int32), `day` Nullable(String))
        ENGINE = Hive('thrift://hivetest:9083', 'test', 'demo') PARTITION BY(day)
        """
    )

    # No WHERE clause: this used to crash the server.
    assert query_with_retry(node, "SELECT count(*) FROM default.hive_demo").strip() == "4"
    assert node.query("SELECT id, score, day FROM default.hive_demo ORDER BY day, id") == "a\t1\t2021-11-01\nb\t2\t2021-11-05\nc\t3\t2021-11-05\nd\t4\t2021-11-11\n"

    # A read with a filter exercises partition (and split) pruning ...
    assert node.query("SELECT count(*) FROM default.hive_demo WHERE day = '2021-11-05'").strip() == "2"

    # ... and must not leave stale pruning state on the process-wide cached hive file:
    # a subsequent unfiltered read of the same table still returns all rows.
    assert node.query("SELECT count(*) FROM default.hive_demo").strip() == "4"
    assert node.query("SELECT count(*) FROM default.hive_demo WHERE day = '2021-11-01'").strip() == "1"
    assert node.query("SELECT count(*) FROM default.hive_demo").strip() == "4"

    # The CSV settings of a query do not apply to the partition values.
    assert (
        node.query(
            "SELECT count(*) FROM default.hive_demo SETTINGS input_format_csv_skip_first_lines = 1"
        ).strip()
        == "4"
    )


def test_orc_split_skip_state_is_query_local(started_cluster):
    # Regression test for the per-query split-skip set (ORC stripe pruning).
    #
    # The set of splits (Parquet row groups / ORC stripes) to skip while reading a file is
    # derived from the query filter, but it used to be stored on the `IHiveFile` objects served
    # from the process-wide `hive_files_cache`. Because those objects are shared between queries,
    # a filtered read could leave a stale split-skip set on a cached file, so a later unfiltered
    # read - or a concurrent query with a different filter - would silently drop the stripes
    # excluded by the earlier predicate. The fix carries the skip set per query instead.
    #
    # `test.demo_orc` has two ORC files in the same partition with disjoint `score` ranges
    # ([1, 2] and [10, 11]). The table enables stripe-level pruning (`enable_orc_stripe_minmax_index = 1`)
    # and disables file-level pruning (`enable_orc_file_minmax_index = 0`, which is on by default): with
    # file-level pruning on, a filter on `score` would discard a whole file before stripe pruning runs, so
    # no per-query split-skip set is ever built. With it off, a filter on the non-partition `score` column
    # prunes one file's stripe - a non-empty per-query split-skip set - while keeping the other. The split
    # filtering only matters here because the ORC reader honours `orc.skip_stripes`.
    node = started_cluster.instances["h0_0_0"]

    node.query("DROP TABLE IF EXISTS default.hive_demo_orc")
    node.query(
        """
        CREATE TABLE default.hive_demo_orc (`id` Nullable(String), `score` Nullable(Int32), `day` Nullable(String))
        ENGINE = Hive('thrift://hivetest:9083', 'test', 'demo_orc') PARTITION BY(day)
        SETTINGS enable_orc_stripe_minmax_index = 1, enable_orc_file_minmax_index = 0
        """
    )

    # Warm the file cache and establish the unfiltered baseline.
    assert query_with_retry(node, "SELECT count(*) FROM default.hive_demo_orc").strip() == "4"

    # A selective read on the non-partition `score` column prunes the [10, 11] file's stripe
    # (a non-empty per-query split-skip set), returning only the [1, 2] file's rows.
    assert node.query("SELECT count(*) FROM default.hive_demo_orc WHERE score < 5").strip() == "2"

    # The split-skip set must not persist on the cached file: a later unfiltered read still
    # returns all rows (before the fix this returned 2, because the stale skip set dropped the
    # second file's stripe).
    assert node.query("SELECT count(*) FROM default.hive_demo_orc").strip() == "4"

    # The opposite filter prunes the other file; an unfiltered read must again return all rows.
    assert node.query("SELECT count(*) FROM default.hive_demo_orc WHERE score > 5").strip() == "2"
    assert node.query("SELECT count(*) FROM default.hive_demo_orc").strip() == "4"
    assert node.query("SELECT id, score FROM default.hive_demo_orc ORDER BY score") == "a\t1\nb\t2\nc\t10\nd\t11\n"


def test_hive_files_cache_is_table_local(started_cluster):
    # Regression test for https://github.com/ClickHouse/ClickHouse/pull/108094#discussion_r3507709555.
    #
    # The `hive_files_cache` lives on the per-remote-table Hive metadata, so it is shared by every
    # ClickHouse `Hive` table over the same remote Hive table (it is keyed only by the remote file
    # path). A cached `IHiveFile` bakes in table-specific state: the minmax-index column layout
    # (`index_names_and_types`), the file format, the partition values, and the `enable_orc_*` minmax
    # settings. `Hive` explicitly allows different ClickHouse schemas/settings over one remote table,
    # so two such tables must not share one cached file - otherwise the second table would prune and
    # interpret the cached minmax index against the first table's layout and could silently keep or
    # skip the wrong data. The fix keys the cache by the remote path plus a signature of that
    # table-specific state, giving mismatched tables independent cache entries.
    #
    # Both tables below point at the same remote `test.demo_orc` (two ORC files, `score` ranges
    # [1, 2] and [10, 11]) but differ in column order and in the minmax settings, so with the fix they
    # occupy separate cache entries. We warm the shared cache through the first table with a selective
    # read (which builds and caches file objects, and loads the stripe minmax, under its own layout and
    # settings), then assert the second table still returns its own correct rows - and that the first
    # table is unaffected by the second's reads.
    node = started_cluster.instances["h0_0_0"]

    node.query("DROP TABLE IF EXISTS default.hive_orc_a")
    node.query("DROP TABLE IF EXISTS default.hive_orc_b")

    # Table A: (id, score) column order, stripe-level pruning on, file-level pruning off.
    node.query(
        """
        CREATE TABLE default.hive_orc_a (`id` Nullable(String), `score` Nullable(Int32), `day` Nullable(String))
        ENGINE = Hive('thrift://hivetest:9083', 'test', 'demo_orc') PARTITION BY(day)
        SETTINGS enable_orc_stripe_minmax_index = 1, enable_orc_file_minmax_index = 0
        """
    )
    # Table B: (score, id) column order and all minmax pruning off - a different cached layout/settings.
    node.query(
        """
        CREATE TABLE default.hive_orc_b (`score` Nullable(Int32), `id` Nullable(String), `day` Nullable(String))
        ENGINE = Hive('thrift://hivetest:9083', 'test', 'demo_orc') PARTITION BY(day)
        SETTINGS enable_orc_stripe_minmax_index = 0, enable_orc_file_minmax_index = 0
        """
    )

    # Warm the shared cache through table A with a selective read (builds the file objects and stripe
    # minmax under A's layout and settings).
    assert query_with_retry(node, "SELECT count(*) FROM default.hive_orc_a WHERE score < 5").strip() == "2"

    # Table B must return its own correct results, evaluated against its own layout and settings - not
    # table A's cached ones (before the fix both tables shared one cached file keyed only by the path).
    assert node.query("SELECT count(*) FROM default.hive_orc_b").strip() == "4"
    assert node.query("SELECT count(*) FROM default.hive_orc_b WHERE score > 5").strip() == "2"
    assert node.query("SELECT id, score FROM default.hive_orc_b ORDER BY score") == "a\t1\nb\t2\nc\t10\nd\t11\n"

    # Table A is likewise unaffected by table B's reads (independent cache entries).
    assert node.query("SELECT count(*) FROM default.hive_orc_a").strip() == "4"
    assert node.query("SELECT id, score FROM default.hive_orc_a ORDER BY score") == "a\t1\nb\t2\nc\t10\nd\t11\n"


def test_selected_rows_not_double_counted(started_cluster):
    # StorageHiveSource reads each file's format through an inner pipeline
    # (StorageHive.cpp: QueryPipeline + PullingPipelineExecutor) and reports the chunk it
    # returns again through ISource auto-progress, so `SelectedRows` / `SelectedBytes` end up
    # at twice the query's own `read_rows` / `read_bytes` unless that inner pipeline has
    # profile event updates disabled. See #116301.
    node = started_cluster.instances["h0_0_0"]

    node.query("DROP TABLE IF EXISTS default.hive_counters")
    node.query(
        """
        CREATE TABLE default.hive_counters (`id` Nullable(String), `score` Nullable(Int32), `day` Nullable(String))
        ENGINE = Hive('thrift://hivetest:9083', 'test', 'demo') PARTITION BY(day)
        """
    )

    # Establish connectivity to the metastore before the measured query, so that the row read
    # back below is a single execution and not one of several retries.
    assert query_with_retry(node, "SELECT count(*) FROM default.hive_counters").strip() == "4"

    # The measured query must request non-partition columns: with only partition columns (as in
    # `count(*)`) `to_read_block` is empty, and for Parquet/ORC the source then serves rows from
    # file metadata without constructing the inner pipeline at all.
    query_id = "hive_selected_rows_double_count"
    node.query(
        "SELECT id, score FROM default.hive_counters FORMAT Null", query_id=query_id
    )
    node.query("SYSTEM FLUSH LOGS query_log")

    read_rows, read_bytes, selected_rows, selected_bytes = (
        node.query(
            f"""
            SELECT read_rows, read_bytes,
                   ProfileEvents['SelectedRows'], ProfileEvents['SelectedBytes']
            FROM system.query_log
            WHERE query_id = '{query_id}' AND type = 'QueryFinish'
            ORDER BY event_time_microseconds DESC LIMIT 1
            """
        )
        .strip()
        .split("\t")
    )

    # The read amounts are pinned as well, so a select that stopped reading the files cannot
    # satisfy the equalities with both sides at zero.
    assert read_rows == "4", (read_rows, read_bytes)
    assert read_bytes != "0", (read_rows, read_bytes)
    assert selected_rows == read_rows, (selected_rows, read_rows)
    assert selected_bytes == read_bytes, (selected_bytes, read_bytes)

    node.query("DROP TABLE default.hive_counters SYNC")


def test_hive_table_function_in_definer_view(started_cluster):
    # A table function whose storage keeps its context weakly (`StorageHive`), inside a
    # `SQL SECURITY DEFINER` view read with table namespaces enabled: the read used to throw
    # `Context has expired`.
    node = started_cluster.instances["h0_0_0"]
    node.query("DROP VIEW IF EXISTS default.hive_definer_view")
    node.query(
        """
        CREATE VIEW default.hive_definer_view SQL SECURITY DEFINER AS
        SELECT * FROM hive('thrift://hivetest:9083', 'test', 'demo', 'id Nullable(String), score Nullable(Int32), day Nullable(String)', 'day')
        """
    )

    assert (
        query_with_retry(node, "SELECT count() FROM default.hive_definer_view").strip()
        == "4"
    )
    assert (
        node.query(
            "SELECT count() FROM default.hive_definer_view SETTINGS enable_table_namespaces = 1"
        ).strip()
        == "4"
    )

    node.query("DROP VIEW default.hive_definer_view")


HIVE_DEMO = (
    "hive('thrift://hivetest:9083', 'test', 'demo', "
    "'id Nullable(String), score Nullable(Int32), day Nullable(String)', 'day')"
)


def test_hive_table_function_with_join(started_cluster):
    # A query with a JOIN runs the table function with a temporary copy of the query context.
    node = started_cluster.instances["h0_0_0"]
    node.query("DROP TABLE IF EXISTS default.hive_join")
    node.query(
        "CREATE TABLE default.hive_join (id String, name String) ENGINE = MergeTree ORDER BY id"
    )
    node.query("INSERT INTO default.hive_join VALUES ('a', 'first'), ('c', 'third')")

    assert query_with_retry(node, f"SELECT count() FROM {HIVE_DEMO}").strip() == "4"

    assert (
        node.query(
            f"SELECT h.id, h.score, t.name FROM (SELECT * FROM {HIVE_DEMO}) AS h "
            "INNER JOIN default.hive_join AS t ON h.id = t.id ORDER BY h.id"
        )
        == "a\t1\tfirst\nc\t3\tthird\n"
    )
    # The filter on the partition column also reads the settings of the query.
    assert (
        node.query(
            f"WITH h AS (SELECT * FROM {HIVE_DEMO}) SELECT h.id, h.score, t.name FROM h "
            "INNER JOIN default.hive_join AS t ON h.id = t.id WHERE h.day = '2021-11-05'"
        )
        == "c\t3\tthird\n"
    )

    node.query("DROP TABLE default.hive_join")


def test_hive_table_function_uses_query_format_settings(started_cluster):
    # The partition value `2021-11-01` is a valid `Bool` only with the setting of the query.
    node = started_cluster.instances["h0_0_0"]
    demo_orc = (
        "hive('thrift://hivetest:9083', 'test', 'demo_orc', "
        "'id Nullable(String), score Nullable(Int32), day Bool', 'day')"
    )

    assert query_with_retry(node, f"SELECT count() FROM {HIVE_DEMO}").strip() == "4"

    assert "CANNOT_PARSE_BOOL" in node.query_and_get_error(f"SELECT count() FROM {demo_orc}")
    assert (
        node.query(
            f"SELECT count() FROM {demo_orc} WHERE day SETTINGS bool_true_representation = '2021-11-01'"
        ).strip()
        == "4"
    )


def test_hive_persistent_table_ignores_query_format_settings(started_cluster):
    # These settings parse the partition value `true` as `false`.
    swap_bool = " SETTINGS bool_true_representation = 'yes', bool_false_representation = 'true'"
    columns = "id Nullable(String), score Nullable(Int32), flag Bool"
    demo_flag = f"hive('thrift://hivetest:9083', 'test', 'demo_flag', '{columns}', 'flag')"
    node = started_cluster.instances["h0_0_0"]

    assert query_with_retry(node, f"SELECT count() FROM {demo_flag}").strip() == "1"

    for definition in (
        f"({columns}) ENGINE = Hive('thrift://hivetest:9083', 'test', 'demo_flag') PARTITION BY(flag)",
        f"AS {demo_flag}",
    ):
        node.query("DROP TABLE IF EXISTS default.hive_flag")
        node.query(f"CREATE TABLE default.hive_flag {definition}")
        for settings in ("", swap_bool):
            assert (
                node.query(f"SELECT id, toUInt8(flag) FROM default.hive_flag WHERE flag{settings}")
                == "a\t1\n"
            )

    # The server loads the table with a temporary context.
    node.restart_clickhouse()
    assert node.query(f"SELECT id, toUInt8(flag) FROM default.hive_flag{swap_bool}") == "a\t1\n"

    # The table function reads the same partition with the settings of the query.
    assert node.query(f"SELECT id, toUInt8(flag) FROM {demo_flag}{swap_bool}") == "a\t0\n"

    node.query("DROP TABLE default.hive_flag")


def test_hive_table_function_in_view_if_permitted(started_cluster):
    # The user cannot read the table, which is empty, so the rows come from Hive.
    node = started_cluster.instances["h0_0_0"]
    node.query("DROP USER IF EXISTS hive_reader")
    node.query("DROP TABLE IF EXISTS default.hive_denied")
    node.query(
        """
        CREATE TABLE default.hive_denied (id Nullable(String), score Nullable(Int32), day Nullable(String))
        ENGINE = MergeTree ORDER BY tuple()
        """
    )
    node.query("CREATE USER hive_reader")
    node.query("GRANT READ ON HIVE TO hive_reader")
    node.query("GRANT CREATE TEMPORARY TABLE ON *.* TO hive_reader")

    assert query_with_retry(node, f"SELECT count() FROM {HIVE_DEMO}").strip() == "4"

    assert (
        node.query(
            "SELECT id, score FROM viewIfPermitted("
            f"SELECT id, score, day FROM default.hive_denied ELSE {HIVE_DEMO}) ORDER BY id",
            user="hive_reader",
        )
        == "a\t1\nb\t2\nc\t3\nd\t4\n"
    )

    node.query("DROP USER hive_reader")
    node.query("DROP TABLE default.hive_denied")
