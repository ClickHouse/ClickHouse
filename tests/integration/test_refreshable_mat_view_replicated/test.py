import logging
import time
from datetime import datetime
from typing import Optional

import pytest
from jinja2 import Environment, Template

import helpers.client
from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager
from helpers.test_tools import wait_condition

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node1_1",
    main_configs=["configs/remote_servers.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": 1, "replica": 1},
)
node2 = cluster.add_instance(
    "node1_2",
    main_configs=["configs/remote_servers.xml"],
    user_configs=["configs/settings.xml"],
    with_zookeeper=True,
    stay_alive=True,
    keeper_required_feature_flags=["multi_read", "create_if_not_exists"],
    macros={"shard": 1, "replica": 2},
)

nodes = [node, node2]


@pytest.fixture
def retry_database(request, module_setup_tables):
    database = request.node.name
    node.query(
        f"CREATE DATABASE {database} ON CLUSTER default "
        f"ENGINE = Replicated('/test_refreshable_mat_view/{database}', '{{shard}}', '{{replica}}')"
    )
    try:
        node.query(
            f"CREATE TABLE {database}.fail (x UInt8) "
            "ENGINE = ReplicatedMergeTree ORDER BY x"
        )
        node.query(f"INSERT INTO {database}.fail VALUES (1)")
        node2.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
        node2.query(f"SYSTEM SYNC REPLICA {database}.fail")
        yield database
    finally:
        node.query(f"DROP DATABASE {database} ON CLUSTER default SYNC")


def create_retry_view(database, view, refresh, fail=False):
    query = (
        f"SELECT count() + throwIf(count() > 0, 'boom') AS x FROM {database}.fail"
        if fail
        else "SELECT toUInt64(1) AS x"
    )
    node.query(
        f"CREATE MATERIALIZED VIEW {database}.{view} REFRESH {refresh} "
        "SETTINGS all_replicas = 0, refresh_retries = 0, refresh_retry_max_backoff_ms = 60000 "
        f"APPEND (x UInt64) ENGINE = ReplicatedMergeTree ORDER BY x EMPTY AS {query} "
        "SETTINGS insert_deduplicate = 0"
    )
    node2.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
    for replica in nodes:
        replica.query(
            f"SYSTEM STOP VIEW {database}.{view}; "
            f"SYSTEM TEST VIEW {database}.{view} SET FAKE TIME '2050-01-01 00:00:10'"
        )


def wait_retry_state(replica, database, view, predicate):
    result = replica.query_with_retry(
        f"SELECT count() = 1 AND countIf({predicate}) = 1 FROM system.view_refreshes "
        f"WHERE database = '{database}' AND view = '{view}'",
        check_callback=lambda result: result == "1\n",
        retry_count=100,
        sleep_time=0.1,
    )
    assert result == "1\n"
    return result


def test_cycle_retry_shared_inputs_after_restart(retry_database):
    database = retry_database
    create_retry_view(database, "a", f"EVERY 1 HOUR DEPENDS ON {database}.b")
    create_retry_view(database, "ext", "EVERY 1 HOUR")
    create_retry_view(database, "b", f"DEPENDS ON {database}.a, {database}.ext", fail=True)
    node.query(f"SYSTEM START VIEW {database}.a; SYSTEM START VIEW {database}.ext")
    # Two completions at the frozen second produce distinct nanosecond dependency timestamps.
    # The second one is newer than the shared, second-rounded attempt time, but is not new input.
    for _ in range(2):
        node.query(f"SYSTEM REFRESH VIEW {database}.a; SYSTEM WAIT VIEW {database}.a")
    node.query(f"SYSTEM REFRESH VIEW {database}.ext; SYSTEM WAIT VIEW {database}.ext")
    node.query(f"SYSTEM START VIEW {database}.b")
    wait_retry_state(node, database, "b", "exception != ''")
    scheduled = (
        "exception != '' AND status = 'Scheduled' "
        "AND next_refresh_time >= last_refresh_time + INTERVAL 61 SECOND"
    )
    wait_retry_state(node, database, "b", scheduled)
    node.query(f"SYSTEM STOP VIEW {database}.b")
    node2.query(f"SYSTEM START VIEW {database}.b")
    wait_retry_state(node2, database, "b", scheduled)

    node2.restart_clickhouse()
    node2.query(
        f"SYSTEM TEST VIEW {database}.b SET FAKE TIME '2050-01-01 00:00:10'"
    )
    wait_retry_state(node2, database, "b", scheduled)
    node.query(f"TRUNCATE TABLE {database}.fail")
    node2.query(f"SYSTEM SYNC REPLICA {database}.fail")
    node2.query(
        f"SYSTEM TEST VIEW {database}.ext SET FAKE TIME '2050-01-01 00:00:10'; "
        f"SYSTEM REFRESH VIEW {database}.ext; SYSTEM WAIT VIEW {database}.ext"
    )
    # A genuinely newer EVERY dependency must bypass the shared backoff, on the other replica.
    # The clock is still at second 10, well before the retry deadline at second 71.
    wait_retry_state(node2, database, "b", "last_success_time IS NOT NULL")
    assert node2.query_with_retry(
        f"SELECT count() FROM {database}.b",
        check_callback=lambda result: result == "1\n",
        retry_count=100,
        sleep_time=0.1,
    ) == "1\n"


def test_cycle_retry_with_detached_transitive_dependency(retry_database):
    database = retry_database
    create_retry_view(database, "a", f"EVERY 1 SECOND DEPENDS ON {database}.c")
    create_retry_view(database, "b", f"DEPENDS ON {database}.a", fail=True)
    create_retry_view(database, "c", f"DEPENDS ON {database}.b")
    node.query(f"DETACH TABLE {database}.c PERMANENTLY")
    node.query(
        f"SYSTEM START VIEW {database}.a; "
        f"SYSTEM REFRESH VIEW {database}.a; SYSTEM WAIT VIEW {database}.a; "
        f"SYSTEM START VIEW {database}.b"
    )
    wait_retry_state(node, database, "b", "exception != ''")
    wait_retry_state(
        node,
        database,
        "b",
        "exception != '' AND status = 'Scheduled' "
        "AND next_refresh_time >= last_refresh_time + INTERVAL 61 SECOND",
    )
    node.query(
        f"ATTACH TABLE {database}.c; "
        f"SYSTEM TEST VIEW {database}.c SET FAKE TIME '2050-01-01 00:01:11'; "
        f"TRUNCATE TABLE {database}.fail"
    )
    node2.query(f"SYSTEM SYNC REPLICA {database}.fail")
    node.query(
        f"SYSTEM TEST VIEW {database}.a SET FAKE TIME '2050-01-01 00:01:11'; "
        f"SYSTEM TEST VIEW {database}.b SET FAKE TIME '2050-01-01 00:01:11'"
    )
    # No manual refresh after reattachment: the retained input must restart the whole cycle.
    wait_retry_state(node, database, "c", "last_success_time IS NOT NULL")
    assert node.query_with_retry(
        f"SELECT count() >= 2 FROM {database}.a",
        check_callback=lambda result: result == "1\n",
        retry_count=100,
        sleep_time=0.1,
    ) == "1\n"


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


"""
### TESTS
+1. Append mode
2. Restart node and wait for restore
+3. Simple functional testing: all values in refresh result correct (two and more rmv)
+4. Combinations of intervals
+5. Two (and more) rmv from single to single [APPEND]
+6. ALTER rmv ALTER TABLE [db.]name MODIFY REFRESH EVERY|AFTER ... [RANDOMIZE FOR ...] [DEPENDS ON ...] [SETTINGS ...]
+7. RMV without tgt table (automatic table) (check APPEND)

+8 DROP rmv
+9 CREATE - DROP - CREATE - ALTER
11. Long queries over refresh time (check settings)
13. incorrect intervals (interval 1 sec, offset 1 minute)
    - OFFSET less than the period. 'EVERY 1 MONTH OFFSET 5 WEEK'
    - cases below
+14. ALTER on cluster

15. write to distributed with / without APPEND
17. Not existent TO table (ON CLUSTER)
18. Not existent FROM table (ON CLUSTER)
19. Not existent BOTH tables (ON CLUSTER)
+20. retry failed
21. overflow with wait test
22. ON CLUSTER

+SYSTEM STOP|START|REFRESH|CANCEL VIEW
+SYSTEM WAIT VIEW [db.]name

"""


def j2_template(
    string: str,
    globals: Optional[dict] = None,
    filters: Optional[dict] = None,
    tests: Optional[dict] = None,
) -> Template:
    def uppercase(value: str):
        return value.upper()

    def lowercase(value: str):
        return value.lower()

    def format_settings(items: dict):
        return ", ".join([f"{k}={v}" for k, v in items.items()])

    # Create a custom environment and add the functions
    env = Environment(
        trim_blocks=False, lstrip_blocks=True, keep_trailing_newline=False
    )
    env.globals["uppercase"] = uppercase
    env.globals["lowercase"] = lowercase
    env.filters["format_settings"] = format_settings

    if filters:
        env.filters.update(filters)
    if globals:
        env.globals.update(globals)
    if tests:
        env.tests.update(tests)

    return env.from_string(string)


def assert_same_values(lst: list):
    if not isinstance(lst, list):
        lst = list(lst)
    assert all(x == lst[0] for x in lst)


RMV_TEMPLATE = """{{ refresh_interval }}
{% if depends_on %}DEPENDS ON {{ depends_on|join(', ') }}{% endif %}
{% if settings %}SETTINGS {{ settings|format_settings }}{% endif %}
{% if with_append %}APPEND{% endif %}
{% if to_clause %}TO {{ to_clause }}{% endif %}
{% if table_clause %}{{ table_clause }}{% endif %}
{% if empty %}EMPTY{% endif %}
{% if select_query %} AS {{ select_query }}{% endif %}
"""

CREATE_RMV = j2_template(
    """CREATE MATERIALIZED VIEW
{% if if_not_exists %}IF NOT EXISTS{% endif %}
{% if db %}{{db}}.{% endif %}{{ table_name }}
{% if on_cluster %}ON CLUSTER {{ on_cluster }}{% endif %}
REFRESH
"""
    + RMV_TEMPLATE
)

ALTER_RMV = j2_template(
    """ALTER TABLE
{% if db %}{{db}}.{% endif %}{{ table_name }}
{% if on_cluster %}ON CLUSTER {{ on_cluster }}{% endif %}
MODIFY REFRESH
"""
    + RMV_TEMPLATE
)


@pytest.fixture(scope="module", autouse=True)
def module_setup_tables(started_cluster):

    # default is Atomic by default
    node.query("DROP DATABASE IF EXISTS default ON CLUSTER default SYNC")
    node.query(
        "CREATE DATABASE default ON CLUSTER default ENGINE=Replicated('/clickhouse/default/','{shard}','{replica}')"
    )

    assert (
        node.query(
            "SELECT engine FROM clusterAllReplicas(default, system.databases) where name='default'"
        )
        == "Replicated\nReplicated\n"
    )

    node.query("DROP DATABASE IF EXISTS test_db ON CLUSTER default SYNC")
    node.query(
        "CREATE DATABASE test_db ON CLUSTER default ENGINE=Replicated('/clickhouse/test_db/','{shard}','{replica}')"
    )

    assert (
        node.query(
            "SELECT engine FROM clusterAllReplicas(default, system.databases) where name='test_db'"
        )
        == "Replicated\nReplicated\n"
    )

    node.query("DROP TABLE IF EXISTS test_rmv ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS test_db.test_rmv")
    node.query("DROP TABLE IF EXISTS src1 ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS src2 ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS tgt1 ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS tgt2 ON CLUSTER default")

    node.query(
        "CREATE TABLE src1 ON CLUSTER default (a DateTime, b UInt64) ENGINE = ReplicatedMergeTree() ORDER BY tuple()"
    )
    node.query(
        "CREATE TABLE src2 ON CLUSTER default (a DateTime, b UInt64) ENGINE = ReplicatedMergeTree() ORDER BY tuple()"
    )
    node.query(
        "CREATE TABLE tgt1 ON CLUSTER default (a DateTime, b UInt64) ENGINE = ReplicatedMergeTree() ORDER BY tuple()"
    )
    node.query(
        "CREATE TABLE tgt2 ON CLUSTER default (a DateTime, b UInt64) ENGINE = ReplicatedMergeTree() ORDER BY tuple()"
    )
    node.query(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS dummy_rmv ON CLUSTER default "
        "REFRESH EVERY 10 HOUR ENGINE = ReplicatedMergeTree() ORDER BY tuple() EMPTY AS select number as x from numbers(1)"
    )


@pytest.fixture(scope="function")
def fn_setup_tables():
    node.query("DROP TABLE IF EXISTS test_rmv ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS test_db.test_rmv")
    node.query("DROP TABLE IF EXISTS src1 ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS tgt1 ON CLUSTER default")

    node.query(
        "CREATE TABLE tgt1 ON CLUSTER default (a DateTime, b UInt64) "
        "ENGINE = ReplicatedMergeTree ORDER BY tuple()"
    )

    node.query(
        "CREATE TABLE src1 ON CLUSTER default (a DateTime, b UInt64) "
        "ENGINE = ReplicatedMergeTree ORDER BY tuple()"
    )
    node.query("INSERT INTO src1 VALUES ('2020-01-01', 1), ('2020-01-02', 2)")

    yield

    node.query("DROP TABLE IF EXISTS test_rmv ON CLUSTER default")
    node.query("DROP TABLE IF EXISTS test_db.test_rmv")


def opposite_minutes():
    return (60 - datetime.now().minute) % 60


@pytest.mark.parametrize(
    "select_query",
    [
        "SELECT now() as a, number as b FROM numbers(2) SETTINGS insert_deduplicate=0",
        "SELECT now() as a, b as b FROM src1 SETTINGS insert_deduplicate=0",
    ],
)
@pytest.mark.parametrize(
    "with_append",
    [True, False],
)
@pytest.mark.parametrize(
    "empty",
    [True, False],
)
def test_append(
    module_setup_tables,
    fn_setup_tables,
    select_query,
    with_append,
    empty,
):
    create_sql = CREATE_RMV.render(
        table_name="test_rmv",
        refresh_interval=f"EVERY 1 HOUR OFFSET {opposite_minutes()} MINUTE",
        to_clause="tgt1",
        select_query=select_query,
        with_append=with_append,
        on_cluster="default",
        empty=empty,
    )
    node.query(create_sql)
    rmv = get_rmv_info(node, "test_rmv", wait_status="Scheduled")
    assert rmv["exception"] is None

    records = node.query("SELECT count() FROM test_rmv")

    if empty:
        assert records == "0\n"
    else:
        assert records == "2\n"

    node.query(f"SYSTEM TEST VIEW test_rmv SET FAKE TIME '{rmv['next_refresh_time']}'")

    rmv2 = get_rmv_info(node, "test_rmv", wait_status="Scheduled")

    assert rmv2["exception"] is None

    expect = "2\n"
    if with_append and not empty:
        expect = "4\n"

    records = node.query_with_retry(
        "SELECT count() FROM test_rmv", check_callback=lambda x: x == expect
    )
    assert records == expect


@pytest.mark.parametrize("with_append", [True, False])
@pytest.mark.parametrize("depends_on", [None, ["default.dummy_rmv"]])
@pytest.mark.parametrize("empty", [True, False])
@pytest.mark.parametrize("database_name", ["test_db"])
@pytest.mark.parametrize(
    "settings",
    [
        {},
        {
            "refresh_retries": "10",
            "refresh_retry_initial_backoff_ms": "10",
            "refresh_retry_max_backoff_ms": "20",
        },
    ],
)
def test_alters(
    module_setup_tables,
    fn_setup_tables,
    with_append,
    depends_on,
    empty,
    database_name,
    settings,
):
    """
    Check correctness of functional states of RMV after CREATE, DROP, ALTER, trigger of RMV, ...
    """
    schedule_offset = opposite_minutes()
    create_sql = CREATE_RMV.render(
        table_name="test_rmv",
        if_not_exists=False,
        db="test_db",
        refresh_interval=f"EVERY 1 HOUR OFFSET {schedule_offset} MINUTE",
        depends_on=depends_on,
        to_clause="tgt1",
        select_query="SELECT * FROM src1",
        with_append=with_append,
        settings=settings,
    )
    node.query(create_sql)

    # Check same RMV is created on whole cluster
    def compare_DDL_on_all_nodes():
        show_create_all_nodes = cluster.query_all_nodes("SHOW CREATE test_rmv")
        assert_same_values(show_create_all_nodes.values())

    compare_DDL_on_all_nodes()

    node.query("DROP TABLE test_db.test_rmv")
    node.query(create_sql)
    compare_DDL_on_all_nodes()

    show_create = node.query("SHOW CREATE test_db.test_rmv")

    alter_sql = ALTER_RMV.render(
        table_name="test_rmv",
        if_not_exists=False,
        db="test_db",
        refresh_interval=f"EVERY 1 HOUR OFFSET {schedule_offset} MINUTE",
        depends_on=depends_on,
        with_append=with_append,
        settings=settings,
    )

    node.query(alter_sql)
    show_create_after_alter = node.query("SHOW CREATE test_db.test_rmv")
    assert show_create == show_create_after_alter
    compare_DDL_on_all_nodes()


def get_rmv_info(
    node,
    table,
    condition=None,
    max_attempts=50,
    delay=0.3,
    wait_status=None,
):
    def inner():
        rmv_info = node.query_with_retry(
            f"SELECT * FROM system.view_refreshes WHERE view='{table}'",
            check_callback=(
                (lambda r: r.iloc[0]["status"] == wait_status)
                if wait_status
                else (lambda r: r.iloc[0]["status"] != "Scheduling")
            ),
            parse=True,
        ).to_dict("records")[0]

        rmv_info["next_refresh_time"] = parse_ch_datetime(rmv_info["next_refresh_time"])
        rmv_info["last_success_time"] = parse_ch_datetime(rmv_info["last_success_time"])
        rmv_info["last_refresh_time"] = parse_ch_datetime(rmv_info["last_refresh_time"])
        logging.info(rmv_info)
        return rmv_info

    if condition:
        res = wait_condition(inner, condition, max_attempts=max_attempts, delay=delay)
        return res

    res = inner()
    return res


def parse_ch_datetime(date_str):
    if date_str is None:
        return None
    return datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S")


def expect_rows(rows, table="test_rmv"):
    inserted_data = node.query_with_retry(
        f"SELECT * FROM {table}",
        parse=True,
        check_callback=lambda x: len(x) == rows,
        retry_count=100,
    )
    assert len(inserted_data) == rows


def test_long_query_cancel(fn_setup_tables):
    if node.is_built_with_sanitizer():
        pytest.skip("Disabled for sanitizers")

    # A refresh takes 5 seconds, so with this period the view stays `Scheduled` for at least 10 seconds
    # after a cancelled refresh, which is what the checks below rely on. With a period of 5 seconds
    # the next refresh started in less than 2 seconds, and the view was running almost all the time.
    create_sql = CREATE_RMV.render(
        table_name="test_rmv",
        refresh_interval="EVERY 15 SECONDS",
        to_clause="tgt1",
        select_query="SELECT now() a, sleep(1) b from numbers(5) settings max_block_size=1",
        with_append=False,
        empty=True,
        settings={"refresh_retries": "0"},
    )
    node.query(create_sql)

    done = False
    start = time.time()
    while not done:
        for n in nodes:
            n.query("SYSTEM CANCEL VIEW test_rmv")
            if get_rmv_info(node2, "test_rmv")["exception"] == "cancelled":
                done = True

        time.sleep(0.1)
        # The view is created with `EMPTY`, so the first refresh starts up to 15 seconds later.
        if time.time() - start > 60:
            raise AssertionError("Can't cancel query")

    rmv = get_rmv_info(node, "test_rmv", wait_status="Scheduled")
    assert rmv["status"] == "Scheduled"
    assert rmv["exception"] == "cancelled"
    assert rmv["last_success_time"] is None

    assert node.query("SELECT count() FROM tgt1") == "0\n"

    # The next refresh is not cancelled. Either replica may run it, so wait for its result
    # instead of the `Running` status of this replica.
    get_rmv_info(
        node,
        "test_rmv",
        delay=0.1,
        max_attempts=600,
        condition=lambda x: x["last_success_time"] is not None,
    )
    node.query("SYSTEM SYNC DATABASE REPLICA default")
    node.query("SYSTEM SYNC REPLICA tgt1")

    assert node.query("SELECT count() FROM tgt1") == "5\n"


@pytest.fixture(scope="function")
def fn3_setup_tables():
    node.query("DROP TABLE IF EXISTS test_rmv ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS test_db.test_rmv")
    node.query("DROP TABLE IF EXISTS tgt1 ON CLUSTER default SYNC")

    node.query(
        "CREATE TABLE tgt1 ON CLUSTER default (a DateTime) ENGINE = ReplicatedMergeTree ORDER BY tuple()"
    )

    yield

    # A leaked test_rmv keeps retrying every 2 seconds, and each failed attempt creates and drops
    # a temp table, so later tests cannot enqueue their own DDL (Code 529). Stop the refresher on
    # both replicas before the DROP, which is itself replicated DDL. SYSTEM STOP VIEW is a local
    # no-op when the view does not exist, so it needs no guard.
    for n in nodes:
        n.query("SYSTEM STOP VIEW test_rmv")
    node.query("DROP TABLE IF EXISTS test_rmv ON CLUSTER default SYNC")


def test_query_fail(fn3_setup_tables):
    if node.is_built_with_sanitizer():
        pytest.skip("Disabled for sanitizers")

    create_sql = CREATE_RMV.render(
        table_name="test_rmv",
        refresh_interval="EVERY 1 HOUR",
        to_clause="tgt1",
        # Argument at index 1 for function throwIf must be constant
        select_query="SELECT throwIf(1, toString(rand())) a",
        with_append=False,
        on_cluster="default",
        empty=True,
        settings={
            "refresh_retries": "10",
        },
    )
    with pytest.raises(helpers.client.QueryRuntimeException) as exc:
        node.query(create_sql)
        assert "Argument at index 1 for function throwIf must be constant" in str(
            exc.value
        )
    assert (
        node.query("SELECT count() FROM system.view_refreshes WHERE view='test_rmv'")
        == "0\n"
    )
    assert (
        node.query("SELECT count() FROM system.tables WHERE name='test_rmv'") == "0\n"
    )


def test_query_retry(fn3_setup_tables):
    if node.is_built_with_sanitizer():
        pytest.skip("Disabled for sanitizers")

    create_sql = CREATE_RMV.render(
        table_name="test_rmv",
        refresh_interval="EVERY 2 SECOND",
        to_clause="tgt1",
        select_query="SELECT throwIf(1, '111') a",
        with_append=False,
        on_cluster="default",
        empty=True,
        settings={
            "refresh_retries": "10",
            "refresh_retry_initial_backoff_ms": "1",
            "refresh_retry_max_backoff_ms": "1",
        },
    )
    node.query(create_sql)
    rmv = get_rmv_info(
        node,
        "test_rmv",
        delay=0.1,
        max_attempts=1000,
        condition=lambda x: x["retry"] == 11,
    )
    assert rmv["retry"] == 11
    assert "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" in rmv["exception"]


def _drop_circular_objects():
    # Quiesce the refresh cycle before touching the schema. While the cycle runs, every
    # non-APPEND refresh of current_batch_v enqueues replicated-DDL entries into the
    # Replicated database's log (create + exchange + drop of the swap table), and under CI
    # load a replica can fall more than max_replication_lag_to_enqueue entries behind, after
    # which any DDL on it fails with "Cannot enqueue query on this replica, because it has
    # replication lag of N queries" (NOT_A_LEADER).
    #
    # The stop must survive a lagging replica catching up. SYSTEM STOP VIEW only installs a
    # local action lock on a replica where the view is already attached, so a replica that has
    # not replayed the CREATE yet would attach the view during the SYNC below and start
    # refreshing unpaused. SYSTEM STOP REPLICATED VIEW instead writes a persistent "paused"
    # znode into the view's Keeper coordination state, which every replica checks before
    # scheduling a refresh - including a replica that only attaches the view afterwards. All
    # three views are coordinated (Replicated database, no all_replicas setting), so issuing
    # it from any one replica that has the view attached pauses the whole cycle. The views may
    # not exist yet (the first call precedes creation) or may not be attached on a given
    # replica yet, hence the fallback to the other replica. Only that absence error is
    # tolerated - SYSTEM STOP REPLICATED VIEW on a replica whose RefreshSet has no such view
    # throws BAD_ARGUMENTS "Refreshable view ... doesn't exist" (there is no table lookup
    # before the RefreshSet lookup, so no UNKNOWN_TABLE). Any other failure to pause a live
    # view would leak the running cycle into the rest of the module, so it is re-raised
    # instead of letting cleanup continue and mask the root cause behind later DDL failures.
    for v in ("current_batch_v", "batch_log_v", "stats_v"):
        unexpected_error = None
        for n in nodes:
            try:
                n.query(f"SYSTEM STOP REPLICATED VIEW {v}")
                unexpected_error = None
                break
            except helpers.client.QueryRuntimeException as e:
                # 36 = BAD_ARGUMENTS, thrown by InterpreterSystemQuery::getRefreshTasks
                if e.returncode == 36 and "doesn't exist" in str(e):
                    continue
                unexpected_error = e
        if unexpected_error is not None:
            raise unexpected_error
    for n in nodes:
        n.query("SYSTEM SYNC DATABASE REPLICA default")

    node.query("DROP TABLE IF EXISTS current_batch_v ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS batch_log_v ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS stats_v ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS current_batch ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS batch_log ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS stats ON CLUSTER default SYNC")


def _wait_batch_log_max_t(at_least, timeout=120):
    """Wait until batch_log's frontier max(max_t) reaches `at_least`, polling either node.

    Progress is measured by the frontier rather than the row count because the dependency
    cycle can occasionally append a wave twice (see test_circular_dependencies_survive_restart);
    a duplicate append grows the row count without advancing the cycle.
    """
    deadline = time.time() + timeout
    last = 0
    while time.time() < deadline:
        for n in nodes:
            try:
                frontier = int(n.query("SELECT max(max_t) FROM batch_log").strip())
            except Exception:
                frontier = 0
            if frontier >= at_least:
                return frontier
            last = max(last, frontier)
        time.sleep(0.5)
    raise AssertionError(
        f"batch_log max_t did not reach {at_least} within {timeout}s; last seen {last}"
    )


def test_circular_dependencies_survive_restart(module_setup_tables):
    """3-view circular refresh chain (current_batch → batch_log, stats → current_batch).

    The cycle must:
      * keep going by itself once kicked (no further SYSTEM REFRESH VIEW required), and
      * survive a full cluster restart (in Replicated DB the dependency state is in Keeper, so
        the cycle resumes without a manual kick after restart).
    """
    _drop_circular_objects()

    node.query(
        "CREATE TABLE current_batch ON CLUSTER default (t UInt64, v Int64) "
        "ENGINE = ReplicatedMergeTree ORDER BY t"
    )
    node.query(
        "CREATE TABLE batch_log ON CLUSTER default (max_t UInt64, n Int64) "
        "ENGINE = ReplicatedMergeTree ORDER BY max_t"
    )
    node.query(
        "CREATE TABLE stats ON CLUSTER default (h UInt64, n UInt64) "
        "ENGINE = ReplicatedSummingMergeTree ORDER BY h"
    )

    # Reader: REFRESH AFTER 1 SECOND DEPENDS ON loggers.
    node.query(
        "CREATE MATERIALIZED VIEW current_batch_v "
        "REFRESH AFTER 1 SECOND DEPENDS ON batch_log_v, stats_v TO current_batch AS "
        "SELECT number AS t, number * 10 AS v FROM system.numbers "
        "WHERE number > (SELECT max(max_t) FROM batch_log) LIMIT 5"
    )
    node.query(
        "CREATE MATERIALIZED VIEW batch_log_v "
        "REFRESH DEPENDS ON current_batch_v APPEND TO batch_log AS "
        "SELECT max(t) AS max_t, count() AS n FROM current_batch"
    )
    node.query(
        "CREATE MATERIALIZED VIEW stats_v "
        "REFRESH DEPENDS ON current_batch_v APPEND TO stats AS "
        "SELECT cityHash64(v) % 8 AS h, count() AS n FROM current_batch GROUP BY h"
    )

    # From here on the cycle is live and keeps enqueueing replicated-DDL entries on every wave,
    # so the cleanup must run even when an assertion fails — a leaked cycle starves the DDL
    # queue and makes every later test in the module fail with "Cannot enqueue query on this
    # replica" (NOT_A_LEADER).
    try:
        # Kick the cycle once. Subsequent waves must run without further intervention. Each wave
        # advances the frontier max(max_t) by exactly 5 (every refresh reads 5 fresh numbers), so 3
        # self-sustained waves means the frontier reaches at least 15.
        node.query("SYSTEM REFRESH VIEW current_batch_v")

        pre_max = _wait_batch_log_max_t(15)
        assert pre_max >= 15

        # Full cluster restart. With Replicated DB, dependency state is persisted in Keeper, so the
        # cycle should resume on its own and push the frontier further without another manual kick.
        for n in nodes:
            n.restart_clickhouse()

        post_max = _wait_batch_log_max_t(pre_max + 15)
        assert post_max >= pre_max + 15

        # Sanity-check the wave invariants. The cycle can occasionally re-run a wave (e.g. an extra
        # refresh right after restart re-reads current_batch before it advances), and since the loggers
        # are APPEND views such a re-run produces a duplicate row. So max_t is not required to be
        # unique. What must hold: max_t never goes backwards, the distinct waves are exactly the gapless
        # progression 5, 10, 15, ... (no skipped or spurious wave), and every wave has a positive count.
        #
        # post_max may have been observed on either replica by _wait_batch_log_max_t, but the invariants
        # below are read from node1. batch_log is a ReplicatedMergeTree, so node1 may not have fetched
        # the latest part yet; sync it first so it has caught up to at least post_max. Otherwise the
        # distinct[-1] >= post_max check could spuriously fail under replication lag.
        node.query("SYSTEM SYNC REPLICA batch_log")
        rows = node.query(
            "SELECT max_t, n FROM batch_log ORDER BY max_t FORMAT TabSeparated"
        ).strip().split("\n")
        parsed = [tuple(int(x) for x in row.split("\t")) for row in rows]
        max_ts = [mt for mt, _ in parsed]
        assert max_ts == sorted(max_ts), f"max_t went backwards: {parsed}"
        distinct = sorted(set(max_ts))
        assert distinct == list(
            range(5, distinct[-1] + 1, 5)
        ), f"distinct waves are not the gapless 5, 10, 15, ... progression: {parsed}"
        assert distinct[-1] >= post_max, f"frontier regressed below {post_max}: {parsed}"
        assert all(n > 0 for _, n in parsed), f"some waves had n<=0: {parsed}"
    finally:
        _drop_circular_objects()


def _drop_sync_objects():
    node.query("DROP TABLE IF EXISTS child_v ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS parent_v ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS sync_src ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS parent_tbl ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS child_tbl ON CLUSTER default SYNC")


@pytest.mark.parametrize("with_append_parent", [True, False])
def test_dependent_sees_latest_data_other_replica(module_setup_tables, with_append_parent):
    """When the dependent runs on a different replica from the dependency's last refresh, it
    must still see the dependency's latest data via syncForDependentRefresh.

    Setup: parent refresh writes data, child depends on parent and reads it. We force parent
    to refresh on node1 only, then PAUSE the child on node1 so the child can only refresh on
    node2 — which is the replica that did NOT run parent. The child must see the parent data.
    Covered for both APPEND parent (sync via SYNC REPLICA) and non-APPEND parent (sync via
    waiting for the new inner-table UUID).
    """
    _drop_sync_objects()

    node.query(
        "CREATE TABLE sync_src ON CLUSTER default (v Int64) "
        "ENGINE = ReplicatedMergeTree ORDER BY v"
    )
    node.query(
        "CREATE TABLE child_tbl ON CLUSTER default (max_v Int64) "
        "ENGINE = ReplicatedMergeTree ORDER BY max_v"
    )

    if with_append_parent:
        # Parent is APPEND TO an explicit table; child reads that table.
        node.query(
            "CREATE TABLE parent_tbl ON CLUSTER default (v Int64) "
            "ENGINE = ReplicatedMergeTree ORDER BY v"
        )
        node.query(
            "CREATE MATERIALIZED VIEW parent_v "
            "REFRESH AFTER 1 YEAR APPEND TO parent_tbl EMPTY AS "
            "SELECT v FROM sync_src"
        )
        # syncForDependentRefresh in APPEND mode: SYNC REPLICA on parent_tbl before child refresh.
        child_select = "SELECT max(v) AS max_v FROM parent_tbl"
    else:
        # Parent is non-APPEND with its own atomically-swapped Replicated inner table.
        node.query(
            "CREATE MATERIALIZED VIEW parent_v "
            "REFRESH AFTER 1 YEAR ENGINE = ReplicatedMergeTree ORDER BY v EMPTY AS "
            "SELECT v FROM sync_src"
        )
        # syncForDependentRefresh in non-APPEND mode: wait for the new inner-table UUID to appear.
        child_select = "SELECT max(v) AS max_v FROM parent_v"

    node.query(
        "CREATE MATERIALIZED VIEW child_v "
        "REFRESH DEPENDS ON parent_v APPEND TO child_tbl EMPTY AS " + child_select
    )

    # Pin parent to node1 only, child to node2 only. Child on node1 must be PAUSED (not STOPPED)
    # so that subsequent SYSTEM START VIEW would resume it; STOP would also work for this test
    # but PAUSE exercises the same code path the test description targets.
    node.query("SYSTEM PAUSE VIEW child_v")

    # First wave: parent runs on node1, child runs on node2.
    node.query("INSERT INTO sync_src VALUES (1)")
    node.query("SYSTEM REFRESH VIEW parent_v")
    # Wait for parent on node1 to complete a refresh.
    get_rmv_info(
        node,
        "parent_v",
        delay=0.1,
        max_attempts=600,
        condition=lambda x: x["last_success_time"] is not None,
    )
    parent_replica1 = node.query(
        "SELECT last_refresh_replica FROM system.view_refreshes WHERE view='parent_v'"
    ).strip()
    assert parent_replica1 != "", "parent's last_refresh_replica should be populated"

    # Wait for child to refresh on node2 (the only replica where child is enabled).
    get_rmv_info(
        node2,
        "child_v",
        delay=0.1,
        max_attempts=600,
        condition=lambda x: x["last_success_time"] is not None,
    )
    child_replica1 = node2.query(
        "SELECT last_refresh_replica FROM system.view_refreshes WHERE view='child_v'"
    ).strip()
    assert (
        parent_replica1 != child_replica1
    ), f"parent and child should have run on different replicas, got {parent_replica1} for both"

    # Verify the child sees v=1 — propagated from node1 through syncForDependentRefresh on node2.
    seen_max = 0
    for _ in range(60):
        seen_max = int(node.query("SELECT max(max_v) FROM child_tbl").strip() or "0")
        if seen_max == 1:
            break
        time.sleep(0.5)
    assert seen_max == 1, f"child_tbl missed parent's v=1, max_v={seen_max}"

    # Second wave: insert v=2, wait for parent's next refresh on node1 and child's next on node2.
    parent_last_success_before = node.query(
        "SELECT last_success_time FROM system.view_refreshes WHERE view='parent_v'"
    ).strip()
    child_last_success_before = node2.query(
        "SELECT last_success_time FROM system.view_refreshes WHERE view='child_v'"
    ).strip()
    node.query("INSERT INTO sync_src VALUES (2)")
    time.sleep(1.5) # make sure the two refreshes get different %H:%M:%S timestamps
    node.query("SYSTEM REFRESH VIEW parent_v")

    get_rmv_info(
        node,
        "parent_v",
        delay=0.1,
        max_attempts=600,
        condition=lambda x: (
            x["last_success_time"] is not None
            and x["last_success_time"].strftime("%Y-%m-%d %H:%M:%S")
            != parent_last_success_before
        ),
    )
    get_rmv_info(
        node2,
        "child_v",
        delay=0.1,
        max_attempts=600,
        condition=lambda x: (
            x["last_success_time"] is not None
            and x["last_success_time"].strftime("%Y-%m-%d %H:%M:%S")
            != child_last_success_before
        ),
    )

    # Final check: child saw v=2 even though parent's refresh happened on node1 only.
    final_max = 0
    for _ in range(60):
        final_max = int(node.query("SELECT max(max_v) FROM child_tbl").strip() or "0")
        if final_max == 2:
            break
        time.sleep(0.5)
    assert final_max == 2, f"child_tbl missed parent's v=2, max_v={final_max}"

    # Cleanup. Restore both views first so DROP doesn't get tangled with PAUSE/STOP state.
    node.query("SYSTEM START VIEW child_v")
    node2.query("SYSTEM START VIEW parent_v")
    _drop_sync_objects()


def coordination_path(node, database, table):
    # `default_replica_path` is /clickhouse/tables/{uuid}/{shard}, and both replicas are in shard 1.
    uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{database}' AND name = '{table}'"
    ).strip()
    return f"/clickhouse/tables/{uuid}/1"


def requested_znode(zk, path, replica):
    # The persistent "requested-<replica>" znode: a `SYSTEM REFRESH VIEW` accepted on that replica and not started yet.
    zk.sync(path)
    return zk.exists(f"{path}/requested-{replica}")


def test_wait_view_covers_refresh_requested_on_another_replica(fn3_setup_tables):
    node.query(
        CREATE_RMV.render(
            table_name="test_rmv",
            refresh_interval="EVERY 1 YEAR",
            to_clause="tgt1",
            # 5 rows, one second each: every refresh takes ~5s and appends 5 rows.
            select_query="SELECT now() + sleepEachRow(1) a FROM numbers(5) SETTINGS max_block_size = 1, insert_deduplicate = 0",
            with_append=True,
            on_cluster="default",
            empty=True,
        )
    )

    # Requests queued behind a running refresh, one per replica: each gets its own refresh, as on a single replica,
    # and the wait on the other replica must cover all three.
    node.query("SYSTEM REFRESH VIEW test_rmv")
    get_rmv_info(node, "test_rmv", condition=lambda x: x["status"] == "Running")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    node2.query("SYSTEM REFRESH VIEW test_rmv")
    node2.query("SYSTEM WAIT VIEW test_rmv", timeout=180)
    node.query("SYSTEM SYNC REPLICA tgt1")
    assert node.query("SELECT count() FROM tgt1").strip() == "15"

    # The same with the waiting replica stopped: the request is still owed on the requesting one.
    node2.query("SYSTEM STOP VIEW test_rmv")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    get_rmv_info(node, "test_rmv", condition=lambda x: x["status"] == "Running")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    node2.query("SYSTEM WAIT VIEW test_rmv", timeout=180)
    node.query("SYSTEM SYNC REPLICA tgt1")
    assert node.query("SELECT count() FROM tgt1").strip() == "25"
    node2.query("SYSTEM START VIEW test_rmv")

    # The wait reads the coordination state from Keeper first; a Keeper error there must fail it, not hang it.
    fp = "refresh_mv_fail_znodes_read"
    node2.query(f"SYSTEM ENABLE FAILPOINT {fp}")
    try:
        assert "KEEPER_EXCEPTION" in node2.query_and_get_error(
            "SYSTEM WAIT VIEW test_rmv"
        )
    finally:
        node2.query(f"SYSTEM DISABLE FAILPOINT {fp}")


def test_refresh_request_is_shared_and_durable(fn3_setup_tables):
    node.query(
        CREATE_RMV.render(
            table_name="test_rmv",
            refresh_interval="EVERY 1 YEAR",
            to_clause="tgt1",
            select_query="SELECT now() a FROM numbers(5) SETTINGS insert_deduplicate = 0",
            with_append=True,
            on_cluster="default",
            empty=True,
        )
    )
    zk = cluster.get_kazoo_client("zoo1")
    path = coordination_path(node, "default", "test_rmv")

    # Requested on a stopped replica, then on the other one too: that one runs its own request at once and the stopped
    # replica's after a Keeper session timeout, one refresh each. The stopped replica's wait covers both; starting it runs no third.
    node.query("SYSTEM STOP VIEW test_rmv")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    znode = requested_znode(zk, path, 1)
    assert znode is not None and znode.ephemeralOwner == 0
    assert zk.get(f"{path}/requested-1")[0] == b"1"
    node2.query("SYSTEM REFRESH VIEW test_rmv")
    wait_condition(
        lambda: node2.query("SELECT count() FROM tgt1").strip(),
        lambda x: x == "5",
        max_attempts=100,
    )
    assert requested_znode(zk, path, 1) is not None
    node.query("SYSTEM WAIT VIEW test_rmv", timeout=180)
    assert node2.query("SELECT count() FROM tgt1").strip() == "10"
    assert requested_znode(zk, path, 1) is None
    assert (
        node2.query(
            "SELECT last_refresh_replica FROM system.view_refreshes WHERE view = 'test_rmv'"
        ).strip()
        == "2"
    )
    node.query("SYSTEM START VIEW test_rmv")
    node.query("SYSTEM WAIT VIEW test_rmv", timeout=30)
    node.query("SYSTEM SYNC REPLICA tgt1")
    assert node.query("SELECT count() FROM tgt1").strip() == "10"

    # Stopped cluster-wide: no replica runs the request, so the wait returns. The request survives a restart
    # of the requesting replica and is run once the view is started again.
    node.query("SYSTEM STOP REPLICATED VIEW test_rmv")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    for n in nodes:
        n.query("SYSTEM WAIT VIEW test_rmv", timeout=30)
    node.restart_clickhouse()
    assert requested_znode(zk, path, 1) is not None
    node.query("SYSTEM START REPLICATED VIEW test_rmv")
    node2.query("SYSTEM WAIT VIEW test_rmv", timeout=180)
    # Either replica may have run it, and an APPEND wait does not cover the replication of the target.
    node.query("SYSTEM SYNC REPLICA tgt1")
    assert node.query("SELECT count() FROM tgt1").strip() == "15"
    assert requested_znode(zk, path, 1) is None

    # Dropped with a request pending: the coordination znode must go all the same.
    # The last replica to drop removes it, so wait until every replica has finished its drop, not only committed it.
    node.query("SYSTEM STOP REPLICATED VIEW test_rmv")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    node.query(
        "DROP TABLE test_rmv ON CLUSTER default SYNC",
        settings={"database_replicated_enforce_synchronous_settings": 1},
    )
    zk.sync(path)
    assert zk.exists(path) is None


def test_takeover_waits_for_recreated_request(fn3_setup_tables):
    node.query(
        CREATE_RMV.render(
            table_name="test_rmv",
            refresh_interval="EVERY 1 YEAR",
            to_clause="tgt1",
            # ~20 s per refresh: longer than the Keeper session timeout (15 s) a takeover waits for.
            select_query="SELECT now() + sleepEachRow(1) a FROM numbers(20) SETTINGS max_block_size = 1, insert_deduplicate = 0",
            with_append=True,
            on_cluster="default",
            empty=True,
        )
    )

    # node2 sees node's request pending with nothing running and starts its takeover clock.
    node.query("SYSTEM STOP VIEW test_rmv")
    node.query("SYSTEM REFRESH VIEW test_rmv")
    time.sleep(2)
    # node2 misses the window in which node runs that request and queues a new one behind it: the same znode name,
    # but a new request, so the clock must start over once nothing is running.
    fp = "refresh_mv_fail_znodes_read"
    node2.query(f"SYSTEM ENABLE FAILPOINT {fp}")
    try:
        node.query("SYSTEM START VIEW test_rmv")
        get_rmv_info(node, "test_rmv", condition=lambda x: x["status"] == "Running")
        node.query("SYSTEM REFRESH VIEW test_rmv")
        # Leaves the queued request to node2 without cancelling the running refresh.
        node.query("SYSTEM PAUSE VIEW test_rmv")
    finally:
        node2.query(f"SYSTEM DISABLE FAILPOINT {fp}")
    get_rmv_info(
        node2,
        "test_rmv",
        condition=lambda x: x["status"] == "RunningOnAnotherReplica",
        max_attempts=100,
    )
    get_rmv_info(
        node2,
        "test_rmv",
        condition=lambda x: x["status"] != "RunningOnAnotherReplica",
        max_attempts=400,
        delay=0.1,
    )
    first_refresh_ended = time.monotonic()
    get_rmv_info(
        node2, "test_rmv", condition=lambda x: x["status"] == "Running", max_attempts=400, delay=0.1
    )
    assert time.monotonic() - first_refresh_ended >= 10
    node.query("SYSTEM START VIEW test_rmv")
    node2.query("SYSTEM WAIT VIEW test_rmv", timeout=180)


def _drop_randomize_objects():
    node.query("DROP TABLE IF EXISTS randomize_rmv ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS randomize_multi_rmv ON CLUSTER default SYNC")
    # The dependent goes first, so the dependency is never dropped out from under it.
    node.query("DROP TABLE IF EXISTS randomize_child_rmv ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS randomize_dep_rmv ON CLUSTER default SYNC")


def _next_refresh_time(n, view, after=None):
    """next_refresh_time once the view has actually picked one.

    Waiting for a non-empty value is not enough: the row appears in system.view_refreshes as soon as
    startup() registers the view, while next_refresh_time is only assigned by the first scheduling
    pass, and until then it holds its default of epoch 0, which renders as a non-empty timestamp.

    `after` additionally waits for a value later than the given timestamp. A refresh keeps the
    next_refresh_time it was started for until it completes, so a caller that has just made a
    refresh come due needs this to avoid reading the deadline the refresh is already serving.
    """

    def query():
        return n.query_with_retry(
            "SELECT status, toString(next_refresh_time) FROM system.view_refreshes "
            f"WHERE view='{view}' FORMAT TabSeparated",
            check_callback=lambda r: r.strip() != "",
            retry_count=200,
            sleep_time=0.3,
        ).strip()

    def picked(raw):
        parts = raw.split("\t")
        if len(parts) != 2:
            return False
        status, next_time = parts
        if status == "Scheduling" or next_time in ("", "\\N", "1970-01-01 00:00:00"):
            return False
        return after is None or next_time > after

    return wait_condition(query, picked, max_attempts=200, delay=0.3).split("\t")[1]


def test_randomize_for_is_per_replica(module_setup_tables):
    """RANDOMIZE FOR is applied by each replica on its own, so the replicas disagree about when the
    next refresh is due and whichever one comes first performs it."""
    # Retry because there's a tiny chance the random next_refresh_time values conicide by chance.
    for attempt in range(2):
        _drop_randomize_objects()

        # A wide window keeps the two draws from landing on the same second, which next_refresh_time
        # rounds to. EMPTY so no refresh fires while we look at the scheduled time.
        node.query(
            "CREATE MATERIALIZED VIEW randomize_rmv ON CLUSTER default "
            "REFRESH EVERY 1 YEAR RANDOMIZE FOR 30 DAY "
            "ENGINE = ReplicatedMergeTree ORDER BY tuple() EMPTY AS SELECT 1 AS x"
        )

        time1 = _next_refresh_time(node, "randomize_rmv")
        time2 = _next_refresh_time(node2, "randomize_rmv")
        if time1 != time2:
            break  # success
        assert attempt == 0, f"both replicas scheduled the refresh for {time1}, so the random offset is still shared"

    _drop_randomize_objects()


def test_randomize_for_is_redrawn_on_every_replica(module_setup_tables):
    """Every replica has to draw a new offset for each timeslot, not just the one that refreshed.

    A replica that keeps its first draw forever would keep winning whenever that draw happened to be
    the earliest, which is what per-replica randomization exists to avoid. Two assertions are needed:
    that the replicas DISAGREE in each timeslot, which a shared draw fails, and that each replica's
    own offset CHANGES between timeslots, which a draw frozen at construction fails. Neither implies
    the other.

    The fake clock jumps a year per round, so the scheduled refresh falls due and each replica has to
    pick an offset for the next timeslot.
    """
    _drop_randomize_objects()

    node.query(
        "CREATE MATERIALIZED VIEW randomize_multi_rmv ON CLUSTER default "
        "REFRESH EVERY 1 YEAR RANDOMIZE FOR 30 DAY "
        "ENGINE = ReplicatedMergeTree ORDER BY tuple() EMPTY AS SELECT 1 AS x"
    )

    coinciding_rounds = 0
    offsets = {n.name: set() for n in nodes}
    for round_number in range(3):
        fake_time = f"20{45+round_number}-07-04 00:00:00"
        for n in nodes:
            n.query(f"SYSTEM TEST VIEW randomize_multi_rmv SET FAKE TIME '{fake_time}'")

        times = {
            n.name: _next_refresh_time(n, "randomize_multi_rmv", after=fake_time) for n in nodes
        }
        for name, t in times.items():
            # The schedule is yearly, so everything after the year is the offset that was drawn.
            offsets[name].add(t.split("-", 1)[1])

        if len(set(times.values())) == 1:
            coinciding_rounds += 1
            # Ignore if there's only one coincidence.
            assert coinciding_rounds == 1, f"both replicas scheduled the refresh for {times} on round {round_number}, so the random offset is still shared"

    for name, seen in offsets.items():
        assert len(seen) > 1, f"{name} drew offset {sorted(seen)} in every timeslot, so its offset is frozen rather than redrawn"

    _drop_randomize_objects()


def _znode_randomness(n, view):
    """The RANDOMIZE FOR offset as a replica running an older version reads it, out of Keeper."""
    uuid = n.query(f"SELECT uuid FROM system.tables WHERE name = '{view}'").strip()
    # Children of the view's path are its coordination znodes, one per shard, and the query fails
    # rather than returning nothing if the path is wrong.
    drawn = n.query_with_retry(
        "SELECT extract(value, 'randomness: (-?[0-9]+)') FROM system.zookeeper "
        f"WHERE path = '/clickhouse/tables/{uuid}'",
        check_callback=lambda r: r.strip() != "",
        retry_count=20,
        sleep_time=0.5,
    ).split()
    assert len(drawn) == 1, f"expected one coordination znode carrying a randomness field, got {drawn}"
    return drawn[0]


def test_randomize_for_offset_in_znode_stays_compatible(module_setup_tables):
    """The coordination znode keeps carrying a random offset, which this version does not read.

    A replica running a version from before per-replica randomization applies the serialized
    `randomness` field as the shared offset, so a zero there would schedule it at the exact
    timeslot with no spread at all. That version drew the field when the view was created and
    again after every successful refresh, so both still have to happen.
    """
    _drop_randomize_objects()

    node.query(
        "CREATE MATERIALIZED VIEW randomize_rmv ON CLUSTER default "
        "REFRESH EVERY 1 YEAR RANDOMIZE FOR 30 DAY "
        "ENGINE = ReplicatedMergeTree ORDER BY tuple() EMPTY AS SELECT 1 AS x"
    )

    drawn = _znode_randomness(node, "randomize_rmv")
    assert drawn != "0", "the coordination znode carries no random offset, so a replica running an older version would schedule its refresh at the exact timeslot"

    node.query("SYSTEM REFRESH VIEW randomize_rmv")
    node.query_with_retry(
        "SELECT last_success_time IS NOT NULL FROM system.view_refreshes WHERE view = 'randomize_rmv'",
        check_callback=lambda r: r.strip() == "1",
        retry_count=600,
        sleep_time=0.3,
    )

    redrawn = _znode_randomness(node, "randomize_rmv")
    assert redrawn != drawn, f"the coordination znode still carries offset {drawn} after a refresh, so a replica running an older version would keep reusing it"

    _drop_randomize_objects()


def test_randomize_for_is_applied_before_the_first_refresh(module_setup_tables):
    """A view that has not refreshed yet still has to randomize its first refresh.

    REFRESH AFTER ... DEPENDS ON reports no next_refresh_time at all until the dependency refreshes,
    so it picks its first one while it has never refreshed itself.
    """
    # Retry because there's a tiny chance the random next_refresh_time values coincide by chance.
    for attempt in range(2):
        _drop_randomize_objects()

        # Not EMPTY, so the dependency refreshes at once and then not again for a year, which pins
        # the deadline the dependent counts from.
        node.query(
            "CREATE MATERIALIZED VIEW randomize_dep_rmv ON CLUSTER default REFRESH EVERY 1 YEAR "
            "ENGINE = ReplicatedMergeTree ORDER BY tuple() AS SELECT 1 AS x"
        )
        node.query_with_retry(
            "SELECT last_success_time IS NOT NULL FROM system.view_refreshes WHERE view = 'randomize_dep_rmv'",
            check_callback=lambda r: r.strip() == "1",
            retry_count=600,
            sleep_time=0.3,
        )

        # A wide window keeps the two draws from landing on the same second, which next_refresh_time
        # rounds to.
        node.query(
            "CREATE MATERIALIZED VIEW randomize_child_rmv ON CLUSTER default "
            "REFRESH AFTER 1 YEAR RANDOMIZE FOR 300 DAY DEPENDS ON randomize_dep_rmv "
            "ENGINE = ReplicatedMergeTree ORDER BY tuple() AS SELECT 1 AS x"
        )

        time1 = _next_refresh_time(node, "randomize_child_rmv")
        time2 = _next_refresh_time(node2, "randomize_child_rmv")
        if time1 != time2:
            break  # success
        assert attempt == 0, f"both replicas scheduled the first refresh for {time1}, so it carries no per-replica offset"

    _drop_randomize_objects()


def test_coordinated_refresh_is_spread_across_replicas(module_setup_tables):
    """Without RANDOMIZE FOR, each replica waits a random refresh_coordination_jitter_ms delay before
    racing for a due refresh, so the replica closest to Keeper doesn't win every time."""
    node.query("DROP TABLE IF EXISTS jitter_rmv ON CLUSTER default SYNC")
    node.query("DROP TABLE IF EXISTS jitter_tgt ON CLUSTER default SYNC")
    node.query("CREATE TABLE jitter_tgt ON CLUSTER default (host String) ENGINE = ReplicatedMergeTree ORDER BY tuple()")

    # Without the delay, the replica with the extra latency to Keeper would lose every race.
    with PartitionManager() as pm:
        pm.add_network_delay(node2, 100)
        node.query(
            "CREATE MATERIALIZED VIEW jitter_rmv ON CLUSTER default REFRESH EVERY 1 SECOND APPEND TO jitter_tgt "
            "AS SELECT hostName() AS host"
        )

        # The initial refresh is due right away, so SYSTEM WAIT VIEW must wait for it through the random delay.
        node.query("SYSTEM WAIT VIEW jitter_rmv")
        node.query("SYSTEM SYNC REPLICA jitter_tgt")
        assert int(node.query("SELECT count() FROM jitter_tgt")) > 0

        # The chance that one replica wins every one of ~60 refreshes is negligible.
        hosts = node.query_with_retry(
            "SELECT uniqExact(host) FROM jitter_tgt", check_callback=lambda r: r.strip() == "2", retry_count=60, sleep_time=1
        )
        assert hosts.strip() == "2", "the same replica performed every refresh"

    node.query("DROP TABLE jitter_rmv ON CLUSTER default SYNC")
    node.query("DROP TABLE jitter_tgt ON CLUSTER default SYNC")


def _wait_settled_last_success_time(n, view):
    """last_success_time once the view is idle with its next refresh in the future.

    That is the state a view ends up in whether or not it refreshed at startup, so reading
    last_success_time there tells the two apart without waiting for a fixed amount of time.
    """
    query = (
        "SELECT toString(last_success_time) FROM system.view_refreshes "
        f"WHERE view = '{view}' AND status = 'Scheduled' AND next_refresh_time > now() "
        "AND last_success_time IS NOT NULL"
    )
    value = n.query_with_retry(
        query,
        check_callback=lambda r: r.strip() != "",
        retry_count=200,
        sleep_time=0.3,
    ).strip()
    assert value != "", f"{view} did not settle on {n.name}"
    return value


def test_all_replicas_append_view_keeps_its_schedule_across_restart(module_setup_tables):
    """`APPEND` with `all_replicas = 1` in a Replicated database is not coordinated through Keeper:
    every replica refreshes on its own schedule, which it has to keep locally. The replicas share the
    view's UUID, so each one must reload its own schedule after a restart rather than refresh again
    and append a second copy of its rows."""
    view = "all_replicas_rmv"
    node.query(f"DROP TABLE IF EXISTS {view} ON CLUSTER default SYNC")
    # hostName keeps the rows of the two replicas apart, so that the replicated target does not
    # deduplicate them as the same block.
    node.query(
        f"CREATE MATERIALIZED VIEW {view} ON CLUSTER default "
        "REFRESH AFTER 1 DAY SETTINGS all_replicas = 1 APPEND (a DateTime, host String) "
        "ENGINE = ReplicatedMergeTree ORDER BY tuple() AS SELECT now() AS a, hostName() AS host"
    )

    def rows_per_host(n):
        n.query(f"SYSTEM SYNC REPLICA {view}")
        return n.query(f"SELECT host, count() FROM {view} GROUP BY host ORDER BY host")

    try:
        before = {n.name: _wait_settled_last_success_time(n, view) for n in nodes}
        expected_rows = "".join(f"{name}\t1\n" for name in sorted(n.name for n in nodes))
        for n in nodes:
            assert rows_per_host(n) == expected_rows

        for n in nodes:
            n.restart_clickhouse()

        after = {n.name: _wait_settled_last_success_time(n, view) for n in nodes}
        assert after == before, "a replica refreshed at startup instead of reloading its schedule"
        for n in nodes:
            assert rows_per_host(n) == expected_rows
    finally:
        node.query(f"DROP TABLE IF EXISTS {view} ON CLUSTER default SYNC")
