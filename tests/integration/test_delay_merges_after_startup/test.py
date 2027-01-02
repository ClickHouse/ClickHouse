import re
from datetime import datetime

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, assert_logs_contain_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    with_zookeeper=True,
    stay_alive=True,
    # A table with a unique key uses transactions, which need these Keeper features.
    keeper_required_feature_flags=[
        "filtered_list",
        "multi_read",
        "list_with_stat_and_data",
        "check_stat",
        "create_if_not_exists",
        "try_remove",
    ],
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


# The merge selector does not merge three fresh tiny parts on its own.
MERGE_AT_ONCE = "min_age_to_force_merge_seconds = 1"
LIGHTWEIGHT_UPDATE = "enable_block_number_column = 1, enable_block_offset_column = 1"
# Patch parts of lightweight updates are not counted.
ACTIVE_PARTS = (
    "SELECT count() FROM system.parts WHERE database = 'default' AND table = '{}' "
    "AND active AND NOT startsWith(partition_id, 'patch-')"
)


def active_parts(table):
    return node.query(ACTIVE_PARTS.format(table))


def wait_active_parts(table, expected):
    assert_eq_with_retry(
        node,
        ACTIVE_PARTS.format(table),
        expected,
        retry_count=240,
        sleep_time=0.5,
    )


def insert_parts(table, count=3):
    for i in range(count):
        node.query(f"INSERT INTO {table} (x) VALUES ({i})")


def create_with_parts(table, engine, settings, partition_by="", count=3):
    node.query(
        f"CREATE TABLE {table} (x UInt64, y UInt64) ENGINE = {engine} ORDER BY x {partition_by} "
        f"SETTINGS {MERGE_AT_ONCE}, {settings}"
    )
    node.query(f"SYSTEM STOP MERGES {table}")
    insert_parts(table, count)


def merges_delayed_log_line(table):
    # The table UUID in the logger name matches only this instance of the table.
    uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = 'default' AND name = '{table}'"
    ).strip()
    return f"{uuid}).*merges are delayed after the table startup"


def wait_merges_delayed_in_log(table):
    assert_logs_contain_with_retry(
        node, merges_delayed_log_line(table), retry_count=240, sleep_time=0.5
    )


def first_delay_log_time(table):
    line = node.grep_in_log(merges_delayed_log_line(table), only_latest=True)
    # "2026.01.31 12:34:56.789012 ..." -> "2026-01-31 12:34:56"
    return line.splitlines()[0][:19].replace(".", "-", 2)


def wait_merges_postponed(table):
    assert_eq_with_retry(
        node,
        "SELECT count() > 0 FROM system.replication_queue WHERE database = 'default' "
        f"AND table = '{table}' AND type = 'MERGE_PARTS' "
        "AND postpone_reason LIKE '%delay_merges_after_startup_seconds%'",
        "1\n",
        retry_count=240,
        sleep_time=0.5,
    )


def test_delay_merges_after_startup(started_cluster):
    # The harness pins the server default to 0, so every table sets the setting explicitly.
    create_with_parts(
        "t_delayed", "MergeTree", "delay_merges_after_startup_seconds = 3600"
    )
    create_with_parts(
        "t_expire", "MergeTree", "delay_merges_after_startup_seconds = 10"
    )
    create_with_parts(
        "t_insert", "MergeTree", "delay_merges_after_startup_seconds = 3600"
    )
    create_with_parts(
        "t_mutation", "MergeTree", "delay_merges_after_startup_seconds = 3600"
    )
    create_with_parts(
        "t_alter", "MergeTree", "delay_merges_after_startup_seconds = 3600"
    )
    create_with_parts(
        "t_update",
        "MergeTree",
        f"delay_merges_after_startup_seconds = 3600, {LIGHTWEIGHT_UPDATE}",
    )
    # 4 parts in total, 2 in each partition.
    create_with_parts(
        "t_optimize",
        "MergeTree",
        "delay_merges_after_startup_seconds = 3600",
        partition_by="PARTITION BY x % 2",
        count=4,
    )
    create_with_parts(
        "t_control", "MergeTree", "delay_merges_after_startup_seconds = 0"
    )
    create_with_parts(
        "t_bypass",
        "MergeTree",
        "delay_merges_after_startup_seconds = 3600, parts_to_delay_insert = 3",
    )
    # 4 parts in total, 2 in each partition.
    create_with_parts(
        "t_partitions",
        "MergeTree",
        "delay_merges_after_startup_seconds = 3600, parts_to_delay_insert = 3",
        partition_by="PARTITION BY x % 2",
        count=4,
    )
    replicated = ["r_delayed", "r_insert", "r_optimize", "r_mutation", "r_alter"]
    for table in replicated:
        create_with_parts(
            table,
            f"ReplicatedMergeTree('/clickhouse/tables/{table}', 'node')",
            "delay_merges_after_startup_seconds = 3600",
        )
    create_with_parts(
        "r_update",
        "ReplicatedMergeTree('/clickhouse/tables/r_update', 'node')",
        f"delay_merges_after_startup_seconds = 3600, {LIGHTWEIGHT_UPDATE}",
    )
    replicated.append("r_update")

    # `SYSTEM STOP MERGES` is not persisted, so after the restart only the setting holds the merges back.
    node.restart_clickhouse()

    # Merges run in this window when they are not delayed.
    wait_active_parts("t_control", "1\n")
    for table in [
        "t_delayed",
        "t_expire",
        "t_insert",
        "t_mutation",
        "t_alter",
        "t_update",
        "t_optimize",
    ]:
        wait_merges_delayed_in_log(table)
    assert active_parts("t_delayed") == "3\n"

    # An INSERT, a mutation and OPTIMIZE end the delay.
    assert active_parts("t_insert") == "3\n"
    node.query("INSERT INTO t_insert (x) VALUES (100)")
    wait_active_parts("t_insert", "1\n")

    assert active_parts("t_mutation") == "3\n"
    node.query(
        "ALTER TABLE t_mutation DELETE WHERE x = 100 SETTINGS mutations_sync = 1",
        timeout=120,
    )
    wait_active_parts("t_mutation", "1\n")

    # So do the mutation of a column type change and a lightweight update.
    assert active_parts("t_alter") == "3\n"
    node.query("ALTER TABLE t_alter MODIFY COLUMN y String", timeout=120)
    wait_active_parts("t_alter", "1\n")

    assert active_parts("t_update") == "3\n"
    node.query("UPDATE t_update SET y = 1 WHERE x = 0")
    wait_active_parts("t_update", "1\n")

    # Only partition 0 is merged by OPTIMIZE, partition 1 by a background merge.
    assert active_parts("t_optimize") == "4\n"
    node.query("OPTIMIZE TABLE t_optimize PARTITION 0 FINAL")
    wait_active_parts("t_optimize", "2\n")

    # The delay ends on its own, its seconds after the table startup, when the table first logs
    # that its merges are delayed.
    wait_active_parts("t_expire", "1\n")
    startup_time = first_delay_log_time("t_expire")
    assert (
        node.query(
            f"SELECT dateDiff('second', toDateTime('{startup_time}'), min(modification_time)) BETWEEN 8 AND 30 "
            "FROM system.parts WHERE database = 'default' AND table = 't_expire' AND active"
        )
        == "1\n"
    )

    # A partition with `parts_to_delay_insert` parts ends the delay.
    wait_active_parts("t_bypass", "1\n")

    # The parts threshold is per partition, not for the whole table.
    wait_merges_delayed_in_log("t_partitions")
    assert active_parts("t_partitions") == "4\n"

    # A replica postpones the merges of its queue, and the setting is applied at once.
    for table in replicated:
        wait_merges_postponed(table)
        assert active_parts(table) == "3\n"
    node.query(
        "ALTER TABLE r_delayed MODIFY SETTING delay_merges_after_startup_seconds = 0"
    )
    wait_active_parts("r_delayed", "1\n")

    # On a replica too an INSERT, OPTIMIZE and a mutation end the delay. The postponed merge
    # runs at once; merging the inserted part as well waits for the next merge assignment.
    node.query("INSERT INTO r_insert (x) VALUES (100)")
    assert_eq_with_retry(
        node,
        "SELECT count() < 4 FROM system.parts WHERE database = 'default' AND table = 'r_insert' AND active",
        "1\n",
        retry_count=240,
        sleep_time=0.5,
    )
    node.query("OPTIMIZE TABLE r_optimize FINAL", timeout=120)
    assert active_parts("r_optimize") == "1\n"
    node.query(
        "ALTER TABLE r_mutation DELETE WHERE x = 100 SETTINGS mutations_sync = 1",
        timeout=120,
    )
    node.query("ALTER TABLE r_alter MODIFY COLUMN y String", timeout=120)
    node.query("UPDATE r_update SET y = 1 WHERE x = 0")
    wait_active_parts("r_update", "1\n")

    # A runtime ATTACH does not delay merges.
    node.query("DETACH TABLE t_delayed")
    node.query("ATTACH TABLE t_delayed")
    wait_active_parts("t_delayed", "1\n")

    # CREATE TABLE does not delay merges.
    node.query(
        "CREATE TABLE t_new (x UInt64) ENGINE = MergeTree ORDER BY x "
        f"SETTINGS {MERGE_AT_ONCE}, delay_merges_after_startup_seconds = 3600"
    )
    insert_parts("t_new")
    wait_active_parts("t_new", "1\n")

    # Nor does UNDROP TABLE.
    node.query("SYSTEM STOP MERGES t_new")
    insert_parts("t_new")
    node.query("DROP TABLE t_new")
    node.query("UNDROP TABLE t_new")
    wait_active_parts("t_new", "1\n")

    for table in [
        "t_delayed",
        "t_expire",
        "t_insert",
        "t_mutation",
        "t_alter",
        "t_update",
        "t_optimize",
        "t_control",
        "t_bypass",
        "t_partitions",
        "t_new",
    ] + replicated:
        node.query(f"DROP TABLE {table} SYNC")


OUTDATED_PARTS = "SELECT count() FROM system.parts WHERE database = 'default' AND table = '{}' AND NOT active"


def outdated_parts(table):
    return node.query(OUTDATED_PARTS.format(table))


def wait_outdated_parts(table, expected):
    assert_eq_with_retry(
        node,
        OUTDATED_PARTS.format(table),
        expected,
        retry_count=240,
        sleep_time=0.5,
    )


def wait_log_time(table, message):
    # The table UUID in the logger name matches only this instance of the table.
    uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = 'default' AND name = '{table}'"
    ).strip()
    pattern = f"{uuid}).*{message}"
    assert_logs_contain_with_retry(node, pattern, retry_count=240, sleep_time=0.5)
    line = node.grep_in_log(pattern, only_latest=True).splitlines()[-1]
    return datetime.strptime(line[:26], "%Y.%m.%d %H:%M:%S.%f")


def part_loads(table):
    uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = 'default' AND name = '{table}'"
    ).strip()
    return re.findall(
        r"(Loading|Finished loading) Outdated part",
        node.grep_in_log(f"{uuid}).*oading Outdated part"),
    )


def test_outdated_parts_are_loaded_later(started_cluster):
    delays = {
        "o_control": 0,
        "o_unique": 3600,
        "o_expire": 5,
        "o_insert": 3600,
        "o_wait": 3600,
        "o_check": 3600,
        "o_cleanup": 5,
        "o_wait_cleanup": 3600,
    }
    outdated = {}
    for table, delay in delays.items():
        node.query(
            f"CREATE TABLE {table} (x UInt64) ENGINE = MergeTree ORDER BY x "
            f"{'UNIQUE KEY x' if table == 'o_unique' else ''} "
            f"SETTINGS old_parts_lifetime = {1 if 'cleanup' in table else 3600}, "
            "cleanup_delay_period = 3600, max_cleanup_delay_period = 3600, "
            f"merge_tree_clear_old_parts_interval_seconds = {20 if table == 'o_wait_cleanup' else 1}, "
            f"delay_outdated_parts_loading_after_startup_seconds = {delay}",
            settings={"enable_unique_key": 1},
        )
        # With many parts, a load on several threads always overlaps.
        insert_parts(table, 60 if table == "o_wait" else 3)
        node.query(f"OPTIMIZE TABLE {table} FINAL")
        outdated[table] = outdated_parts(table)
        assert int(outdated[table]) >= 3
    # The delay of merges does not postpone the load.
    node.query(
        "ALTER TABLE o_control MODIFY SETTING delay_merges_after_startup_seconds = 3600"
    )
    outdated_part = node.query(
        "SELECT name FROM system.parts WHERE database = 'default' AND table = 'o_check' AND NOT active LIMIT 1"
    ).strip()

    node.restart_clickhouse()

    # The query runs before the first interval between two removals of parts has passed.
    node.query("SYSTEM WAIT LOADING PARTS o_wait_cleanup", timeout=120)

    # An INSERT does not start the load. A merge would add its own outdated parts.
    node.query("SYSTEM STOP MERGES o_insert")
    node.query("INSERT INTO o_insert VALUES (100)")

    # The load is not postponed without the delay and for a table with a unique key.
    wait_outdated_parts("o_control", outdated["o_control"])
    wait_outdated_parts("o_unique", outdated["o_unique"])

    # It starts on its own after the delay.
    wait_outdated_parts("o_expire", outdated["o_expire"])
    assert outdated_parts("o_insert") == "0\n"
    assert outdated_parts("o_wait") == "0\n"
    postponed = wait_log_time("o_expire", "outdated data parts is postponed")
    loaded = wait_log_time("o_expire", "Loaded .* outdated data parts")
    assert (loaded - postponed).total_seconds() >= 5

    # The parts are loaded one at a time: each load ends before the next one starts.
    assert part_loads("o_expire") == ["Loading", "Finished loading"] * int(
        outdated["o_expire"]
    )

    # The parts are removed right after the load, not by the next periodic run of the cleanup thread.
    wait_log_time("o_cleanup", "Loaded .* outdated data parts")
    wait_outdated_parts("o_cleanup", "0\n")
    # Also when a query started the load.
    wait_outdated_parts("o_wait_cleanup", "0\n")

    # Tables with the same delay start at different moments between one and two delays.
    delays_ms = {
        int(ms)
        for ms in re.findall(
            r"is postponed by (\d+) ms", node.grep_in_log("is postponed by")
        )
        if int(ms) >= 3600 * 1000
    }
    assert len(delays_ms) > 1 and max(delays_ms) <= 2 * 3600 * 1000

    # A query that waits for the parts starts the load at once.
    node.query("SYSTEM WAIT LOADING PARTS o_wait", timeout=120)
    assert outdated_parts("o_wait") == outdated["o_wait"]
    # It does not load them one at a time.
    assert part_loads("o_wait") != ["Loading", "Finished loading"] * int(
        outdated["o_wait"]
    )

    # CHECK of an active part does not need the outdated ones, CHECK of an outdated part loads them.
    active_part = node.query(
        "SELECT name FROM system.parts WHERE database = 'default' AND table = 'o_check' AND active"
    ).strip()
    check = "CHECK TABLE o_check PART '{}' SETTINGS check_query_single_value_result = 1"
    assert node.query(check.format(active_part)) == "1\n"
    assert outdated_parts("o_check") == "0\n"
    assert node.query(check.format(outdated_part), timeout=120) == "1\n"
    assert outdated_parts("o_check") == outdated["o_check"]

    for table in delays:
        node.query(f"DROP TABLE {table} SYNC")
