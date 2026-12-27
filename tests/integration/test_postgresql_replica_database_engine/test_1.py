import random
import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import pg_pass
from helpers.postgres_utility import (
    PostgresManager,
    assert_nested_table_is_created,
    check_several_tables_are_synchronized,
    check_tables_are_synchronized,
    create_postgres_table,
    create_replication_slot,
    drop_replication_slot,
    get_postgres_conn,
    postgres_table_template_2,
    queries,
)

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/log_conf.xml"],
    user_configs=["configs/users.xml"],
    with_postgres=True,
    stay_alive=True,
)

pg_manager = PostgresManager()


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        pg_manager.init(
            instance,
            cluster.postgres_ip,
            cluster.postgres_port,
            default_database="postgres_database",
        )
        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def setup_teardown():
    print("PostgreSQL is available - running test")
    yield  # run test
    pg_manager.restart()


def test_single_transaction(started_cluster):
    conn = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
        auto_commit=False,
    )
    cursor = conn.cursor()

    table_name = "postgresql_replica_0"
    create_postgres_table(cursor, table_name)
    conn.commit()

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    assert_nested_table_is_created(instance, table_name)

    for query in queries:
        print("query {}".format(query))
        cursor.execute(query.format(0))

    time.sleep(5)
    result = instance.query(f"select count() from test_database.{table_name}")
    # no commit yet
    assert int(result) == 0

    conn.commit()
    check_tables_are_synchronized(instance, table_name)


def test_virtual_columns(started_cluster):
    conn = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
    )
    cursor = conn.cursor()
    table_name = "postgresql_replica_0"
    create_postgres_table(cursor, table_name)

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
    )

    assert_nested_table_is_created(instance, table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number from numbers(10)"
    )
    check_tables_are_synchronized(instance, table_name)

    # just check that it works, no check with `expected` because _version is taken as LSN, which will be different each time.
    result = instance.query(
        f"SELECT key, value, _sign, _version FROM test_database.{table_name};"
    )
    print(result)


def test_multiple_databases(started_cluster):
    NUM_TABLES = 5
    get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=False,
    )
    pg_manager.create_postgres_db("postgres_database_1")
    pg_manager.create_postgres_db("postgres_database_2")

    conn1 = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
        database_name="postgres_database_1",
    )
    conn2 = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
        database_name="postgres_database_2",
    )

    cursor1 = conn1.cursor()
    cursor2 = conn2.cursor()

    pg_manager.create_clickhouse_postgres_db(
        "postgres_database_1",
        "",
        "postgres_database_1",
    )
    pg_manager.create_clickhouse_postgres_db(
        "postgres_database_2",
        "",
        "postgres_database_2",
    )

    cursors = [cursor1, cursor2]
    for cursor_id in range(len(cursors)):
        for i in range(NUM_TABLES):
            table_name = "postgresql_replica_{}".format(i)
            create_postgres_table(cursors[cursor_id], table_name)
            instance.query(
                "INSERT INTO postgres_database_{}.{} SELECT number, number from numbers(50)".format(
                    cursor_id + 1, table_name
                )
            )
    print(
        "database 1 tables: ",
        instance.query(
            """SELECT name FROM system.tables WHERE database = 'postgres_database_1';"""
        ),
    )
    print(
        "database 2 tables: ",
        instance.query(
            """SELECT name FROM system.tables WHERE database = 'postgres_database_2';"""
        ),
    )

    pg_manager.create_materialized_db(
        started_cluster.postgres_ip,
        started_cluster.postgres_port,
        "test_database_1",
        "postgres_database_1",
    )
    pg_manager.create_materialized_db(
        started_cluster.postgres_ip,
        started_cluster.postgres_port,
        "test_database_2",
        "postgres_database_2",
    )

    cursors = [cursor1, cursor2]
    for cursor_id in range(len(cursors)):
        for i in range(NUM_TABLES):
            table_name = "postgresql_replica_{}".format(i)
            instance.query(
                "INSERT INTO postgres_database_{}.{} SELECT 50 + number, number from numbers(50)".format(
                    cursor_id + 1, table_name
                )
            )

    for cursor_id in range(len(cursors)):
        for i in range(NUM_TABLES):
            table_name = "postgresql_replica_{}".format(i)
            check_tables_are_synchronized(
                instance,
                table_name,
                "key",
                "postgres_database_{}".format(cursor_id + 1),
                "test_database_{}".format(cursor_id + 1),
            )


def test_concurrent_transactions(started_cluster):
    def transaction(thread_id):
        conn = get_postgres_conn(
            ip=started_cluster.postgres_ip,
            port=started_cluster.postgres_port,
            database=True,
            auto_commit=False,
        )
        cursor = conn.cursor()
        for query in queries:
            cursor.execute(query.format(thread_id))
            print("thread {}, query {}".format(thread_id, query))
        conn.commit()

    NUM_TABLES = 6
    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, numbers=0)

    threads = []
    threads_num = 6
    for i in range(threads_num):
        threads.append(threading.Thread(target=transaction, args=(i,)))

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )

    for thread in threads:
        time.sleep(random.uniform(0, 0.5))
        thread.start()

    for thread in threads:
        thread.join()

    for i in range(NUM_TABLES):
        check_tables_are_synchronized(instance, f"postgresql_replica_{i}")
        count1 = instance.query(
            f"SELECT count() FROM postgres_database.postgresql_replica_{i}"
        )
        count2 = instance.query(
            f"SELECT count() FROM (SELECT * FROM test_database.postgresql_replica_{i})"
        )
        # Reads no column: it must not count the deleted rows, which remain in the nested table.
        count3 = instance.query(
            f"SELECT count() FROM test_database.postgresql_replica_{i}"
        )
        # The same through a `Merge` table, which chooses the column its underlying table reads.
        count4 = instance.query(
            f"SELECT count() FROM merge('test_database', '^postgresql_replica_{i}$')"
        )
        print(int(count1), int(count2), int(count3), int(count4), sep=" ")
        assert int(count1) == int(count2)
        assert int(count1) == int(count3)
        assert int(count1) == int(count4)


def test_reinsert_after_concurrent_delete(started_cluster):
    # The INSERT writes its row to WAL, then waits in `wait_for_gate` (index entries are inserted after the heap
    # row, in index OID order, so before the primary key) while the DELETE of the same key commits. So the INSERT
    # commits after the DELETE although its change has the lower LSN.
    table_name = "test_reinsert_after_concurrent_delete"
    pg_manager.execute(
        f"CREATE TABLE {table_name} (key integer NOT NULL, value integer)"
    )
    pg_manager.execute(
        "CREATE FUNCTION wait_for_gate(v integer) RETURNS integer LANGUAGE plpgsql IMMUTABLE AS "
        "$$ BEGIN PERFORM pg_advisory_xact_lock_shared(4242); RETURN v; END $$"
    )
    pg_manager.execute(
        f"CREATE INDEX {table_name}_gate ON {table_name} (wait_for_gate(value))"
    )
    pg_manager.execute(f"ALTER TABLE {table_name} ADD PRIMARY KEY (key)")
    pg_manager.execute(f"INSERT INTO {table_name} VALUES (1, 1)")

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    gate = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
    )
    gate_cursor = gate.cursor()
    gate_cursor.execute("SELECT pg_advisory_lock(4242)")

    errors = []

    def insert():
        try:
            conn = get_postgres_conn(
                ip=started_cluster.postgres_ip,
                port=started_cluster.postgres_port,
                database=True,
            )
            conn.cursor().execute(f"INSERT INTO {table_name} VALUES (1, 2)")
            conn.close()
        except Exception as e:
            errors.append(e)

    inserter = threading.Thread(target=insert)
    inserter.start()
    try:
        # The INSERT waits on the gate: its heap row is written, its primary key is not checked yet.
        for _ in range(100):
            gate_cursor.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'"
            )
            if gate_cursor.fetchone()[0] == 1:
                break
            time.sleep(0.1)
        else:
            assert False, "the INSERT did not wait on the gate"

        pg_manager.execute(f"DELETE FROM {table_name} WHERE key = 1")
    finally:
        gate_cursor.execute("SELECT pg_advisory_unlock(4242)")
        inserter.join()
        gate.close()
    assert not errors, errors

    check_tables_are_synchronized(instance, table_name)

    # Every change of a transaction gets the LSN of its commit record as `_version`.
    conn = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
        auto_commit=False,
    )
    cursor = conn.cursor()
    cursor.execute(f"INSERT INTO {table_name} VALUES (2, 2), (3, 3)")
    cursor.execute("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint")
    before_commit = cursor.fetchone()[0]
    conn.commit()
    cursor.execute("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint")
    after_commit = cursor.fetchone()[0]
    conn.close()

    check_tables_are_synchronized(instance, table_name)
    versions = dict(
        tuple(map(int, line.split("\t")))
        for line in instance.query(
            f"SELECT key, _version FROM test_database.{table_name}"
        ).splitlines()
    )
    assert versions[2] == versions[3], versions
    assert before_commit <= versions[2] < after_commit, (
        before_commit,
        after_commit,
        versions,
    )
    assert versions[1] < versions[2], versions


def test_abrupt_connection_loss_while_heavy_replication(started_cluster):
    def transaction(thread_id):
        if thread_id % 2:
            conn = get_postgres_conn(
                ip=started_cluster.postgres_ip,
                port=started_cluster.postgres_port,
                database=True,
                auto_commit=True,
            )
        else:
            conn = get_postgres_conn(
                ip=started_cluster.postgres_ip,
                port=started_cluster.postgres_port,
                database=True,
                auto_commit=False,
            )
        cursor = conn.cursor()
        for query in queries:
            cursor.execute(query.format(thread_id))
            print("thread {}, query {}".format(thread_id, query))
        if thread_id % 2 == 0:
            conn.commit()

    NUM_TABLES = 6
    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, numbers=0)

    threads_num = 6
    threads = []
    for i in range(threads_num):
        threads.append(threading.Thread(target=transaction, args=(i,)))

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )

    for thread in threads:
        time.sleep(random.uniform(0, 0.5))
        thread.start()

    for thread in threads:
        thread.join()  # Join here because it takes time for data to reach wal

    time.sleep(2)

    with started_cluster.pause_container_using_signal("postgres1"):
        pass

    check_several_tables_are_synchronized(instance, NUM_TABLES)


def test_drop_database_while_replication_startup_not_finished(started_cluster):
    NUM_TABLES = 5
    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, 100000)
    for i in range(6):
        pg_manager.create_materialized_db(
            ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
        )
        time.sleep(0.5 * i)
        pg_manager.drop_materialized_db()


def test_drop_database_cancels_startup_retries(started_cluster):
    NUM_TABLES = 2
    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, 100)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_several_tables_are_synchronized(instance, NUM_TABLES)

    retry_message = "Failed to start replication from PostgreSQL"
    failpoint = "database_materialized_postgresql_pause_before_table_drop"

    count_before_restart = int(instance.count_in_log(retry_message))

    with started_cluster.pause_container_using_signal("postgres1"):
        # Restart while PostgreSQL is unreachable: the startup task fails and keeps
        # re-scheduling itself every 5 seconds, while the nested tables already exist.
        instance.restart_clickhouse()
        deadline = time.monotonic() + 120
        while int(instance.count_in_log(retry_message)) == count_before_restart:
            assert time.monotonic() < deadline, "replication startup did not fail"
            time.sleep(0.5)

        instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
        drop_thread = threading.Thread(
            target=instance.query, args=("DROP DATABASE test_database SYNC",)
        )
        drop_thread.start()
        try:
            # The drop pauses at the failpoint on the first table, which is reached
            # after `stopReplication` has already run.
            instance.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")

            # `stopReplication` must have cancelled the startup retry task. Hold the
            # drop open across several retry periods (the task re-schedules itself
            # every 5 seconds) and check that no retry fires while the tables are
            # being dropped.
            baseline = int(instance.count_in_log(retry_message))
            time.sleep(20)
            assert int(instance.count_in_log(retry_message)) == baseline
        finally:
            instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
            drop_thread.join()


def test_refused_drop_database_keeps_replication(started_cluster):
    table_name = "postgresql_replica_0"
    pg_manager.create_and_fill_postgres_table(table_name)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    error = instance.query_and_get_error(
        "DROP DATABASE test_database SETTINGS max_table_size_to_drop = 1"
    )
    assert "TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT" in error

    # The refused drop must leave the replication running: new rows still arrive.
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(50, 50)"
    )
    check_tables_are_synchronized(instance, table_name)


def test_standalone_table_merges_after_attach(started_cluster):
    table = "merges_after_attach"
    pg_manager.create_and_fill_postgres_table(table)
    instance.query(
        f"CREATE TABLE {table} (key Int32, value Int32) ENGINE = MaterializedPostgreSQL("
        f"'{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres_database', '{table}', 'postgres', '{pg_pass}') "
        "ORDER BY key"
    )
    try:
        wait_for_replicated_rows(table, 50)
        uuid = instance.query(
            f"SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{table}'"
        ).strip()
        instance.query(f"DETACH TABLE {table} SYNC")
        instance.query(f"ATTACH TABLE {table}")
        instance.query(
            f"OPTIMIZE TABLE `{uuid}_nested` FINAL SETTINGS optimize_skip_merged_partitions = 0"
        )
        wait_for_replicated_rows(table, 50)
    finally:
        instance.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_drop_table_after_killed_sync_drop(started_cluster):
    # A killed `DROP TABLE ... SYNC` stops in the wait for the nested table, after the replication handler is gone; the table stays.
    table = "drop_after_killed_drop"
    failpoint = "database_catalog_drop_finally_before_id_erase"
    query_id = f"{table}_{random.randint(0, 10**9)}"

    pg_manager.create_and_fill_postgres_table(table)
    instance.query(
        f"CREATE TABLE {table} (key Int32, value Int32) ENGINE = MaterializedPostgreSQL("
        f"'{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres_database', '{table}', 'postgres', '{pg_pass}') "
        "ORDER BY key"
    )
    wait_for_replicated_rows(table, 50)

    deadline = time.monotonic() + 60
    while int(instance.query("SELECT count() FROM system.dropped_tables")) != 0:
        assert time.monotonic() < deadline, "an earlier drop is still pending"
        time.sleep(0.5)

    errors = []

    def drop_sync():
        try:
            instance.query(f"DROP TABLE {table} SYNC", query_id=query_id)
            errors.append("the first DROP was not cancelled")
        except Exception as e:
            errors.append(str(e))

    instance.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    drop_thread = threading.Thread(target=drop_sync)
    drop_thread.start()
    try:
        instance.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
        instance.query(f"KILL QUERY WHERE query_id = '{query_id}' SYNC")
        drop_thread.join()
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
        drop_thread.join()

    assert "QUERY_WAS_CANCELLED" in errors[0], errors
    assert instance.query(f"EXISTS TABLE {table}").strip() == "1"

    instance.query(f"DROP TABLE {table}")
    assert instance.query(f"EXISTS TABLE {table}").strip() == "0"


def test_restart_server_while_replication_startup_not_finished(started_cluster):
    NUM_TABLES = 5
    pg_manager.create_and_fill_postgres_tables(NUM_TABLES, 100000)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    time.sleep(1)
    instance.restart_clickhouse()
    check_several_tables_are_synchronized(instance, NUM_TABLES)


def test_abrupt_server_restart_while_heavy_replication(started_cluster):
    def transaction(thread_id):
        if thread_id % 2:
            conn = get_postgres_conn(
                ip=started_cluster.postgres_ip,
                port=started_cluster.postgres_port,
                database=True,
                auto_commit=True,
            )
        else:
            conn = get_postgres_conn(
                ip=started_cluster.postgres_ip,
                port=started_cluster.postgres_port,
                database=True,
                auto_commit=False,
            )
        cursor = conn.cursor()
        for query in queries:
            cursor.execute(query.format(thread_id))
            print("thread {}, query {}".format(thread_id, query))
        if thread_id % 2 == 0:
            conn.commit()

    NUM_TABLES = 6
    pg_manager.create_and_fill_postgres_tables(tables_num=NUM_TABLES, numbers=0)

    threads = []
    threads_num = 6
    for i in range(threads_num):
        threads.append(threading.Thread(target=transaction, args=(i,)))

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )

    for thread in threads:
        time.sleep(random.uniform(0, 0.5))
        thread.start()

    for thread in threads:
        thread.join()  # Join here because it takes time for data to reach wal

    instance.restart_clickhouse()
    check_several_tables_are_synchronized(instance, NUM_TABLES)


def test_quoting_1(started_cluster):
    table_name = "user"
    pg_manager.create_and_fill_postgres_table(table_name)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)


def test_quoting_2(started_cluster):
    table_name = "user"
    pg_manager.create_and_fill_postgres_table(table_name)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )
    check_tables_are_synchronized(instance, table_name)


def test_user_managed_slots(started_cluster):
    slot_name = "user_slot"
    table_name = "test_table"
    pg_manager.create_and_fill_postgres_table(table_name)

    replication_connection = get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        database=True,
        replication=True,
        auto_commit=True,
    )
    snapshot = create_replication_slot(replication_connection, slot_name=slot_name)

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[
            f"materialized_postgresql_replication_slot = '{slot_name}'",
            f"materialized_postgresql_snapshot = '{snapshot}'",
        ],
    )
    check_tables_are_synchronized(instance, table_name)

    instance.query(
        "INSERT INTO postgres_database.{} SELECT number, number from numbers(10000, 10000)".format(
            table_name
        )
    )
    check_tables_are_synchronized(instance, table_name)

    instance.restart_clickhouse()

    instance.query(
        "INSERT INTO postgres_database.{} SELECT number, number from numbers(20000, 10000)".format(
            table_name
        )
    )
    check_tables_are_synchronized(instance, table_name)

    pg_manager.drop_materialized_db()
    drop_replication_slot(replication_connection, slot_name)
    replication_connection.close()


def test_bool_and_bool_array(started_cluster):
    """Test for https://github.com/ClickHouse/ClickHouse/issues/62544
    A PostgreSQL `boolean[]` column failed to replicate through
    MaterializedPostgreSQL because the array parser did not understand
    PostgreSQL's 't'/'f' boolean text format. This checks both the initial
    snapshot and the streaming replication path (INSERT and UPDATE), including
    NULL scalars, NULL array elements and NULL arrays. Rows are written directly
    in PostgreSQL so the values arrive over the wire exactly as '{t,f,...}'.
    """
    table_name = "test_bool_array"
    cursor = pg_manager.get_db_cursor()
    cursor.execute(f'DROP TABLE IF EXISTS "{table_name}"')
    cursor.execute(
        f'CREATE TABLE "{table_name}" '
        "(key integer PRIMARY KEY, b boolean, arr boolean[])"
    )
    cursor.execute(
        f'INSERT INTO "{table_name}" VALUES '
        "(1, 't', '{t,t,t,f,f,f,t,t}'), "
        "(2, 'f', '{f,f}'), "
        "(3, NULL, '{t,NULL,f}'), "
        "(4, 't', NULL)"
    )

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        settings=[f"materialized_postgresql_tables_list = '{table_name}'"],
    )

    # Initial snapshot.
    check_tables_are_synchronized(instance, table_name)
    assert (
        instance.query(f"SELECT * FROM test_database.{table_name} ORDER BY key")
        == "1\t1\t[1,1,1,0,0,0,1,1]\n"
        "2\t0\t[0,0]\n"
        "3\t\\N\t[1,NULL,0]\n"
        "4\t1\t[]\n"
    )

    # Streaming replication: INSERT and UPDATE performed directly in PostgreSQL.
    cursor.execute(f"""INSERT INTO "{table_name}" VALUES (5, 'f', '{{f,NULL,t,f}}')""")
    cursor.execute(
        f"""UPDATE "{table_name}" SET b = 'f', arr = '{{t,t,t}}' WHERE key = 1"""
    )

    check_tables_are_synchronized(instance, table_name)
    assert (
        instance.query(f"SELECT * FROM test_database.{table_name} ORDER BY key")
        == "1\t0\t[1,1,1]\n"
        "2\t0\t[0,0]\n"
        "3\t\\N\t[1,NULL,0]\n"
        "4\t1\t[]\n"
        "5\t0\t[0,NULL,1,0]\n"
    )

    pg_manager.drop_materialized_db()


def test_merge_table_over_materialized_postgresql(started_cluster):
    """
    Reading a MaterializedPostgreSQL table through Merge forces FINAL on the child read
    """
    table_name = "postgresql_replica_final"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(3)"
    )

    instance.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    instance.query(
        f"""
        CREATE TABLE {table_name} (key Int32, value Int32)
        ENGINE=MaterializedPostgreSQL('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres_database', '{table_name}', 'postgres', '{pg_pass}') ORDER BY key
        """
    )

    try:
        check_tables_are_synchronized(
            instance, table_name, materialized_database="default"
        )

        # Stop merges so the nested ReplacingMergeTree keeps both versions of the
        # updated row and the read has to deduplicate them with FINAL.
        instance.query(f"SYSTEM STOP MERGES {table_name}")
        pg_manager.execute(f"UPDATE {table_name} SET value = 42 WHERE key = 1")

        check_tables_are_synchronized(
            instance, table_name, materialized_database="default"
        )

        expected = "0\t0\n1\t42\n2\t2\n"
        direct_query = f"SELECT key, value FROM {table_name} ORDER BY key, value"
        merge_query = (
            f"SELECT key, value FROM merge('default', '^{table_name}$')"
            " ORDER BY key, value"
        )

        for query in [direct_query, merge_query]:
            explain = instance.query(f"EXPLAIN actions=1 {query}")
            assert "FINAL: 1" in explain, explain

        assert instance.query(direct_query) == expected
        assert instance.query(merge_query) == expected
    finally:
        instance.query(f"DROP TABLE IF EXISTS {table_name} SYNC")


def test_merge_table_over_materialized_postgresql_database(started_cluster):
    """
    Reading a MaterializedPostgreSQL database through Merge forces FINAL on the child read:
    Merge maps every table it enumerates through getTableForRead, which returns the
    StorageMaterializedPostgreSQL wrapper instead of the nested ReplacingMergeTree table, so
    that Merge over the database reads with the forced FINAL and the `_sign = 1` filter
    (otherwise stale and deleted row versions would be exposed).
    """
    table_name = "postgresql_replica_final_db"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(3)"
    )
    # A table without the `value` column.
    other_table_name = "postgresql_replica_final_db_other"
    pg_manager.create_postgres_table(
        other_table_name, template=postgres_table_template_2
    )
    instance.query(
        f"INSERT INTO postgres_database.{other_table_name} SELECT number, number, number, number FROM numbers(3)"
    )

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    pg_manager.execute(f"UPDATE {table_name} SET value = 42 WHERE key = 1")
    pg_manager.execute(f"DELETE FROM {table_name} WHERE key = 2")
    pg_manager.execute(f"DELETE FROM {other_table_name} WHERE key = 2")
    check_tables_are_synchronized(instance, table_name)
    check_tables_are_synchronized(instance, other_table_name)

    expected = "0\t0\n1\t42\n"
    direct_query = (
        f"SELECT key, value FROM test_database.{table_name} ORDER BY key, value"
    )
    merge_query = (
        f"SELECT key, value FROM merge('test_database', '^{table_name}$')"
        " ORDER BY key, value"
    )
    # An `Alias` table takes the forced FINAL and the columns to skip from its target table.
    instance.query("DROP TABLE IF EXISTS alias_over_matpg")
    instance.query(
        f"CREATE TABLE alias_over_matpg ENGINE = Alias('test_database', '{table_name}')"
    )
    alias_query = "SELECT key, value FROM alias_over_matpg ORDER BY key, value"

    for query in [direct_query, merge_query, alias_query]:
        explain = instance.query(f"EXPLAIN actions=1 {query}")
        assert "FINAL: 1" in explain, explain

    assert instance.query(direct_query) == expected
    assert instance.query(merge_query) == expected
    assert instance.query(alias_query) == expected
    assert instance.query("SELECT count() FROM alias_over_matpg") == "2\n"
    instance.query("DROP TABLE alias_over_matpg")

    # The `Merge` table chooses the column to read from a table that has none of the columns it reads.
    instance.query("DROP TABLE IF EXISTS merge_over_matpg")
    instance.query(
        f"CREATE TABLE merge_over_matpg (value Nullable(Int32)) ENGINE = Merge('test_database', '^{table_name}')"
    )
    assert instance.query("SELECT count() FROM merge_over_matpg") == "4\n"
    instance.query("DROP TABLE merge_over_matpg")


def test_reads_during_startup_window_use_final(started_cluster):
    """
    Right after a server restart (and right after CREATE / ATTACH DATABASE) the map of
    StorageMaterializedPostgreSQL wrappers is empty until startSynchronization has fetched the
    tables list from PostgreSQL and published the wrappers. In that window tryGetTable and
    getTableForRead used to fall back to the nested ReplacingMergeTree tables, so user-facing
    reads bypassed the forced FINAL and the `_sign = 1` filter and exposed stale and deleted row
    versions. Now the nested tables are wrapped on the fly.

    The window is held open deterministically: PostgreSQL is paused, so after the restart the
    synchronization keeps failing and retrying and can never publish the wrappers.
    """
    table_name = "postgresql_replica_startup_window"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(3)"
    )

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    pg_manager.execute(f"UPDATE {table_name} SET value = 42 WHERE key = 1")
    pg_manager.execute(f"DELETE FROM {table_name} WHERE key = 2")
    check_tables_are_synchronized(instance, table_name)

    expected = "0\t0\n1\t42\n"
    direct_query = (
        f"SELECT key, value FROM test_database.{table_name} ORDER BY key, value"
    )
    merge_query = (
        f"SELECT key, value FROM merge('test_database', '^{table_name}$')"
        " ORDER BY key, value"
    )

    with started_cluster.pause_container_using_signal("postgres1"):
        instance.restart_clickhouse()

        # The table is visible while synchronization has not finished (it cannot finish -
        # PostgreSQL is paused), and reads go through the wrapper: FINAL is forced and the
        # deleted row (key = 2) and the stale version (key = 1, value = 1) are filtered out.
        assert (
            table_name
            in instance.query("SHOW TABLES FROM test_database").strip().split("\n")
        )

        for query in [direct_query, merge_query]:
            explain = instance.query(f"EXPLAIN actions=1 {query}")
            assert "FINAL: 1" in explain, explain

        assert instance.query(direct_query) == expected
        assert instance.query(merge_query) == expected

    # Once PostgreSQL is reachable again, synchronization catches up and reads keep working.
    check_tables_are_synchronized(instance, table_name)
    assert instance.query(direct_query) == expected


def test_database_introspection_sees_nested_tables(started_cluster):
    """
    `Merge` needs the `StorageMaterializedPostgreSQL` wrappers, but generic enumeration must keep
    exposing the physical nested `ReplacingMergeTree` tables: a wrapper has no Atomic UUID and is
    not `MergeTreeData`, so returning wrappers from `getTablesIterator` would make
    `system.tables.uuid` empty and would drop these tables out of `system.parts` and out of the
    asynchronous table metrics. Only the reading path goes through `getTableForRead`.
    """
    table_name = "postgresql_replica_introspection"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(10)"
    )

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    # `system.tables` keeps reporting a real Atomic UUID for the table.
    uuid = instance.query(
        f"SELECT uuid FROM system.tables WHERE database = 'test_database' AND name = '{table_name}'"
    ).strip()
    assert uuid != "00000000-0000-0000-0000-000000000000", uuid

    # `system.parts` enumerates databases through `getTablesIterator` and keeps only the storages
    # that are `MergeTreeData`, so the nested table has to stay visible there. The very same
    # `dynamic_cast<MergeTreeData *>` over the iterator is what `ServerAsynchronousMetrics` uses to
    # account for the parts, rows and bytes of every table.
    assert (
        int(
            instance.query(
                "SELECT sum(rows) FROM system.parts "
                f"WHERE database = 'test_database' AND table = '{table_name}' AND active"
            )
        )
        == 10
    )

    # Reading still goes through the wrapper.
    explain = instance.query(
        f"EXPLAIN actions=1 SELECT key, value FROM test_database.{table_name}"
    )
    assert "FINAL: 1" in explain, explain


def test_merge_keeps_child_table_capabilities(started_cluster):
    """
    `Merge` discovers the capabilities and the statistics of its children through the very same
    enumeration that it reads through, so every one of those checks now sees the
    `StorageMaterializedPostgreSQL` wrapper. The wrapper hands the query over to the nested
    `ReplacingMergeTree` untouched, so it has to report what the nested table supports - otherwise
    a `Merge` over a `MaterializedPostgreSQL` database silently loses `PREWHERE` and the size
    estimates.
    """
    table_name = "postgresql_replica_capabilities"
    pg_manager.create_postgres_table(table_name)
    instance.query(
        f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(10)"
    )

    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    check_tables_are_synchronized(instance, table_name)

    instance.query("DROP TABLE IF EXISTS merge_over_matpg")
    # The columns are inferred from the source table, so that they match its types exactly:
    # `Merge` drops a column out of `supportedPrewhereColumns` when its type differs.
    instance.query(
        f"CREATE TABLE merge_over_matpg ENGINE = Merge('test_database', '^{table_name}$')"
    )

    # An explicit PREWHERE is rejected outright when the storage does not support it.
    assert (
        instance.query("SELECT key FROM merge_over_matpg PREWHERE value = 5") == "5\n"
    )

    # A subcolumn is admitted into PREWHERE through its origin column only when every child
    # reports `supportedPrewhereColumnsIncludeSubcolumns` - `Merge` ANDs that bit across its
    # children, and it is rejected with ILLEGAL_PREWHERE otherwise. The pg `value` column is
    # `Nullable(Int32)`, so `value.null` is its subcolumn.
    assert (
        instance.query(
            "SELECT count() FROM merge_over_matpg PREWHERE value.null = 0"
        ).strip()
        == "10"
    )

    # Subcolumns are readable through the wrapper directly as well.
    assert (
        instance.query(
            f"SELECT count() FROM test_database.{table_name} WHERE value.null = 0"
        ).strip()
        == "10"
    )

    # `totalRows` and `totalBytes` of the nested table are what fills these in.
    total_rows, total_bytes = (
        instance.query(
            "SELECT total_rows, total_bytes FROM system.tables WHERE name = 'merge_over_matpg'"
        )
        .strip()
        .split("\t")
    )
    assert int(total_rows) == 10, total_rows
    assert int(total_bytes) > 0, total_bytes

    # Under FINAL, isNull(value) is rewritten to `value.null` through the wrapper, whose nested table
    # is a ReplacingMergeTree, but not through a Merge, which may declare other column types.
    for source, rewritten in ((f"test_database.{table_name}", True), ("merge_over_matpg", False)):
        explain = instance.query(
            "EXPLAIN QUERY TREE dump_ast = 1 "
            f"SELECT isNull(value) FROM {source} FINAL "
            "SETTINGS optimize_functions_to_subcolumns = 1"
        )
        assert ("value.null" in explain) == rewritten, explain

    instance.query("DROP TABLE merge_over_matpg")


def test_read_subcolumns_of_empty_table(started_cluster):
    """
    Subcolumns of a MaterializedPostgreSQL table are readable before any row is replicated.
    """
    table_name = "postgresql_replica_empty_subcolumns"
    pg_manager.create_postgres_table(table_name)
    pg_manager.create_materialized_db(
        ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
    )
    assert_nested_table_is_created(instance, table_name)
    table = f"test_database.{table_name}"

    # No parts in the nested table, so the read takes the empty-table path.
    assert (
        instance.query(
            "SELECT count() FROM system.parts "
            f"WHERE database = 'test_database' AND table = '{table_name}' AND active"
        )
        == "0\n"
    )

    settings = {"optimize_functions_to_subcolumns": 1}
    for query, expected in [
        (f"SELECT count() FROM {table} WHERE value IS NULL", "0\n"),
        (f"SELECT count(value) FROM {table}", "0\n"),
        (f"SELECT value.null FROM {table}", ""),
        (f"SELECT count() FROM {table} PREWHERE value.null = 0", "0\n"),
        (f"SELECT _part FROM {table}", ""),
    ]:
        assert instance.query(query, settings=settings) == expected, query

    # The row policy reads `key`, which the query does not select. The policy is applied in the
    # read step, so `key` must be in the header of the empty source.
    instance.query(
        f"CREATE ROW POLICY empty_subcolumns_policy ON {table} USING key > 0 TO default"
    )
    try:
        query = f"SELECT value.null FROM {table}"
        assert instance.query(query, settings=settings) == ""
        pipeline = [
            line.strip()
            for line in instance.query(
                f"EXPLAIN PIPELINE {query}", settings=settings
            ).splitlines()
        ]
        read_step = pipeline.index("(ReadFromPreparedSource)")
        assert (
            pipeline[read_step + 1] == "FilterTransform" and "(Filter)" not in pipeline
        ), pipeline
    finally:
        instance.query(f"DROP ROW POLICY IF EXISTS empty_subcolumns_policy ON {table}")

    # The same through the table engine. The name is short because the replication slot name
    # derived from it is limited to 64 bytes.
    engine_table = "empty_subcolumns_tbl"
    pg_manager.create_postgres_table(engine_table)
    instance.query(f"DROP TABLE IF EXISTS {engine_table} SYNC")
    instance.query(
        f"""
        CREATE TABLE {engine_table} (key Int32, value Nullable(Int32))
        ENGINE=MaterializedPostgreSQL('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres_database', '{engine_table}', 'postgres', '{pg_pass}') ORDER BY key
        """
    )
    try:
        assert_nested_table_is_created(
            instance, engine_table, materialized_database="default"
        )
        for query, expected in [
            (f"SELECT count() FROM {engine_table} WHERE value IS NULL", "0\n"),
            (f"SELECT _part FROM {engine_table}", ""),
        ]:
            assert instance.query(query, settings=settings) == expected, query
    finally:
        instance.query(f"DROP TABLE IF EXISTS {engine_table} SYNC")


def test_drop_database_while_enumerating_tables(started_cluster):
    """
    `DROP DATABASE` clears the map of `StorageMaterializedPostgreSQL` wrappers that
    `tryGetTable` and `getTableForRead` look into, so both sides have to hold the same mutex.
    Otherwise the drop destroys a wrapper while a reader is still dereferencing it, which is a
    use-after-free that the sanitizer builds turn into an aborted server.

    `ServerAsynchronousMetrics` enumerates the tables of every database once per second, so this
    used to be hit by the metrics thread rather than by a query. Here `system.tables` is read in a
    loop instead, to drive the same code path from the test itself.
    """
    table_names = [f"postgresql_replica_drop_race_{i}" for i in range(2)]
    for table_name in table_names:
        pg_manager.create_postgres_table(table_name)
        instance.query(
            f"INSERT INTO postgres_database.{table_name} SELECT number, number FROM numbers(10)"
        )

    stop_reading = threading.Event()

    def keep_enumerating_tables():
        while not stop_reading.is_set():
            for query in [
                "SELECT count() FROM system.tables WHERE database = 'test_database'",
                # This one goes through the wrapper map: `Merge` maps every enumerated table
                # through `getTableForRead`, which looks the wrappers up under `tables_mutex`.
                "SELECT count() FROM merge('test_database', '^postgresql_replica_drop_race_')",
            ]:
                try:
                    instance.query(query)
                except Exception:
                    # The database being dropped from under the query is expected. What must
                    # not happen is the server going away, which the assertions below check
                    # for.
                    pass

    readers = [threading.Thread(target=keep_enumerating_tables) for _ in range(4)]
    for reader in readers:
        reader.start()

    try:
        for _ in range(10):
            pg_manager.create_materialized_db(
                ip=started_cluster.postgres_ip, port=started_cluster.postgres_port
            )
            for table_name in table_names:
                check_tables_are_synchronized(instance, table_name)
            pg_manager.drop_materialized_db()
    finally:
        stop_reading.set()
        for reader in readers:
            reader.join()

    # The server is still up - it did not abort on a sanitizer report.
    assert instance.query("SELECT 1") == "1\n"


def test_materialized_postgresql_remote_table_name_sql_injection(started_cluster):
    # `PostgreSQLReplicationHandler` embeds the remote table name into `CREATE PUBLICATION ... FOR
    # TABLE ONLY ...` as a quoted identifier. `doubleQuoteString` escapes an embedded `"` as `\"`,
    # which PostgreSQL does not accept as an escape inside a quoted identifier: the identifier ends at
    # that quote and the remainder is executed as SQL over the simple-query protocol, as the role
    # ClickHouse connects with. Plain `CREATE TABLE ... ENGINE = MaterializedPostgreSQL(...)` DDL
    # reaches it: https://github.com/ClickHouse/ClickHouse/issues/118954
    #
    # Every scenario asserts PostgreSQL-side state, so scenario 1 fails on an unfixed server rather
    # than merely observing a different error message.
    ip = started_cluster.postgres_ip
    port = started_cluster.postgres_port
    conn = get_postgres_conn(ip=ip, port=port, database=True)
    cursor = conn.cursor()

    def as_clickhouse_literal(name):
        return name.replace("\\", "\\\\").replace("'", "''")

    def marker_count():
        cursor.execute(
            "SELECT count(*) FROM pg_tables WHERE tablename = 'injected_marker'"
        )
        return cursor.fetchall()[0][0]

    # Every scenario sets `materialized_postgresql_use_unique_replication_consumer_identifier`, which
    # makes the replication slot the ClickHouse UUID. Otherwise the slot name embeds the remote table
    # name and `checkReplicationSlot` rejects anything outside [a-z0-9_] before the publication is
    # created, which is what both hides the injection and makes a legitimately odd name unusable.
    def create_materialized_table(ch_table, remote_name_literal):
        instance.query(f"DROP TABLE IF EXISTS {ch_table} SYNC")
        ddl = f"""
            CREATE TABLE {ch_table} (key Int32, value Int32)
            ENGINE = MaterializedPostgreSQL('{ip}:{port}', 'postgres_database', '{remote_name_literal}', 'postgres', '{pg_pass}')
            ORDER BY key
            SETTINGS materialized_postgresql_use_unique_replication_consumer_identifier = 1
            """
        return instance.query_and_get_answer_with_error(ddl)

    def wait_for_rows(ch_table, expected):
        deadline = time.monotonic() + 120
        last = None
        while time.monotonic() < deadline:
            try:
                last = instance.query(f"SELECT count() FROM {ch_table}").strip()
                if last == str(expected):
                    return
            except Exception as e:
                last = str(e)
            time.sleep(1)
        raise AssertionError(
            f"{ch_table} did not reach {expected} rows within 120 seconds, last: {last}"
        )

    def check_replicates(ch_table, remote_name):
        # Doubling the `"` is what PostgreSQL accepts inside a quoted identifier, and the property the
        # fix teaches ClickHouse, so the test has to spell these names the same way.
        quoted = '"' + remote_name.replace('"', '""') + '"'
        cursor.execute(f"DROP TABLE IF EXISTS {quoted}")
        cursor.execute(
            f"CREATE TABLE {quoted} (key integer PRIMARY KEY, value integer)"
        )
        cursor.execute(
            f"INSERT INTO {quoted} SELECT i, i FROM generate_series(0, 49) AS i"
        )
        create_materialized_table(ch_table, as_clickhouse_literal(remote_name))
        # The snapshot load quotes the relation for `SELECT ... FROM ONLY ...`.
        wait_for_rows(ch_table, 50)
        cursor.execute(
            f"INSERT INTO {quoted} SELECT i, i FROM generate_series(50, 99) AS i"
        )
        # Ongoing replication quotes it again, into the publication the consumer subscribes to.
        wait_for_rows(ch_table, 100)

    ch_tables = [
        "pg_inj_name",
        "pg_inj_quote_ctl",
        "pg_inj_backslash_ctl",
        "pg_inj_nul",
    ]
    cols_table = "pg_inj_cols"
    cols_quoted_name_table = 'pg_inj_cols_q"n'
    quoted_name = '"' + cols_quoted_name_table.replace('"', '""') + '"'
    outer_table = "pg_inj_outer"
    target_table = "pg_inj_target"
    single_table = "pg_inj_single"
    try:
        cursor.execute("DROP TABLE IF EXISTS injected_marker")

        # 1. Injection through the remote table name.
        payload = 'a"; CREATE TABLE injected_marker(x integer); --'
        create_materialized_table(ch_tables[0], as_clickhouse_literal(payload))
        assert marker_count() == 0, (
            "the remote table name was executed as SQL by PostgreSQL: the publication statement was "
            "built with an identifier quoter that escapes a quote with a backslash"
        )

        # 2. Control: a remote table whose name contains a double quote still replicates, so the fix
        #    escapes such a name rather than rejecting it.
        check_replicates(ch_tables[1], 'ctl_quote_a"b')

        # 3. Control: a remote table whose name contains a backslash replicates, so the backslash
        #    reaches PostgreSQL literally instead of being doubled into a different relation name.
        check_replicates(ch_tables[2], "ctl_backslash_a\\b")

        # 4. A NUL in the remote table name creates nothing. `\0` below is a ClickHouse escape
        #    sequence, so the name really carries a NUL; with the quote doubled the statement always
        #    ends inside an open identifier, whatever libpq does with the NUL.
        create_materialized_table(
            ch_tables[3], 'nul_a\\0"; CREATE TABLE injected_marker(x integer); --'
        )
        assert (
            marker_count() == 0
        ), "a remote table name containing a NUL byte reached PostgreSQL as executable SQL"

        # 5. `getTableAllowedColumns` re-parses the quoted `materialized_postgresql_tables_list`, so a
        #    requested column named `a"b` has to survive the doubling instead of collapsing onto `ab`,
        #    which is a different real column here.
        cursor.execute(f'DROP TABLE IF EXISTS "{cols_table}"')
        cursor.execute(
            f'CREATE TABLE "{cols_table}" (key integer PRIMARY KEY, "a""b" integer, ab integer)'
        )
        cursor.execute(
            f'INSERT INTO "{cols_table}" SELECT i, 100 + i, 900 + i FROM generate_series(0, 4) AS i'
        )
        pg_manager.create_materialized_db(
            ip=ip,
            port=port,
            settings=[
                f"materialized_postgresql_tables_list = '{cols_table}(key, a\"b)'",
                "materialized_postgresql_backoff_min_ms = 100",
                "materialized_postgresql_backoff_max_ms = 100",
            ],
        )
        assert_nested_table_is_created(instance, cols_table)
        wait_for_rows(f"`test_database`.`{cols_table}`", 5)

        replicated = instance.query(
            "SELECT name FROM system.columns WHERE database = 'test_database'"
            f" AND table = '{cols_table}'"
        ).splitlines()
        assert 'a"b' in replicated, (
            'the column named a"b is missing, so the allowed-columns list did not carry the name '
            f"through: {replicated}"
        )
        assert "ab" not in replicated, (
            'the column named ab was replicated instead of a"b: the allowed-columns list dropped the '
            f"identifier delimiters and both names collapsed onto ab: {replicated}"
        )
        assert instance.query(
            f'SELECT key, `a"b` FROM `test_database`.`{cols_table}` ORDER BY key'
        ) == "".join(f"{i}\t{100 + i}\n" for i in range(5))

        # 6. The same allowed-columns list is keyed by the table, and the list is written with the
        #    relation name quoted, so the lookup has to use that spelling too. Resolving to "no
        #    restriction" is not a safe default: the nested table would take `extra` while the
        #    publication keeps the requested subset, and a Relation message short of a column without a
        #    default makes the consumer drop the table from replication.
        pg_manager.drop_materialized_db()
        cursor.execute(f"DROP TABLE IF EXISTS {quoted_name}")
        cursor.execute(
            f"CREATE TABLE {quoted_name} "
            "(key integer PRIMARY KEY, val integer, extra integer NOT NULL)"
        )
        cursor.execute(
            f"INSERT INTO {quoted_name} SELECT i, 100 + i, 900 + i FROM generate_series(0, 4) AS i"
        )
        pg_manager.create_materialized_db(
            ip=ip,
            port=port,
            settings=[
                f"materialized_postgresql_tables_list = '{cols_quoted_name_table}(key, val)'",
                "materialized_postgresql_backoff_min_ms = 100",
                "materialized_postgresql_backoff_max_ms = 100",
            ],
        )
        assert_nested_table_is_created(instance, cols_quoted_name_table)
        wait_for_rows(f"`test_database`.`{cols_quoted_name_table}`", 5)

        replicated = sorted(
            instance.query(
                "SELECT name FROM system.columns WHERE database = 'test_database'"
                f" AND table = '{cols_quoted_name_table}'"
            ).splitlines()
        )
        assert replicated == ["_sign", "_version", "key", "val"], (
            "the requested column subset was not applied to a relation whose name carries a quote, so "
            f"the nested table does not match the publication: {replicated}"
        )

        cursor.execute(f"INSERT INTO {quoted_name} VALUES (5, 105, 905)")
        # Ongoing replication is where a nested table wider than the publication stops: the snapshot
        # rows are already there, and the row inserted afterwards is the one that never arrives.
        wait_for_rows(f"`test_database`.`{cols_quoted_name_table}`", 6)

        # 7. A requested column can be spelled exactly like another listed relation, so the lookup has to
        #    compare whole elements of the list rather than any occurrence of the name. Here pg_inj_outer
        #    asks for a column named pg_inj_target, and it is listed before pg_inj_target's own element.
        #    Plain names, no schema setting: this shape needs no quote and no non-default setting.
        pg_manager.drop_materialized_db()
        cursor.execute(f'DROP TABLE IF EXISTS "{outer_table}"')
        cursor.execute(f'DROP TABLE IF EXISTS "{target_table}"')
        cursor.execute(
            f'CREATE TABLE "{outer_table}" (key integer PRIMARY KEY, '
            f'"{target_table}" integer, extra integer, not_requested integer)'
        )
        cursor.execute(
            f'CREATE TABLE "{target_table}" '
            "(key integer PRIMARY KEY, val integer, extra integer NOT NULL)"
        )
        cursor.execute(
            f'INSERT INTO "{outer_table}" SELECT i, 200 + i, 800 + i, 700 + i'
            " FROM generate_series(0, 4) AS i"
        )
        cursor.execute(
            f'INSERT INTO "{target_table}" SELECT i, 100 + i, 900 + i FROM generate_series(0, 4) AS i'
        )
        pg_manager.create_materialized_db(
            ip=ip,
            port=port,
            settings=[
                "materialized_postgresql_tables_list = "
                f"'{outer_table}(key, {target_table}, extra), {target_table}(key, val)'",
                "materialized_postgresql_backoff_min_ms = 100",
                "materialized_postgresql_backoff_max_ms = 100",
            ],
        )
        assert_nested_table_is_created(instance, outer_table)
        assert_nested_table_is_created(instance, target_table)
        wait_for_rows(f"`test_database`.`{target_table}`", 5)

        # The element carrying the colliding column keeps its own subset, which a scan that steps over
        # too much would lose: not_requested exists in PostgreSQL and is not in the list.
        replicated = sorted(
            instance.query(
                "SELECT name FROM system.columns WHERE database = 'test_database'"
                f" AND table = '{outer_table}'"
            ).splitlines()
        )
        assert replicated == ["_sign", "_version", "extra", "key", "pg_inj_target"], (
            "the column subset requested for the element that carries the colliding column was "
            f"not applied: {replicated}"
        )

        replicated = sorted(
            instance.query(
                "SELECT name FROM system.columns WHERE database = 'test_database'"
                f" AND table = '{target_table}'"
            ).splitlines()
        )
        assert replicated == ["_sign", "_version", "key", "val"], (
            f"the column subset requested for {target_table} was not applied: the column of the same "
            f"name in an earlier element was matched instead of the relation: {replicated}"
        )

        cursor.execute(f'INSERT INTO "{target_table}" VALUES (5, 105, 905)')
        wait_for_rows(f"`test_database`.`{target_table}`", 6)

        # 8. A subset that names one column keeps both brackets in a single element of the setting, so
        #    the closing bracket is part of that element rather than of a later one. Quoted along with
        #    the column name it becomes `"t"("a""b)"`, which PostgreSQL rejects when the publication is
        #    created, and nothing replicates at all.
        pg_manager.drop_materialized_db()
        cursor.execute(f'DROP TABLE IF EXISTS "{single_table}"')
        cursor.execute(
            f'CREATE TABLE "{single_table}" ("a""b" integer PRIMARY KEY, extra integer NOT NULL)'
        )
        cursor.execute(
            f'INSERT INTO "{single_table}" SELECT i, 900 + i FROM generate_series(0, 4) AS i'
        )
        pg_manager.create_materialized_db(
            ip=ip,
            port=port,
            settings=[
                f"materialized_postgresql_tables_list = '{single_table}(a\"b)'",
                "materialized_postgresql_backoff_min_ms = 100",
                "materialized_postgresql_backoff_max_ms = 100",
            ],
        )
        assert_nested_table_is_created(instance, single_table)
        wait_for_rows(f"`test_database`.`{single_table}`", 5)

        replicated = sorted(
            instance.query(
                "SELECT name FROM system.columns WHERE database = 'test_database'"
                f" AND table = '{single_table}'"
            ).splitlines()
        )
        assert replicated == ["_sign", "_version", 'a"b'], (
            "the single-column subset was not applied to the nested table, so the requested column "
            f"list did not survive quoting: {replicated}"
        )

        cursor.execute(f'INSERT INTO "{single_table}" VALUES (5, 905)')
        wait_for_rows(f"`test_database`.`{single_table}`", 6)
    finally:
        for ch_table in ch_tables:
            instance.query(f"DROP TABLE IF EXISTS {ch_table} SYNC")
        pg_manager.drop_materialized_db()
        cursor.execute(f'DROP TABLE IF EXISTS "{cols_table}"')
        cursor.execute(f"DROP TABLE IF EXISTS {quoted_name}")
        cursor.execute(f'DROP TABLE IF EXISTS "{outer_table}"')
        cursor.execute(f'DROP TABLE IF EXISTS "{target_table}"')
        cursor.execute(f'DROP TABLE IF EXISTS "{single_table}"')
        cursor.execute("DROP TABLE IF EXISTS injected_marker")


def wait_for_replicated_rows(ch_table, expected):
    deadline = time.monotonic() + 120
    last = None
    while time.monotonic() < deadline:
        try:
            last = instance.query(f"SELECT count() FROM {ch_table}").strip()
            if last == str(expected):
                return
        except Exception as e:
            last = str(e)
        time.sleep(1)
    raise AssertionError(
        f"{ch_table} did not reach {expected} rows within 120 seconds, last: {last}"
    )


def replicated_columns(table):
    return sorted(
        instance.query(
            "SELECT name FROM system.columns WHERE database = 'test_database'"
            f" AND table = '{table}'"
        ).splitlines()
    )


def test_materialized_postgresql_attach_with_mismatched_publication_keeps_columns(
    started_cluster,
):
    # `getTableAllowedColumns` looks a relation up by the quoted spelling `fetchRequiredTables` writes
    # into `materialized_postgresql_tables_list`, and that spelling has to be in place on every path out
    # of it, including the early return taken on attach when the existing publication publishes a
    # different set of tables than the setting lists. Reached with the setting's own spelling instead,
    # the lookup misses and the requested column subset is dropped: the nested table covers columns the
    # publication does not publish, the consumer refuses a table whose attributes no longer match it,
    # and the row inserted below never arrives.
    ip = started_cluster.postgres_ip
    port = started_cluster.postgres_port
    conn = get_postgres_conn(ip=ip, port=port, database=True)
    cursor = conn.cursor()

    restricted = "attach_mismatch_cols"
    unpublished = "attach_mismatch_other"

    try:
        cursor.execute(f"DROP TABLE IF EXISTS {restricted}")
        cursor.execute(f"DROP TABLE IF EXISTS {unpublished}")
        cursor.execute(
            f"CREATE TABLE {restricted} "
            "(key integer PRIMARY KEY, val integer, extra integer NOT NULL)"
        )
        cursor.execute(
            f"CREATE TABLE {unpublished} (key integer PRIMARY KEY, val integer)"
        )
        cursor.execute(
            f"INSERT INTO {restricted} SELECT i, 100 + i, 900 + i FROM generate_series(0, 4) AS i"
        )
        cursor.execute(
            f"INSERT INTO {unpublished} SELECT i, 200 + i FROM generate_series(0, 2) AS i"
        )

        pg_manager.create_materialized_db(
            ip=ip,
            port=port,
            settings=[
                f"materialized_postgresql_tables_list = '{restricted}(key, val), {unpublished}'",
                "materialized_postgresql_backoff_min_ms = 100",
                "materialized_postgresql_backoff_max_ms = 100",
            ],
        )
        assert_nested_table_is_created(instance, restricted)
        wait_for_replicated_rows(f"`test_database`.`{restricted}`", 5)
        assert replicated_columns(restricted) == ["_sign", "_version", "key", "val"]

        # The publication and the setting disagree from here on, which is reachable with a plain
        # `ALTER PUBLICATION` on the PostgreSQL side (or by dropping a listed table there).
        cursor.execute("SELECT pubname FROM pg_publication")
        publications = [row[0] for row in cursor.fetchall()]
        assert (
            len(publications) == 1
        ), f"expected exactly one publication, got {publications}"
        publication = publications[0]

        instance.stop_clickhouse()
        cursor.execute(f"ALTER PUBLICATION {publication} DROP TABLE {unpublished}")
        # Written while the server is down, so it can only arrive through ongoing replication after
        # the restart: the snapshot is not reloaded while the replication slot is intact.
        cursor.execute(f"INSERT INTO {restricted} VALUES (5, 105, 905)")
        instance.start_clickhouse()

        wait_for_replicated_rows(f"`test_database`.`{restricted}`", 6)
        assert replicated_columns(restricted) == ["_sign", "_version", "key", "val"], (
            "the requested column subset was not applied on the attach path whose publication differs "
            "from the tables list"
        )
    finally:
        pg_manager.drop_materialized_db()
        cursor.execute(f"DROP TABLE IF EXISTS {restricted}")
        cursor.execute(f"DROP TABLE IF EXISTS {unpublished}")


def test_materialized_postgresql_tables_list_with_schema_keeps_columns(started_cluster):
    # A schema-qualified element carries a column subset the same way a bare one does, and both halves
    # of the relation are quoted separately (`"schema"."table"`). Looked up by any other spelling the
    # subset is dropped, and the nested table then covers a column the publication does not publish,
    # which stops ongoing replication for that table.
    ip = started_cluster.postgres_ip
    port = started_cluster.postgres_port
    conn = get_postgres_conn(ip=ip, port=port, database=True)
    cursor = conn.cursor()

    schema = "subset_schema"
    table = "subset_cols"
    nested = f"{schema}.{table}"
    try:
        cursor.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cursor.execute(f"CREATE SCHEMA {schema}")
        cursor.execute(
            f"CREATE TABLE {nested} "
            "(key integer PRIMARY KEY, val integer, extra integer NOT NULL)"
        )
        cursor.execute(
            f"INSERT INTO {nested} SELECT i, 100 + i, 900 + i FROM generate_series(0, 4) AS i"
        )

        pg_manager.create_materialized_db(
            ip=ip,
            port=port,
            settings=[
                f"materialized_postgresql_tables_list = '{nested}(key, val)'",
                "materialized_postgresql_tables_list_with_schema = 1",
                "materialized_postgresql_backoff_min_ms = 100",
                "materialized_postgresql_backoff_max_ms = 100",
            ],
        )
        assert_nested_table_is_created(instance, table, schema_name=schema)
        wait_for_replicated_rows(f"`test_database`.`{nested}`", 5)
        assert replicated_columns(nested) == ["_sign", "_version", "key", "val"], (
            "the column subset of a schema-qualified element was not applied: "
            f"{replicated_columns(nested)}"
        )

        cursor.execute(f"INSERT INTO {nested} VALUES (5, 105, 905)")
        wait_for_replicated_rows(f"`test_database`.`{nested}`", 6)
    finally:
        pg_manager.drop_materialized_db()
        cursor.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def test_materialized_postgresql_tables_list_rejects_empty_element(started_cluster):
    # `materialized_postgresql_tables_list` is split on commas without dropping empty tokens, so a
    # doubled comma leaves an element with no bytes while the quoting pass reads that element's last
    # byte. The setting has to be rejected: the database engine parses it in a background task, where
    # an out-of-range read takes the whole server down instead of failing one statement.
    ip = started_cluster.postgres_ip
    port = started_cluster.postgres_port
    conn = get_postgres_conn(ip=ip, port=port, database=True)
    cursor = conn.cursor()

    table = "empty_elem_table"
    database = "empty_elem_database"
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table}")
        cursor.execute(f"CREATE TABLE {table} (key integer PRIMARY KEY, val integer)")

        instance.query(
            f"CREATE DATABASE {database} ENGINE = MaterializedPostgreSQL("
            f"'{ip}:{port}', 'postgres_database', 'postgres', '{pg_pass}') "
            f"SETTINGS materialized_postgresql_tables_list = '{table},,{table}', "
            "materialized_postgresql_backoff_min_ms = 100, "
            "materialized_postgresql_backoff_max_ms = 100"
        )

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if instance.contains_in_log("Empty element in tables list"):
                break
            time.sleep(1)
        else:
            raise AssertionError(
                "the empty element in the tables list was not rejected"
            )

        assert (
            instance.query("SELECT 1").strip() == "1"
        ), "the server did not survive the setting"
    finally:
        instance.query(f"DROP DATABASE IF EXISTS {database} SYNC")
        cursor.execute(f"DROP TABLE IF EXISTS {table}")


def test_materialized_postgresql_legacy_replication_slot_sql_injection(started_cluster):
    # `checkReplicationSlot` bounds the replication slot name to `[a-z0-9_]`, so neither a
    # user-managed slot name nor a generated one can carry a quote into
    # `pg_logical_slot_peek_binary_changes`, `pg_replication_slot_advance` or
    # `pg_drop_replication_slot`. The legacy, schema-blind slot name is not passed through that check:
    # it is `<database>_<remote table>_ch_replication_slot`, and on attach
    # `adoptLegacyReplicationIdentityIfNeeded` looks it up in `pg_replication_slots` as a string
    # literal while the schema-aware slot is missing. The remote table name reaches PostgreSQL as SQL
    # there, executed as the role ClickHouse connects with:
    # https://github.com/ClickHouse/ClickHouse/issues/118954
    ip = started_cluster.postgres_ip
    port = started_cluster.postgres_port
    conn = get_postgres_conn(ip=ip, port=port, database=True)
    cursor = conn.cursor()

    def marker_count():
        cursor.execute(
            "SELECT count(*) FROM pg_tables WHERE tablename = 'injected_marker'"
        )
        return cursor.fetchall()[0][0]

    schema = "slot_inj_schema"
    # The composed slot name is folded by `normalizeReplicationSlot` (lower-cased, `-` mapped to
    # `_`), so the payload closes with `select '` rather than with a `--` comment: the appended
    # `_ch_replication_slot` suffix then lands inside a third statement and the injected statement
    # list stays syntactically complete, which the whole string has to be for any of it to run.
    payload = "t'; create table injected_marker(x integer); select '"
    ch_table = "pg_slot_inj"
    try:
        error = instance.query_and_get_error(
            f"CREATE TABLE {ch_table} (key Int32, value Int32) ENGINE = MaterializedPostgreSQL("
            f"'{ip}:{port}', 'postgres_database', 'any_table', 'postgres', '{pg_pass}') "
            "ORDER BY key SETTINGS materialized_postgresql_replication_slot = 'user''slot'"
        )
        assert "Replication slot can contain lower-case letters" in error, error

        cursor.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cursor.execute(f"CREATE SCHEMA {schema}")
        quoted = f'{schema}."' + payload.replace('"', '""') + '"'
        cursor.execute(f"CREATE TABLE {quoted} (key integer PRIMARY KEY, value integer)")
        cursor.execute(
            f"INSERT INTO {quoted} SELECT i, i FROM generate_series(0, 49) AS i"
        )

        # A non-default schema is what makes the generated slot name differ from the legacy one, so
        # that the attach below looks the legacy name up at all.
        literal = payload.replace("\\", "\\\\").replace("'", "''")
        instance.query(
            f"CREATE TABLE {ch_table} (key Int32, value Int32) ENGINE = MaterializedPostgreSQL("
            f"'{ip}:{port}', 'postgres_database', '{literal}', 'postgres', '{pg_pass}') "
            f"ORDER BY key SETTINGS materialized_postgresql_schema = '{schema}', "
            "materialized_postgresql_backoff_min_ms = 100, "
            "materialized_postgresql_backoff_max_ms = 100"
        )
        wait_for_replicated_rows(ch_table, 50)

        # The schema-aware slot has to be absent for the legacy name to be looked up at all, which is
        # the state of a deployment whose slot was dropped on the PostgreSQL side. Dropping it needs
        # the server down, because PostgreSQL refuses to drop a slot its consumer still holds.
        instance.stop_clickhouse()
        cursor.execute("SELECT slot_name FROM pg_replication_slots")
        slots = [row[0] for row in cursor.fetchall()]
        assert slots, "no replication slot to drop, so the attach path would not look one up"
        deadline = time.monotonic() + 60
        while True:
            try:
                for slot in slots:
                    cursor.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)
        cursor.execute("SELECT slot_name FROM pg_replication_slots")
        assert not cursor.fetchall(), "a replication slot survived, so the lookup is not reached"

        # Written while the server is down, so these rows can only arrive if the attach gets past the
        # legacy lookup and resumes replication.
        cursor.execute(
            f"INSERT INTO {quoted} SELECT i, i FROM generate_series(50, 54) AS i"
        )
        instance.start_clickhouse()

        deadline = time.monotonic() + 180
        keys = None
        while time.monotonic() < deadline:
            if marker_count() != 0:
                break
            try:
                keys = instance.query(f"SELECT uniqExact(key) FROM {ch_table}").strip()
            except Exception as e:
                keys = str(e)
            if keys == "55":
                break
            time.sleep(1)

        assert marker_count() == 0, (
            "the remote table name was executed as SQL by PostgreSQL: the legacy replication slot "
            "name was looked up as a raw string literal"
        )
        assert keys == "55", (
            "replication did not resume after the attach, so the legacy replication slot lookup was "
            f"never reached and the assertion above could not have seen an injection: {keys}"
        )

        # The lookup also has to be observable, otherwise the assertions above would hold just as well
        # for a build that never issues it. This cluster runs PostgreSQL with `log_statement=all`, so
        # the statement it received is on record: the whole slot name inside one literal, with the
        # quote doubled, which is both the proof that the sink was reached and the fix itself.
        composed = f"postgres_database_{payload}_ch_replication_slot".lower().replace(
            "-", "_"
        )
        expected = "slot_name = '" + composed.replace("'", "''") + "'"
        deadline = time.monotonic() + 60
        logged = ""
        while time.monotonic() < deadline:
            logged = started_cluster.exec_in_container(
                started_cluster.postgres_id,
                ["bash", "-c", "cat /postgres/logs/*.log"],
            )
            if expected in logged:
                break
            time.sleep(1)
        assert expected in logged, (
            "PostgreSQL never logged the legacy replication slot lookup carrying the whole name in "
            f"one literal, so the assertions above could not have seen an injection: {expected}"
        )
    finally:
        instance.query(f"DROP TABLE IF EXISTS {ch_table} SYNC")
        cursor.execute("DROP TABLE IF EXISTS injected_marker")
        cursor.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
