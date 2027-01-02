from pathlib import Path

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.uclient import client, prompt


cluster = ClickHouseCluster(__file__)
# `EXPLAIN` of a distributed plan does not show the plan of the subquery of `IN`.
node = cluster.add_instance("node", use_make_distributed_plan=False)
TMP_DIR = Path(__file__).resolve().parents[3] / "tmp"


def get_client_command(started_cluster, external_users_file):
    return (
        f"{started_cluster.get_client_cmd()} --host {node.ip_address} --port 9000 "
        f"--external --file={external_users_file} --name=users "
        "--structure='id UInt32, name String' --format=CSV "
        "--disable_suggestion --highlight=0"
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def external_users_file(started_cluster):
    TMP_DIR.mkdir(exist_ok=True)
    local_path = TMP_DIR / "external_tables_interactive_mode_users.csv"
    local_path.write_text("1,Alice\n2,Bob\n3,Charlie\n", encoding="utf-8")

    try:
        yield local_path
    finally:
        local_path.unlink(missing_ok=True)


def test_external_tables_interactive_mode(started_cluster, external_users_file):
    command = get_client_command(started_cluster, external_users_file)

    with client(command=command) as interactive_client:
        interactive_client.expect(prompt)

        interactive_client.send("SET max_threads = 3;")
        interactive_client.expect(prompt)

        interactive_client.send("SET max_threads = 4; SELECT * FROM users ORDER BY id;")
        interactive_client.expect("Alice")
        interactive_client.expect("Bob")
        interactive_client.expect("Charlie")
        interactive_client.expect(prompt)

        interactive_client.send("SET max_block_size = 1000;")
        interactive_client.expect(prompt)

        interactive_client.send("SELECT count() FROM users;")
        interactive_client.expect("3")
        interactive_client.expect(prompt)

        interactive_client.send("DESCRIBE TABLE users SETTINGS describe_compact_output = 1;")
        interactive_client.expect("id")
        interactive_client.expect("UInt32")
        interactive_client.expect("name")
        interactive_client.expect("String")
        interactive_client.expect(prompt)

        interactive_client.send(
            "EXPLAIN SELECT * FROM numbers() WHERE number IN (SELECT id FROM users) LIMIT 1;"
        )
        interactive_client.expect("ReadFromMemoryStorage")
        interactive_client.expect(prompt)


def test_external_tables_do_not_shadow_tables_in_other_queries(started_cluster, external_users_file):
    command = get_client_command(started_cluster, external_users_file) + " --param_dst=users"
    node.query("DROP TABLE IF EXISTS default.users SYNC")

    with client(command=command) as interactive_client:
        interactive_client.expect(prompt)

        # The ordinary `users` has one column and the external `users` has two.
        interactive_client.send("CREATE TABLE users (id UInt32) ENGINE = MergeTree ORDER BY id;")
        interactive_client.expect(prompt)

        interactive_client.send("INSERT INTO users VALUES (42);")
        interactive_client.expect(prompt)

        # The query overrides `--param_dst=users`, so `users` is the external source.
        interactive_client.send(
            "CREATE TEMPORARY TABLE {dst:Identifier} AS (SELECT id FROM users) "
            "SETTINGS param_dst='copied_users';"
        )
        interactive_client.expect(prompt)
        assert "Exception" not in interactive_client.before
        interactive_client.send("SELECT arraySort(groupArray(id)) FROM copied_users FORMAT TSV;")
        interactive_client.expect(prompt)
        assert "[1,2,3]" in interactive_client.before

        # The override has expired. Both `EXPLAIN` and `INSERT` must target the ordinary `users`.
        interactive_client.send("EXPLAIN PIPELINE INSERT INTO users SELECT toUInt32(7);")
        interactive_client.expect(prompt)
        assert "Exception" not in interactive_client.before
        assert "ExpressionTransform" in interactive_client.before

        interactive_client.send("INSERT INTO {dst:Identifier} SELECT toUInt32(7);")
        interactive_client.expect(prompt)

        # A qualified destination leaves `users` available as an external source.
        interactive_client.send("INSERT INTO default.users SELECT id FROM users;")
        interactive_client.expect(prompt)
        assert node.query("SELECT id FROM default.users ORDER BY id") == "1\n2\n3\n7\n42\n"

        interactive_client.send("SELECT name FROM users ORDER BY id LIMIT 1;")
        interactive_client.expect("Alice")
        interactive_client.expect(prompt)

        interactive_client.send("DROP TABLE users SYNC;")
        interactive_client.expect(prompt)

    assert node.query("EXISTS TABLE default.users").strip() == "0"


def test_set_query_does_not_read_external_file(started_cluster):
    TMP_DIR.mkdir(exist_ok=True)
    missing_external_users_file = TMP_DIR / "external_tables_interactive_mode_missing_users.csv"
    missing_external_users_file.unlink(missing_ok=True)

    with client(command=get_client_command(started_cluster, missing_external_users_file)) as interactive_client:
        interactive_client.expect(prompt)

        # `SET` does not use external tables, so the file is neither read nor uploaded.
        interactive_client.send("SET max_block_size = 1000;")
        interactive_client.expect(prompt)
        assert "Exception" not in interactive_client.before

        interactive_client.send("SELECT count() FROM users;")
        interactive_client.expect(prompt)
        assert "Exception" in interactive_client.before
        assert "No such file" in interactive_client.before
