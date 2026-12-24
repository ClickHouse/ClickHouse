#!/usr/bin/env python3

import os
import uuid

import pytest
import requests
from kazoo.security import make_digest_acl

import helpers.keeper_utils as keeper_utils
from helpers.cluster import (
    ClickHouseCluster,
    ClickHouseInstance,
    get_docker_compose_path,
    run_and_check,
)

cluster = ClickHouseCluster(__file__)
CONFIG_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), "configs")

# Disable `with_remote_database_disk` as the test does not use the default Keeper.
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/enable_keeper1.xml"],
    stay_alive=True,
    with_remote_database_disk=False,
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/enable_keeper2.xml"],
    stay_alive=True,
    with_remote_database_disk=False,
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/enable_keeper3.xml"],
    stay_alive=True,
    with_remote_database_disk=False,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start(connection_timeout=450.0)
        yield cluster
    finally:
        cluster.shutdown()


def test_http_commands_basic_responses(started_cluster):
    leader = keeper_utils.get_leader(cluster, [node1, node2, node3])
    response = requests.get(
        "http://{host}:{port}/api/v1/commands?command=conf".format(
            host=leader.ip_address, port=9182
        )
    )
    assert response.status_code == 200

    command_data = response.json()
    assert command_data["result"] == keeper_utils.send_4lw_cmd(cluster, leader, "conf")

    follower = keeper_utils.get_any_follower(cluster, [node1, node2, node3])
    response = requests.get(
        "http://{host}:{port}/api/v1/commands?command=conf".format(
            host=follower.ip_address, port=9182
        )
    )
    assert response.status_code == 200

    command_data = response.json()
    assert command_data["result"] == keeper_utils.send_4lw_cmd(
        cluster, follower, "conf"
    )


def test_http_commands_cli_response(started_cluster):
    leader: ClickHouseInstance = keeper_utils.get_leader(cluster, [node1, node2, node3])
    response = requests.get(
        # create 'foo' 'bar'
        "http://{host}:{port}/api/v1/commands?command=create+%27foo%27+%27bar%27".format(
            host=leader.ip_address, port=9182
        )
    )
    assert response.status_code == 200
    assert "cwd" not in response.json()

    with keeper_utils.KeeperClient.from_cluster(
        cluster, keeper_ip=leader.ip_address, port=9181
    ) as client:
        assert client.get("foo") == "bar"
        client.rm("foo")


def test_http_commands_cd_returns_cwd(started_cluster):
    leader: ClickHouseInstance = keeper_utils.get_leader(cluster, [node1, node2, node3])
    prefix = str(uuid.uuid4())
    dirname = f"{prefix}_dir"
    spaced = f"{prefix} space node"

    create_dir = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": f"create '{dirname}' _", "cwd": "/"},
    )
    assert create_dir.status_code == 200
    assert create_dir.json() == {"result": ""}

    create_spaced = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": f"create '/{dirname}/{spaced}' _", "cwd": "/"},
    )
    assert create_spaced.status_code == 200
    assert create_spaced.json() == {"result": ""}

    cd_ok = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": f"cd '{dirname}'", "cwd": "/"},
    )
    assert cd_ok.status_code == 200
    assert cd_ok.json()["cwd"] == f"/{dirname}"
    assert cd_ok.json()["result"] == ""

    # Quoted path with a space — parsed by backend parseKeeperArg
    cd_space = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": f"cd '/{dirname}/{spaced}'", "cwd": "/"},
    )
    assert cd_space.status_code == 200
    assert cd_space.json()["cwd"] == f"/{dirname}/{spaced}"

    cd_missing = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": "cd /does_not_exist_cd_cwd", "cwd": f"/{dirname}"},
    )
    assert cd_missing.status_code == 200
    body = cd_missing.json()
    assert "cwd" not in body  # unchanged on failure
    assert body["result"] == 'Path "/does_not_exist_cd_cwd" does not exist\n'

    with keeper_utils.KeeperClient.from_cluster(
        cluster, keeper_ip=leader.ip_address, port=9181
    ) as client:
        client.rmr(dirname)


def test_http_commands_no_host_path_leak_via_proc_cwd(started_cluster):
    leader: ClickHouseInstance = keeper_utils.get_leader(cluster, [node1, node2, node3])
    response = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": "cd foo", "cwd": "/proc/self/cwd"},
    )
    assert response.status_code == 200
    assert "/proc/self/cwd/foo" in response.json()["result"]
    assert "does not exist" in response.json()["result"]


def test_http_commands_rejects_invalid_cwd(started_cluster):
    leader: ClickHouseInstance = keeper_utils.get_leader(cluster, [node1, node2, node3])

    empty_cwd_response = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": "ls", "cwd": ""},
    )
    assert empty_cwd_response.status_code == 200

    empty_cwd_cd = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": "cd foo", "cwd": ""},
    )
    assert empty_cwd_cd.status_code == 200
    # `cd` prints the resolved znode in quotes.
    assert '"/foo"' in empty_cwd_cd.json()["result"]

    for invalid_cwd in ("..", "relative/path"):
        response = requests.get(
            "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
            params={"command": "ls", "cwd": invalid_cwd},
        )
        assert response.status_code == 400
        assert response.json()["message"] == "Invalid cwd: must be an absolute path starting with '/'."

    complete_response = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"complete": "ls", "cwd": ".."},
    )
    assert complete_response.status_code == 400
    assert complete_response.json()["message"] == "Invalid cwd: must be an absolute path starting with '/'."


def check_completions(url, dirname):
    def query(**params):
        response = requests.get(url, params=params, timeout=10)
        assert response.status_code == 200, response.text
        return response.json()

    def complete(prefix, **params):
        return query(complete=prefix, **params)

    def create(name, value="_"):
        escaped = name.replace("\\", "\\\\").replace("'", "\\'")
        assert query(command=f"create '/{escaped}' {value}") == {"result": ""}

    commands = complete("")["completions"]
    assert commands == sorted(commands)
    assert {"ls", "create", "get", "rmr", "cd", "help", "ruok", "mntr", "conf", "srvr"} <= set(commands)
    assert complete("  ") == {"completions": commands, "replace_start": 2}
    assert complete("cre", command="ruok") == {
        "completions": ["create"],
        "replace_start": 0,
    }
    assert complete("c", complete_limit=1) == {
        "completions": [],
        "completion_count": sum(name.startswith("c") for name in commands),
        "common_prefix": "c",
        "replace_start": 0,
    }
    assert complete("  cre") == {"completions": ["create"], "replace_start": 2}
    assert complete("ls /does_not_exist/") == {"completions": [], "replace_start": 3}

    create(dirname)
    cwd = f"/{dirname}"
    create(f"{dirname}/alpha")
    create(f"{dirname}/alpha/child")
    create(f"{dirname}/alpine")
    for head in ("create ", "  create ", "create '已有' "):
        assert complete(f"{head}{cwd}/alph") == {
            "completions": [f"{cwd}/alpha/"],
            "replace_start": len(head.encode()),
        }

    # At the limit we still get the full list, including directory suffixes.
    full = {"completions": ["alpha/", "alpine"], "replace_start": 3}
    assert complete("ls ", cwd=cwd) == full
    assert complete("ls ", cwd=cwd, complete_limit=0) == full
    assert complete("ls ", cwd=cwd, complete_limit=2) == full
    assert complete("ls a", cwd=cwd, complete_limit=1) == {
        "completions": [],
        "completion_count": 2,
        "common_prefix": "alp",
        "replace_start": 3,
    }
    for invalid in ("-1", "1x", ""):
        response = requests.get(
            url, params={"complete": "ls ", "complete_limit": invalid}, timeout=10
        )
        assert response.status_code == 400, response.text

    # Apply the returned UTF-8 byte offset exactly as the dashboard does, then
    # execute the completion to check both escaping and tokenization.
    for name, typed, value in (
        ("space node", "space", "space-val"),
        ("back\\slash", "back", "slash-val"),
        ("app;2", "'app", "quoted"),
        ("my node (1)", "'my no", "special"),
        ("it's here", "'it", "apostrophe"),
        ('double"quote', '"dou', "double"),
        ("part--name", "'part", "dashes"),
    ):
        create(f"{dirname}/{name}", value)
        prefix = f"get {cwd}/{typed}"
        body = complete(prefix)
        (match,) = body["completions"]
        head = prefix.encode()[: body["replace_start"]].decode()
        assert query(command=head + match) == {"result": value + "\n"}

    assert complete(f"get {cwd}/my\\ no")["completions"] == []
    assert complete(f"ls {cwd}/")["completions"] == [
        f"{cwd}/alpha/", f"{cwd}/alpine", f"{cwd}/back\\\\slash", f"{cwd}/space\\ node"
    ]
    for name in ("😀one", "😁two"):
        create(f"{dirname}/emoji {name}")
    # The differing code points share leading UTF-8 bytes.
    assert complete("get 'emoji ", cwd=cwd, complete_limit=1) == {
        "completions": [],
        "completion_count": 2,
        "common_prefix": "",
        "replace_start": len("get 'emoji "),
    }


def test_http_commands_complete(started_cluster):
    leader = keeper_utils.get_leader(cluster, [node1, node2, node3])
    dirname = f"{uuid.uuid4()}_comp"
    with keeper_utils.KeeperClient.from_cluster(
        cluster, keeper_ip=leader.ip_address, port=9181
    ) as client:
        try:
            check_completions(f"http://{leader.ip_address}:9182/api/v1/commands", dirname)
        finally:
            if client.exists(dirname):
                client.rmr(dirname)


def test_completion_with_restricted_child(started_cluster):
    leader = keeper_utils.get_leader(cluster, [node1, node2, node3])
    url = f"http://{leader.ip_address}:9182/api/v1/commands"
    zk = keeper_utils.get_fake_zk(cluster, leader.name)
    root = f"/{uuid.uuid4()}_acl"
    try:
        zk.add_auth("digest", "owner:password")
        zk.ensure_path(f"{root}/visible/child")
        zk.create(
            f"{root}/restricted", acl=[make_digest_acl("owner", "password", all=True)]
        )
        zk.create(f"{root}/restricted/child")

        # The parent lists both names. Only the accessible child's stat can
        # contribute a directory suffix, with or without a display limit.
        for prefix, limit, expected in (
            ("ls ", None, ["restricted", "visible/"]),
            ("ls ", 1000, ["restricted", "visible/"]),
            ("ls '", 1000, ["'restricted'", "'visible/"]),
        ):
            response = requests.get(
                url,
                params={"complete": prefix, "cwd": root, "complete_limit": limit},
                timeout=10,
            )
            assert response.status_code == 200, response.text
            assert response.json()["completions"] == expected
    finally:
        if zk.exists(root):
            zk.delete(root, recursive=True)
        zk.stop()
        zk.close()


def test_dashboard_cli(started_cluster):
    # Run the script served by Keeper with the same Node.js image as the Web UI tests.
    script_path = os.path.join(os.path.dirname(__file__), "dashboard_harness.js")
    compose_path = os.path.join(
        get_docker_compose_path(), "docker_compose_mysql_js_client.yml"
    )
    with open(script_path, "rb") as script:
        output = run_and_check(
            cluster.compose_cmd(
                "--env-file",
                node1.env_file,
                "-f",
                compose_path,
                "run",
                "--rm",
                "--no-deps",
                "-T",
                "mysqljs1",
                "node",
                "-",
                f"http://{node1.ip_address}:9182/dashboard",
            ),
            input=script.read(),
        )
    assert "Dashboard CLI checks passed" in output


def test_http_commands_quoted_semicolon_node(started_cluster):
    leader = keeper_utils.get_leader(cluster, [node1, node2, node3])
    prefix = str(uuid.uuid4())
    # create path with semicolon in name — must be quoted for parser
    path = f"{prefix}a;b"
    response = requests.get(
        "http://{host}:{port}/api/v1/commands".format(host=leader.ip_address, port=9182),
        params={"command": f"create '{path}' 'semival'", "cwd": "/"},
    )
    assert response.status_code == 200
    with keeper_utils.KeeperClient.from_cluster(
        cluster, keeper_ip=leader.ip_address, port=9181
    ) as client:
        assert client.get(path) == "semival"
        client.rm(path)


def test_http_commands_without_quorum(started_cluster):
    url = "http://{host}:{port}/api/v1/commands".format(host=node1.ip_address, port=9182)
    # After the restart node1 has no Keeper session, and without quorum it cannot create one.
    node1.restart_clickhouse()
    node2.stop_clickhouse()
    node3.stop_clickhouse()
    try:
        keeper_utils.wait_until_quorum_lost(cluster, node1)
        for prefix in ("", "cre"):
            response = requests.get(url, params={"complete": prefix}, timeout=10)
            assert response.status_code == 200, response.text
            assert "create" in response.json()["completions"]

        response = requests.get(url, params={"command": "ls", "cwd": "relative/path"}, timeout=60)
        assert response.status_code == 400
        assert response.json()["message"] == "Invalid cwd: must be an absolute path starting with '/'."
    finally:
        node2.start_clickhouse()
        node3.start_clickhouse()
        keeper_utils.wait_nodes(cluster, [node1, node2, node3])
