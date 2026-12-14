import json
import os
import typing
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

from .http_auth_server import (
    EARLY_HINTS_USER,
    EMPTY_PASSWORD_USER,
    GOOD_PASSWORD,
    PREFIX_USER,
    PREFIX_USER_PASSWORD,
    RETRY_USER,
    USER_RESPONSES,
)

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    user_configs=["configs/users.xml"],
)
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))


def run_echo_server():
    instance.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "http_auth_server.py"),
        "/http_auth_server.py",
    )

    instance.exec_in_container(
        [
            "bash",
            "-c",
            "python3 /http_auth_server.py > /var/log/clickhouse-server/http_auth_server.log 2>&1",
        ],
        detach=True,
        user="root",
    )

    def check_server() -> str:
        return instance.exec_in_container(
            ["curl", "-s", "http://localhost:8000/health"],
            nothrow=True,
        )

    wait_condition(
        check_server,
        lambda response: response == "OK",
        max_attempts=20,
        delay=0.5,
    )


@pytest.fixture(scope="module")
def started_cluster() -> typing.Generator[ClickHouseCluster, None, None]:
    try:
        cluster.start()
        run_echo_server()
        yield cluster
    finally:
        cluster.shutdown()


def test_user_from_config_basic_auth_pass(started_cluster: ClickHouseCluster):
    assert (
        instance.query("SHOW CREATE USER good_user")
        == "CREATE USER good_user IDENTIFIED WITH http SERVER \\'basic_server\\' SCHEME \\'BASIC\\' SETTINGS PROFILE `default`\n"
    )
    assert (
        instance.query(
            "SELECT currentUser()", user="good_user", password="good_password"
        )
        == "good_user\n"
    )


def test_user_create_basic_auth_pass(started_cluster: ClickHouseCluster):
    instance.query(
        "CREATE USER basic_user IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )

    assert (
        instance.query("SHOW CREATE USER basic_user")
        == "CREATE USER basic_user IDENTIFIED WITH http SERVER \\'basic_server\\' SCHEME \\'BASIC\\'\n"
    )
    assert (
        instance.query(
            "SELECT currentUser()", user="basic_user", password=GOOD_PASSWORD
        )
        == "basic_user\n"
    )

    instance.query("DROP USER basic_user")


def test_basic_auth_failed(started_cluster: ClickHouseCluster):
    assert "good_user: Authentication failed" in instance.query_and_get_error(
        "SELECT currentUser()", user="good_user", password="bad_password"
    )


def test_header_failed(started_cluster: ClickHouseCluster):
    for header_name in ["Custom-Header", "CUSTOM-HEADER", "custom-header"]:
        ping_response = instance.exec_in_container(
            [
                "curl",
                "-s",
                "-u",
                "good_user:bad_password",
                "-H",
                f"{header_name}: ok",
                "--data",
                "SELECT 2+2",
                "http://localhost:8123",
            ],
            nothrow=True,
        )
        assert ping_response == "4\n"


def test_empty_password(started_cluster: ClickHouseCluster):
    instance.query(
        f"CREATE USER {EMPTY_PASSWORD_USER} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )

    # The authentication server would accept the empty password, but without a forwarded header it is not asked,
    # so that the user does not become a login without credentials.
    assert (
        f"{EMPTY_PASSWORD_USER}: Authentication failed"
        in instance.query_and_get_error(
            "SELECT currentUser()", user=EMPTY_PASSWORD_USER, password=""
        )
    )

    # A forwarded header can carry the secret instead of the password.
    response = instance.exec_in_container(
        [
            "curl",
            "-s",
            "-u",
            f"{EMPTY_PASSWORD_USER}:",
            "-H",
            "Custom-Header: ok",
            "--data",
            "SELECT currentUser()",
            "http://localhost:8123",
        ],
        nothrow=True,
    )
    assert response == f"{EMPTY_PASSWORD_USER}\n"

    instance.query(f"DROP USER {EMPTY_PASSWORD_USER}")


def test_session_settings_from_auth_response(started_cluster: ClickHouseCluster):
    for user, response in USER_RESPONSES.items():
        query_id = f"test_query_{user}"
        assert (
            instance.query(
                "SELECT currentUser()",
                user=user,
                password="good_password",
                query_id=query_id,
            )
            == f"{user}\n"
        )
        instance.query("SYSTEM FLUSH LOGS")

        res = instance.query(
            f"select Settings from system.query_log where type = 'QueryFinish' and query_id = '{query_id}' FORMAT JSON"
        )

        res = json.loads(res)
        query_settings = res["data"][0]["Settings"]

        if isinstance(response, dict):
            for key, value in response.get("settings", {}).items():
                assert query_settings.get(key) == value


def test_early_hints_before_the_final_response(started_cluster: ClickHouseCluster):
    """The authentication server sends `103 Early Hints` before every final response to this user:
    the client skips it and uses the final response, and the next request on the same connection
    gets its own response."""
    instance.query(
        f"CREATE USER {EARLY_HINTS_USER} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )
    try:
        assert (
            instance.query(
                "SELECT currentUser()", user=EARLY_HINTS_USER, password=GOOD_PASSWORD
            )
            == f"{EARLY_HINTS_USER}\n"
        )
        assert (
            f"{EARLY_HINTS_USER}: Authentication failed"
            in instance.query_and_get_error(
                "SELECT currentUser()", user=EARLY_HINTS_USER, password="bad_password"
            )
        )
        assert (
            instance.query(
                "SELECT currentUser()", user=EARLY_HINTS_USER, password=GOOD_PASSWORD
            )
            == f"{EARLY_HINTS_USER}\n"
        )
    finally:
        instance.query(f"DROP USER {EARLY_HINTS_USER}")


def test_retry_after_rejected_response(started_cluster: ClickHouseCluster):
    """The client rejects the first response to this user, which has too many interim responses,
    and the retry of the request gets the final response."""
    # A new name for every run: the server rejects the first request per name.
    user = f"{RETRY_USER}_{uuid.uuid4().hex}"
    instance.query(
        f"CREATE USER {user} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )
    try:
        assert (
            instance.query("SELECT currentUser()", user=user, password=GOOD_PASSWORD)
            == f"{user}\n"
        )
    finally:
        instance.query(f"DROP USER {user}")


def get_basic_auth_requests() -> int:
    return int(
        instance.exec_in_container(
            ["curl", "-s", "http://localhost:8000/basic_auth_requests"]
        )
    )


def test_user_name_with_colon(started_cluster: ClickHouseCluster):
    """The server splits the credentials at the first colon, so `prefix_user:segment` with the password
    `secret` would be checked as `prefix_user` with the password `segment:secret`."""
    colon_user = f"{PREFIX_USER}:segment"
    instance.query(
        f"CREATE USER {PREFIX_USER} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )
    instance.query(
        f"CREATE USER `{colon_user}` IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC', "
        "sha256_password BY 'local_password'"
    )
    try:
        # The credentials are valid for the prefix user, and a password with a colon is sent as is.
        assert (
            instance.query(
                "SELECT currentUser()", user=PREFIX_USER, password=PREFIX_USER_PASSWORD
            )
            == f"{PREFIX_USER}\n"
        )

        requests_before = get_basic_auth_requests()
        assert "Authentication failed" in instance.query_and_get_error(
            "SELECT currentUser()", user=colon_user, password="secret"
        )
        http_response = instance.exec_in_container(
            [
                "curl",
                "-s",
                "-H",
                f"X-ClickHouse-User: {colon_user}",
                "-H",
                "X-ClickHouse-Key: secret",
                "--data",
                "SELECT currentUser()",
                "http://localhost:8123",
            ],
            nothrow=True,
        )
        assert "Authentication failed" in http_response

        # The other authentication method of the user still works.
        assert (
            instance.query(
                "SELECT currentUser()", user=colon_user, password="local_password"
            )
            == f"{colon_user}\n"
        )

        # The credentials of the colon user are never sent.
        assert get_basic_auth_requests() == requests_before
    finally:
        instance.query(f"DROP USER IF EXISTS {PREFIX_USER}, `{colon_user}`")
