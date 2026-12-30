import json
import os
import sys
import typing
import uuid

import pymysql
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

from .http_auth_server import (
    BAD_VALUE_USER_RESPONSES,
    EARLY_HINTS_USER,
    GOOD_PASSWORD,
    JSON_VALUES,
    JSON_VALUES_USER,
    PREFIX_USER,
    PREFIX_USER_PASSWORD,
    PROFILE_USER_RESPONSES,
    RETRY_USER,
    USER_RESPONSES,
)

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml", "configs/mysql.xml"],
    user_configs=["configs/users.xml"],
)
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

# A native protocol client that can send the `ResetSession` packet, shared with the stateless tests.
sys.path.insert(0, os.path.join(SCRIPT_DIR, "../../queries/0_stateless/helpers"))
from native_session_client import NativeSessionClient, expect_error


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


def test_mysql_protocol_basic_auth(started_cluster: ClickHouseCluster):
    conn = pymysql.connections.Connection(host=instance.ip_address, user="good_user", password=GOOD_PASSWORD, port=9004)
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT currentUser()")
        assert cursor.fetchall() == (("good_user",),)
    finally:
        conn.close()

    with pytest.raises(pymysql.err.MySQLError) as exc_info:
        pymysql.connections.Connection(host=instance.ip_address, user="good_user", password="bad_password", port=9004)
    assert exc_info.value.args[0] == 516  # AUTHENTICATION_FAILED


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


def test_json_values_from_auth_response(started_cluster: ClickHouseCluster):
    instance.query(
        f"CREATE USER OR REPLACE {JSON_VALUES_USER} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )
    query_id = f"test_query_{uuid.uuid4().hex}"
    try:
        assert (
            instance.query(
                "SELECT getSetting('max_threads'), getSetting('optimize_move_to_prewhere'), getSetting('auth_str')",
                user=JSON_VALUES_USER,
                password=GOOD_PASSWORD,
                query_id=query_id,
            )
            == "4\tfalse\ttext\n"
        )
        instance.query("SYSTEM FLUSH LOGS")
        query_settings = json.loads(
            instance.query(
                f"SELECT Settings FROM system.query_log WHERE type = 'QueryFinish' AND query_id = '{query_id}' FORMAT JSON"
            )
        )["data"][0]["Settings"]
        for key, (_, dump) in JSON_VALUES.items():
            assert query_settings.get(key) == dump, key
    finally:
        instance.query(f"DROP USER IF EXISTS {JSON_VALUES_USER}")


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


def test_profile_from_auth_response(started_cluster: ClickHouseCluster):
    """A `profile` in the settings of the response switches the profile like `SET profile`:
    it is applied first, and its constraints bind the other settings."""
    instance.query(
        "CREATE SETTINGS PROFILE OR REPLACE auth_profile SETTINGS max_threads = 3, max_block_size = 1234"
    )
    instance.query(
        "CREATE SETTINGS PROFILE OR REPLACE auth_profile_bounded SETTINGS max_threads = 3 MAX 4"
    )
    for user in PROFILE_USER_RESPONSES:
        instance.query(
            f"CREATE USER OR REPLACE {user} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
        )
    query = "SELECT getSetting('max_threads'), getSetting('max_block_size')"
    try:
        for user, expected in [
            ("profile_user", "3\t1234\n"),
            ("profile_and_value_user", "7\t1234\n"),
            ("quoted_profile_user", "3\t1234\n"),
            ("spaced_quoted_profile_user", "3\t1234\n"),
        ]:
            assert instance.query(query, user=user, password=GOOD_PASSWORD) == expected
            assert (
                instance.http_query(query, user=user, password=GOOD_PASSWORD)
                == expected
            )

        user = "bounded_profile_user"
        error = "Setting max_threads shouldn't be greater than 4"
        assert error in instance.query_and_get_error(
            query, user=user, password=GOOD_PASSWORD
        )
        assert error in instance.http_query_and_get_error(
            query, user=user, password=GOOD_PASSWORD
        )

        user = "profile_and_readonly_user"
        query = "SELECT getSetting('max_threads'), getSetting('readonly')"
        assert instance.query(query, user=user, password=GOOD_PASSWORD) == "3\t1\n"
        assert instance.http_query(query, user=user, password=GOOD_PASSWORD) == "3\t1\n"

        for user, profile in [
            ("unknown_profile_user", "no_such_auth_profile"),
            ("unclosed_quote_profile_user", "no_such_quoted_auth_profile"),
        ]:
            for error in [
                instance.query_and_get_error(query, user=user, password=GOOD_PASSWORD),
                instance.http_query_and_get_error(
                    query, user=user, password=GOOD_PASSWORD
                ),
            ]:
                assert "There is no settings profile" in error
                assert profile in error
    finally:
        for user in PROFILE_USER_RESPONSES:
            instance.query(f"DROP USER IF EXISTS {user}")
        instance.query(
            "DROP SETTINGS PROFILE IF EXISTS auth_profile, auth_profile_bounded"
        )


def test_bad_setting_value_from_auth_response(started_cluster: ClickHouseCluster):
    """A value in the settings of the response that cannot be converted rejects the login, even when
    another authentication method of the user accepts the password: skipping the value would drop the
    other settings of the response, like `readonly`."""
    for user in BAD_VALUE_USER_RESPONSES:
        instance.query(
            f"CREATE USER OR REPLACE {user} IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC', "
            f"sha256_password BY '{GOOD_PASSWORD}'"
        )
    query = "SELECT getSetting('max_threads'), getSetting('readonly')"
    try:
        for user in BAD_VALUE_USER_RESPONSES:
            for error in [
                instance.query_and_get_error(query, user=user, password=GOOD_PASSWORD),
                instance.http_query_and_get_error(
                    query, user=user, password=GOOD_PASSWORD
                ),
            ]:
                assert f"{user}: Authentication failed" in error
        for user, value in [
            ("bad_value_and_readonly_user", "'max_threads' to value 'abc'"),
            ("bad_unknown_setting_user", "'zzz_unknown_bad' to value 'UInt64_x'"),
        ]:
            assert instance.contains_in_log(
                f"user: {user}: Authentication failed: .*while setting {value}"
            )
    finally:
        for user in BAD_VALUE_USER_RESPONSES:
            instance.query(f"DROP USER IF EXISTS {user}")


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


def test_reset_session_restores_settings_from_auth_response(started_cluster: ClickHouseCluster):
    # The `ResetSession` packet makes the session again as at login, so the settings that the
    # authentication server returned come back after the session changed them.
    with NativeSessionClient(
        user="test_user_1",
        password=GOOD_PASSWORD,
        database="default",
        host=instance.ip_address,
        port=9000,
    ) as client:
        assert client.value("SELECT toString(getSetting('auth_num'))") == "15"

        client.query("SET auth_num = 99")
        assert client.value("SELECT toString(getSetting('auth_num'))") == "99"

        client.reset_session()
        assert client.value("SELECT toString(getSetting('auth_num'))") == "15"


def test_reset_session_replays_profile_and_preserves_state_on_failure(started_cluster):
    profile = "CREATE SETTINGS PROFILE reset_auth_profile SETTINGS max_block_size = 4242, max_threads = 2 MAX 4"
    instance.query(profile)
    instance.query(
        "CREATE USER reset_profile_user IDENTIFIED WITH HTTP SERVER 'basic_server' SCHEME 'BASIC'"
    )
    instance.query("GRANT CREATE TEMPORARY TABLE ON *.* TO reset_profile_user")
    instance.query("GRANT TABLE ENGINE ON Memory TO reset_profile_user")
    try:
        with NativeSessionClient(
            user="reset_profile_user",
            password=GOOD_PASSWORD,
            database="default",
            host=instance.ip_address,
            port=9000,
        ) as client:
            client.query("SET max_block_size = 1111, auth_num = 99")
            client.reset_session()
            assert client.query(
                "SELECT toString(getSetting('max_block_size')), toString(getSetting('auth_num'))"
            ) == [["4242", "15"]]
            expect_error(
                "SETTING_CONSTRAINT_VIOLATION", client.query, "SET max_threads = 8"
            )

            client.query("SET max_block_size = 2222, param_kept = 'kept'")
            client.query("CREATE TEMPORARY TABLE reset_auth_kept (x String)")
            client.query("INSERT INTO reset_auth_kept VALUES ('kept')")
            instance.query("DROP SETTINGS PROFILE reset_auth_profile")
            expect_error("THERE_IS_NO_PROFILE", client.reset_session)
            assert client.query(
                "SELECT toString(getSetting('max_block_size')), {kept:String}"
            ) == [["2222", "kept"]]
            assert client.value("SELECT x FROM reset_auth_kept") == "kept"

            instance.query(profile)
            client.reset_session()
            assert (
                client.value("SELECT toString(getSetting('max_block_size'))") == "4242"
            )
            expect_error(
                "UNKNOWN_QUERY_PARAMETER", client.query, "SELECT {kept:String}"
            )
            expect_error("UNKNOWN_TABLE", client.query, "SELECT x FROM reset_auth_kept")
    finally:
        instance.query("DROP USER IF EXISTS reset_profile_user")
        instance.query("DROP SETTINGS PROFILE IF EXISTS reset_auth_profile")
