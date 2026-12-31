import logging
import os
import time

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node",
            main_configs=["configs/named_collections.xml"],
            user_configs=["configs/users.xml"],
            with_minio=True,
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        run_gcs_mocks(cluster)

        yield cluster
    finally:
        cluster.shutdown()


TOKEN_PATH = "computeMetadata/v1/instance/service-accounts"
SERVICE_ACCOUNT = "my-account"


def run_gcs_mocks(cluster):
    logging.info("Starting gcs mocks")
    mocks = (
        ("echo.py", "resolver", ["22234"]),
        ("auth.py", "resolver", ["80", TOKEN_PATH, SERVICE_ACCOUNT]),
    )

    for mock_filename, container, args in mocks:
        container_id = cluster.get_container_id(container)
        current_dir = os.path.dirname(__file__)
        cluster.copy_file_to_container(
            container_id,
            os.path.join(current_dir, "gcs_mocks", mock_filename),
            mock_filename,
        )

        cluster.exec_in_container(
            container_id, ["python", mock_filename] + args, detach=True
        )

    # Wait for S3 mocks to start
    for mock_filename, container, args in mocks:
        port = args[0]
        num_attempts = 100
        for attempt in range(num_attempts):
            ping_response = cluster.exec_in_container(
                cluster.get_container_id(container),
                ["curl", "-s", f"http://localhost:{port}/ping"],
                nothrow=True,
            )
            if ping_response != "OK":
                if attempt == num_attempts - 1:
                    assert ping_response == "OK", 'Expected "OK", but got "{}"'.format(
                        ping_response
                    )
                else:
                    time.sleep(1)
            else:
                logging.debug(
                    f"mock {mock_filename} ({port}) answered {ping_response} on attempt {attempt}"
                )
                break

    logging.info("S3 mocks started")


def test_gcp_auth(started_cluster):
    node = started_cluster.instances["node"]

    # Reset mock counters so the test is repeatable
    resolver_id = started_cluster.get_container_id("resolver")
    for port in [80, 22234]:
        started_cluster.exec_in_container(
            resolver_id,
            ["curl", "-s", f"http://localhost:{port}/reset"],
            nothrow=True,
        )

    def get_num_requests():
        count_response = started_cluster.exec_in_container(
            resolver_id,
            ["curl", "-s", "http://localhost/counter"],
            nothrow=True,
        )

        return int(count_response)

    node.query("DROP TABLE IF EXISTS s3_table")
    node.query(
        "CREATE TABLE s3_table (line String) ENGINE = S3(gcs_conn, filename='test.txt', format='LineAsString')"
    )

    assert get_num_requests() == 0
    assert node.query("SELECT * FROM s3_table") == "OK\n"

    # Wait to refresh token
    time.sleep(4)

    assert get_num_requests() == 2
    assert node.query("SELECT * FROM s3_table") == "OK\n"

    assert get_num_requests() == 4
    assert (
        node.query(
            "SELECT * FROM s3(gcs_conn, filename='test.txt', format='LineAsString')"
        )
        == "OK\n"
    )

    with pytest.raises(QueryRuntimeException) as ei:
        node.query(
            "SELECT * FROM s3(gcs_conn_bad, filename='test.txt', format='LineAsString')"
        )

    assert "AUTHENTICATION_FAILED" in ei.value.stderr

def test_gcp_auth_stored_tables_with_forbidden_authorization(started_cluster):
    # The `gcp_oauth` client of a stored table adds `Authorization` to every request, so it obeys `http_forbid_headers` after a reload and a restart.
    node = started_cluster.instances["node"]
    resolver_id = started_cluster.get_container_id("resolver")
    forbid_config = "/etc/clickhouse-server/config.d/forbid_authorization.xml"

    def reset_num_requests():
        for port in [80, 22234]:
            started_cluster.exec_in_container(resolver_id, ["curl", "-s", f"http://localhost:{port}/reset"], nothrow=True)

    def get_num_requests():
        return int(started_cluster.exec_in_container(resolver_id, ["curl", "-s", "http://localhost/counter"], nothrow=True))

    def assert_forbidden(query):
        error = node.query_and_get_error(query)
        assert 'HTTP header "Authorization" is forbidden' in error, error

    node.query("DROP TABLE IF EXISTS gcp_forbidden_format")
    node.query("DROP TABLE IF EXISTS gcp_forbidden_auto")
    node.query("DROP NAMED COLLECTION IF EXISTS gcs_conn_auto")
    node.query(
        "CREATE NAMED COLLECTION gcs_conn_auto AS url = 'http://resolver:22234/test/', http_client = 'gcp_oauth', "
        "service_account = 'my-account', metadata_service = 'resolver', format = 'LineAsString'"
    )
    try:
        node.query("CREATE TABLE gcp_forbidden_format (line String) ENGINE = S3(gcs_conn, filename = 'test.txt', format = 'LineAsString')")
        node.query("CREATE TABLE gcp_forbidden_auto (line String) ENGINE = S3(gcs_conn_auto, filename = 'test.txt')")
        # Then the table detects its format at load.
        node.query("ALTER NAMED COLLECTION gcs_conn_auto SET format = 'auto'")
        reset_num_requests()
        assert node.query("SELECT * FROM gcp_forbidden_format") == "OK\n"
        assert get_num_requests() > 0

        node.replace_config(
            forbid_config,
            "<clickhouse><http_forbid_headers><header>Authorization</header></http_forbid_headers></clickhouse>",
        )
        try:
            node.query("SYSTEM RELOAD CONFIG")
            reset_num_requests()
            assert_forbidden("SELECT * FROM gcp_forbidden_format")
            node.restart_clickhouse()
            for attach_again in [False, True]:
                if attach_again:
                    node.query("DETACH TABLE gcp_forbidden_auto")
                    # Else the format is taken from the cache, without a request.
                    node.query("SYSTEM DROP SCHEMA CACHE FOR S3")
                    node.query("ATTACH TABLE gcp_forbidden_auto")
                assert node.query("SELECT count() FROM system.tables WHERE name = 'gcp_forbidden_auto'") == "1\n"
                assert_forbidden("SELECT * FROM gcp_forbidden_auto")
                assert_forbidden("INSERT INTO gcp_forbidden_auto VALUES ('x')")
            assert get_num_requests() == 0
        finally:
            node.exec_in_container(["rm", "-f", forbid_config])
            node.query("SYSTEM RELOAD CONFIG")

        assert node.query("SELECT * FROM gcp_forbidden_format") == "OK\n"
    finally:
        node.query("DROP TABLE IF EXISTS gcp_forbidden_format")
        node.query("DROP TABLE IF EXISTS gcp_forbidden_auto")
        node.query("DROP NAMED COLLECTION IF EXISTS gcs_conn_auto")


def test_gcp_auth_stored_tables_load_anonymously_when_restricted(started_cluster):
    # A stored table that may not use the server's Google identity is loaded with an anonymous client,
    # also when its named collection has an S3 key pair or a role that `gcp_oauth` leaves unused.
    node = started_cluster.instances["node"]
    # Sorted after `users.xml`, which allows the server's credentials.
    restrict_config = "/etc/clickhouse-server/users.d/zz_restrict_server_credentials.xml"
    tables = {"gcp_restricted_keys": "gcs_conn_keys", "gcp_restricted_role": "gcs_conn_role"}

    # The key pair is accepted by the server, so only an unsigned request is refused below.
    assert (
        node.query("SELECT * FROM s3('http://resolver:22234/test/test.txt', 'unused-key', 'unused-secret', 'LineAsString')")
        == "OK\n"
    )

    try:
        for table, collection in tables.items():
            node.query(f"DROP TABLE IF EXISTS {table}")
            create = f"CREATE TABLE {table} (line String) ENGINE = S3({collection}, filename = 'test.txt', format = 'LineAsString')"
            error = node.query_and_get_error(create, settings={"s3_allow_server_credentials_in_user_queries": 0})
            assert "(ACCESS_DENIED)" in error, error
            node.query(create)

        node.replace_config(
            restrict_config,
            "<clickhouse><profiles><default><s3_allow_server_credentials_in_user_queries>0"
            "</s3_allow_server_credentials_in_user_queries></default></profiles></clickhouse>",
        )
        node.restart_clickhouse()

        for table in tables:
            error = node.query_and_get_error(f"SELECT * FROM {table}")
            assert "HTTP response code: 403" in error and "(S3_ERROR)" in error, error

        assert not node.contains_in_log("attempting to renew with AssumeRole")
        assert node.contains_in_log("Loading this table with an anonymous S3 client: its")
    finally:
        node.exec_in_container(["rm", "-f", restrict_config])
        node.query("SYSTEM RELOAD CONFIG")
        for table in tables:
            node.query(f"DROP TABLE IF EXISTS {table}")
