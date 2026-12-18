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


def test_gcp_auth_stored_table_with_forbidden_authorization(started_cluster):
    # The `gcp_oauth` client of a stored table adds `Authorization` to every request, so it obeys a reloaded `http_forbid_headers`.
    node = started_cluster.instances["node"]
    resolver_id = started_cluster.get_container_id("resolver")
    forbid_config = "/etc/clickhouse-server/config.d/forbid_authorization.xml"

    def reset_num_requests():
        for port in [80, 22234]:
            started_cluster.exec_in_container(resolver_id, ["curl", "-s", f"http://localhost:{port}/reset"], nothrow=True)

    def get_num_requests():
        return int(started_cluster.exec_in_container(resolver_id, ["curl", "-s", "http://localhost/counter"], nothrow=True))

    node.query("DROP TABLE IF EXISTS s3_table_forbidden_authorization")
    node.query(
        "CREATE TABLE s3_table_forbidden_authorization (line String) "
        "ENGINE = S3(gcs_conn, filename='test.txt', format='LineAsString')"
    )
    try:
        reset_num_requests()
        assert node.query("SELECT * FROM s3_table_forbidden_authorization") == "OK\n"
        assert get_num_requests() > 0

        node.replace_config(
            forbid_config,
            "<clickhouse><http_forbid_headers><header>Authorization</header></http_forbid_headers></clickhouse>",
        )
        node.query("SYSTEM RELOAD CONFIG")
        try:
            reset_num_requests()
            error = node.query_and_get_error("SELECT * FROM s3_table_forbidden_authorization")
            assert 'HTTP header "Authorization" is forbidden' in error, error
            assert get_num_requests() == 0
        finally:
            node.exec_in_container(["rm", "-f", forbid_config])
            node.query("SYSTEM RELOAD CONFIG")

        assert node.query("SELECT * FROM s3_table_forbidden_authorization") == "OK\n"
    finally:
        node.query("DROP TABLE IF EXISTS s3_table_forbidden_authorization")


def test_gcp_auth_stored_table_with_forbidden_authorization_and_format_auto(started_cluster):
    # Detecting the format would send the `Authorization` of `gcp_oauth`, so the table loads with the format unresolved.
    node = started_cluster.instances["node"]
    resolver_id = started_cluster.get_container_id("resolver")
    forbid_config = "/etc/clickhouse-server/config.d/forbid_authorization.xml"

    def reset_num_requests():
        for port in [80, 22234]:
            started_cluster.exec_in_container(resolver_id, ["curl", "-s", f"http://localhost:{port}/reset"], nothrow=True)

    def get_num_requests():
        return int(started_cluster.exec_in_container(resolver_id, ["curl", "-s", "http://localhost/counter"], nothrow=True))

    node.query("DROP TABLE IF EXISTS s3_table_format_auto")
    node.query("DROP NAMED COLLECTION IF EXISTS gcs_conn_format_auto")
    node.query(
        "CREATE NAMED COLLECTION gcs_conn_format_auto AS url = 'http://resolver:22234/test/', http_client = 'gcp_oauth', "
        "service_account = 'my-account', metadata_service = 'resolver', format = 'LineAsString'"
    )
    try:
        node.query("CREATE TABLE s3_table_format_auto (line String) ENGINE = S3(gcs_conn_format_auto, filename = 'test.txt')")
        node.query("ALTER NAMED COLLECTION gcs_conn_format_auto SET format = 'auto'")

        node.replace_config(
            forbid_config,
            "<clickhouse><http_forbid_headers><header>Authorization</header></http_forbid_headers></clickhouse>",
        )
        try:
            reset_num_requests()
            node.restart_clickhouse()
            for attach_again in [False, True]:
                if attach_again:
                    node.query("DETACH TABLE s3_table_format_auto")
                    # Else the format is taken from the cache, without a request.
                    node.query("SYSTEM DROP SCHEMA CACHE FOR S3")
                    node.query("ATTACH TABLE s3_table_format_auto")
                assert node.query("SELECT name FROM system.tables WHERE name = 's3_table_format_auto'") == "s3_table_format_auto\n"
                for query in ["SELECT * FROM s3_table_format_auto", "INSERT INTO s3_table_format_auto VALUES ('x')"]:
                    error = node.query_and_get_error(query)
                    assert 'HTTP header "Authorization" is forbidden' in error, error
            assert get_num_requests() == 0
        finally:
            node.exec_in_container(["rm", "-f", forbid_config])
            node.query("SYSTEM RELOAD CONFIG")
    finally:
        node.query("DROP TABLE IF EXISTS s3_table_format_auto")
        node.query("DROP NAMED COLLECTION IF EXISTS gcs_conn_format_auto")
