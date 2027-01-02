#!/usr/bin/env python3
# Regression test for the AWS-SDK 301 redirect SSRF: a malicious/compromised
# S3-compatible endpoint returns 301 Moved Permanently with a Location header (or
# <Endpoint> XML) pointing at an arbitrary host. Client::doRequest must validate
# that target against RemoteHostFilter (like the Poco 307 path already does) instead of
# blindly following it. Without the fix the s3() query reaches the disallowed host
# (SSRF to internal services / cloud metadata); with the fix it fails with UNACCEPTABLE_URL.
import logging
import os
import time

import pytest

from helpers.cluster import ClickHouseCluster


def run_endpoint(cluster):
    logging.info("Starting custom S3 endpoint")
    container_id = cluster.get_container_id("resolver")
    current_dir = os.path.dirname(__file__)
    cluster.copy_file_to_container(
        container_id,
        os.path.join(current_dir, "s3_endpoint", "endpoint.py"),
        "endpoint.py",
    )
    cluster.exec_in_container(container_id, ["python", "endpoint.py"], detach=True)

    # Wait for S3 endpoint start
    num_attempts = 100
    for attempt in range(num_attempts):
        ping_response = cluster.exec_in_container(
            cluster.get_container_id("resolver"),
            ["curl", "-s", "http://resolver:8080/"],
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
            break

    logging.info("S3 endpoint started")


@pytest.fixture(scope="module")
def cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node",
            main_configs=["configs/config.xml"],
            with_minio=True,
        )
        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        cluster.instances["node"].append_hosts(
            "redirected", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "unreachable", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "bucket.s3.resolver", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "virtual.s3.resolver", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "s3.resolver", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "s3.amazonaws.com", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "scoped.s3.resolver", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "bucketpolicy", cluster.get_instance_ip("resolver")
        )
        cluster.instances["node"].append_hosts(
            "s3.me-south-1.amazonaws.com", cluster.get_instance_ip("resolver")
        )
        run_endpoint(cluster)

        yield cluster
    finally:
        cluster.shutdown()


def _followed(cluster):
    return cluster.exec_in_container(
        cluster.get_container_id("resolver"),
        ["curl", "-s", "http://resolver:8080/followed"],
        nothrow=True,
    )


def _initial_requests(cluster, bucket):
    return cluster.exec_in_container(
        cluster.get_container_id("resolver"),
        ["curl", "-s", f"http://resolver:8080/initial_requests/{bucket}"],
        nothrow=True,
    )


@pytest.mark.parametrize("bucket", ["bucket", "virtual", "path_style", "region", "fragment"])
def test_301_redirect_target_is_host_filtered(cluster, bucket):
    node = cluster.instances["node"]

    # The endpoint is allow-listed, but the host used by the retry is not. For the
    # virtual-hosted case, the attacker-controlled redirect host is allow-listed while
    # the AWS SDK rebuilds the actual retry host from the original request bucket. For a
    # bucket that is not a valid host label, the bucket-prefixed host is allow-listed, while
    # the AWS SDK sends the retry path-style to the denied redirect endpoint. With a region
    # hint in the 301 response, the AWS SDK retries to the denied host on its own.
    # The `fragment` authority `<denied IP>#s3.amazonaws.com` matches the allow-listed regexp as
    # a whole, but the transport parses its host as the denied IP, which must be checked instead.
    # NOSIGN keeps the request anonymous so it reaches the redirect rather than being refused by the
    # server-managed S3 credential restriction (this test is about the host filter, not credentials).
    error = node.query_and_get_error(
        f"SELECT * FROM s3('http://resolver:8080/{bucket}/key', NOSIGN, 'TSV', 'x String')"
    )
    assert "not allowed in configuration file" in error, (
        "expected RemoteHostFilter to reject the 301 redirect target, got: " + error
    )

    # And the server must not have sent a single request to the disallowed target.
    assert _followed(cluster) == "NO", "ClickHouse followed the 301 to a disallowed host (SSRF)"


def test_301_redirect_keeps_bucket_policy(cluster):
    node = cluster.instances["node"]

    # Only bucket `scoped` is allowed on `bucketpolicy`. A retry of the virtual-hosted request for bucket
    # `scoped` and key `secret/key` to `bucketpolicy` with the original path would address bucket `secret`
    # path-style, so the request bucket must not authorize that destination. The S3 client does not follow
    # a redirect with a region hint to a host that is not allowed as a whole, so the query fails with
    # whatever the endpoint answers otherwise, and nothing must reach `bucketpolicy`.
    node.query_and_get_error(
        "SELECT * FROM s3('http://scoped.s3.resolver:8080/secret/key', NOSIGN, 'TSV', 'x String') "
        "SETTINGS s3_max_redirects = 0"
    )
    assert _followed(cluster) == "NO", "ClickHouse addressed a bucket forbidden by <s3_bucket>"


def test_illegal_location_constraint_uses_cached_region(cluster):
    node = cluster.instances["node"]
    table = "s3_opt_in_region"
    node.query(f"DROP TABLE IF EXISTS {table}")
    node.query(
        f"CREATE TABLE {table} (x UInt8) "
        "ENGINE = S3('http://s3.amazonaws.com:8080/opt-in-region/key.csv', NOSIGN, 'CSV')"
    )
    try:
        for max_redirects in (1, 0):
            node.query(
                f"INSERT INTO {table} SELECT 1 "
                f"SETTINGS s3_truncate_on_insert=1, s3_max_redirects={max_redirects}"
            )
    finally:
        node.query(f"DROP TABLE {table}")


def test_head_redirect_is_cached_after_list_access_denied(cluster):
    node = cluster.instances["node"]
    table = "s3_head_redirect_cache"
    node.query(f"DROP TABLE IF EXISTS {table}")
    node.query(
        f"CREATE TABLE {table} (x UInt8) "
        "ENGINE = S3('http://resolver:8080/head/key.csv', NOSIGN, 'CSV')"
    )
    try:
        error = node.query_and_get_error(f"SELECT * FROM {table}")
        assert "AccessDenied" in error
        assert node.query(f"SELECT * FROM {table}") == "1\n"
    finally:
        node.query(f"DROP TABLE {table}")


def test_head_redirect_is_not_cached_after_network_error(cluster):
    node = cluster.instances["node"]
    table = "s3_head_redirect_network_error"
    node.query(f"DROP TABLE IF EXISTS {table}")
    node.query(
        f"CREATE TABLE {table} (x UInt8) "
        "ENGINE = S3('http://resolver:8080/network/key.csv', NOSIGN, 'CSV')"
    )
    try:
        for _ in range(2):
            assert node.query_and_get_error(f"SELECT * FROM {table}")
        assert _initial_requests(cluster, "network") == "4"
    finally:
        node.query(f"DROP TABLE {table}")
