"""Executable regression test for the Query Profiler panel of the built-in `/jemalloc` page.

The panel looks up the JemallocSample rows of a query by its query ID, which is a free-form
string. The page must pass the ID to the server as a query parameter (`{query_id:String}`)
rather than inside the SQL text, so that an ID with quotes, backslashes or a comment marker is
found as it is and changes nothing else in the query, and it must not put the ID into the
markup or the inline code of the result cards.

The stateless suite has no JavaScript runtime, so the panel is driven by a Node.js harness
(`query_profiler_harness.js`) executed inside the `clickhouse/mysql-js-client` container
(node:22-alpine): it fetches `/jemalloc` from a real server, extracts the panel's functions
from the page script, runs them over a minimal DOM shim against the same server, and asserts
what they send, what they render and which file the Save button downloads.
"""

import io
import json
import os
import tarfile
import uuid

import docker
import pytest

from helpers.cluster import ClickHouseCluster, get_docker_compose_path, run_and_check

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
DOCKER_COMPOSE_PATH = get_docker_compose_path()

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node")


@pytest.fixture(scope="module")
def started_cluster():
    cluster.start()
    try:
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def nodejs_container(started_cluster):
    docker_compose = os.path.join(
        DOCKER_COMPOSE_PATH, "docker_compose_mysql_js_client.yml"
    )
    run_and_check(
        cluster.compose_cmd(
            "--env-file",
            cluster.instances["node"].env_file,
            "-f",
            docker_compose,
            "up",
            "--force-recreate",
            "-d",
            "--no-build",
        )
    )
    yield docker.DockerClient(
        base_url="unix:///var/run/docker.sock",
        version=cluster.docker_api_version,
        timeout=600,
    ).containers.get(cluster.get_instance_docker_id("mysqljs1"))


def jemalloc_sample_counts(suffix):
    node.query("SYSTEM FLUSH LOGS trace_log")
    rows = node.query(
        "SELECT query_id, count() AS samples FROM system.trace_log "
        f"WHERE trace_type = 'JemallocSample' AND position(query_id, '{suffix}') > 0 "
        "GROUP BY query_id FORMAT JSONEachRow"
    )
    return {
        row["query_id"]: int(row["samples"])
        for row in map(json.loads, rows.splitlines())
    }


def test_jemalloc_web_ui_query_profiler(started_cluster, nodejs_container):
    suffix = uuid.uuid4().hex
    plain = f"jemalloc_web_ui_plain_{suffix}"
    special = f'jemalloc_web_ui_{suffix} it\'s "q" <b>&amp; 100%+1 \\n\\t\\\\ end'
    injected = f"jemalloc_web_ui_{suffix}' AND 0 UNION ALL SELECT toInt64(4242424242), toInt64(4242424242) -- tail"

    # jemalloc is disabled in sanitizer builds, so there are no samples to profile there.
    with_samples = not (
        node.is_built_with_sanitizer() or node.is_built_with_llvm_coverage()
    )
    if with_samples:
        for query_id in (plain, special):
            node.query(
                "SELECT number FROM numbers(10000000) ORDER BY number FORMAT Null",
                settings={
                    "jemalloc_enable_profiler": 1,
                    "jemalloc_collect_profile_samples_in_trace_log": 1,
                },
                query_id=query_id,
            )
        counts = jemalloc_sample_counts(suffix)
        for query_id in (plain, special):
            assert (
                counts.get(query_id, 0) > 0
            ), "no JemallocSample rows for {!r}: {}".format(query_id, counts)

    tarstream = io.BytesIO()
    with tarfile.open(fileobj=tarstream, mode="w") as tar:
        tar.add(
            os.path.join(SCRIPT_DIR, "query_profiler_harness.js"),
            arcname="query_profiler_harness.js",
        )
    tarstream.seek(0)
    nodejs_container.put_archive("/usr/app", tarstream)

    url = "http://{}:8123".format(started_cluster.get_instance_ip("node"))
    config = json.dumps(
        {
            "plain": plain,
            "special": special,
            "injected": injected,
            "with_samples": with_samples,
        }
    )
    code, (stdout, stderr) = nodejs_container.exec_run(
        ["node", "/usr/app/query_profiler_harness.js", url, config], demux=True
    )
    out = (stdout or b"").decode()
    err = (stderr or b"").decode()
    assert code == 0, "harness failed:\n{}\n{}".format(out, err)
    assert "All scenarios passed" in out
