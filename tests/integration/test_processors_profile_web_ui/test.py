"""Executable regression test for the built-in `/processors-profile` page.

The page lists the newest rows of `system.query_log` and profiles the newest one as soon as it
is opened. It must draw the pipeline of the selected query from that query's rows in
`system.processors_profile_log` and never send the logged SQL back to the server: re-planning a
logged query of another user (`EXPLAIN PIPELINE <query text>`) would analyze that user's views
with the privileges of whoever opened the page.

The stateless suite has no JavaScript runtime, so the page is driven by a Node.js harness
(`processors_profile_harness.js`) executed inside the `clickhouse/mysql-js-client` container
(node:22-alpine): it fetches `/processors-profile` from a real server, evaluates the page's
script over a minimal DOM shim against the same server, runs the page's own load and
auto-profile, and asserts what the page sends and which graph it renders.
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
# The common instance config removes `system.processors_profile_log`, which the page reads.
node = cluster.add_instance(
    "node",
    main_configs=["configs/processors_profile_log.xml"],
    # The tasks of a distributed plan log their own rows with the `log_comment` of the query.
    use_make_distributed_plan=False,
)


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


def query_graph(comment):
    """The processors of the query with this `log_comment` and the processors each one feeds."""
    query_id = node.query(
        "SELECT query_id FROM system.query_log "
        f"WHERE type = 'QueryFinish' AND log_comment = '{comment}'"
    ).strip()
    assert query_id and "\n" not in query_id, (comment, query_id)
    rows = [
        json.loads(line)
        for line in node.query(
            "SELECT processor_uniq_id, toString(id) AS id, "
            "arrayMap(x -> toString(x), parent_ids) AS parents "
            "FROM system.processors_profile_log "
            f"WHERE query_id = '{query_id}' FORMAT JSONEachRow"
        ).splitlines()
    ]
    by_id = {row["id"]: row["processor_uniq_id"] for row in rows}
    nodes = sorted({row["processor_uniq_id"] for row in rows})
    edges = sorted(
        {
            (row["processor_uniq_id"], by_id[parent])
            for row in rows
            for parent in row["parents"]
            if parent in by_id
        }
    )
    return nodes, [list(edge) for edge in edges]


def replans_by(user):
    node.query("SYSTEM FLUSH LOGS")
    return int(
        node.query(
            f"SELECT count() FROM system.query_log WHERE user = '{user}' "
            "AND (query ILIKE 'EXPLAIN%' OR position(query, 'attacker_db') > 0)"
        )
    )


def test_processors_profile_web_ui(started_cluster, nodejs_container):
    suffix = uuid.uuid4().hex
    viewer, viewer_password = f"pp_viewer_{suffix}", uuid.uuid4().hex
    attacker, attacker_password = f"pp_attacker_{suffix}", uuid.uuid4().hex
    view = f"attacker_db.probe_{suffix}"

    node.query(f"CREATE USER {viewer} IDENTIFIED BY '{viewer_password}'")
    node.query(f"GRANT SELECT ON *.*, SYSTEM FLUSH LOGS ON *.* TO {viewer}")
    node.query(f"CREATE USER {attacker} IDENTIFIED BY '{attacker_password}'")
    node.query("CREATE DATABASE IF NOT EXISTS attacker_db")
    node.query(f"GRANT SELECT, CREATE VIEW, DROP VIEW ON attacker_db.* TO {attacker}")
    node.query(
        f"CREATE OR REPLACE VIEW {view} AS SELECT number AS v FROM numbers(10)",
        user=attacker,
        password=attacker_password,
    )

    own, noprof, cross = f"pp_own_{suffix}", f"pp_noprof_{suffix}", f"pp_cross_{suffix}"
    node.query(
        "SELECT number % 7 AS k, count() FROM numbers(100000) GROUP BY k ORDER BY k FORMAT Null",
        user=viewer,
        password=viewer_password,
        settings={"log_comment": own, "log_processors_profiles": 1, "max_threads": 2},
    )
    node.query(
        "SELECT sum(number) FROM numbers(1000) FORMAT Null",
        user=viewer,
        password=viewer_password,
        settings={"log_comment": noprof, "log_processors_profiles": 0},
    )
    # The newest query in the log is another user's.
    result = node.query(
        f"SELECT * FROM {view}",
        user=attacker,
        password=attacker_password,
        settings={"log_comment": cross, "log_processors_profiles": 1},
    )
    assert len(result.splitlines()) == 10, result

    node.query("SYSTEM FLUSH LOGS")
    own_nodes, own_edges = query_graph(own)
    cross_nodes, cross_edges = query_graph(cross)
    for nodes, edges in ((own_nodes, own_edges), (cross_nodes, cross_edges)):
        assert len(nodes) >= 2 and len(edges) >= 1, (nodes, edges)
    assert (
        int(
            node.query(
                "SELECT count() FROM system.processors_profile_log WHERE query_id = "
                "(SELECT any(query_id) FROM system.query_log "
                f"WHERE type = 'QueryFinish' AND log_comment = '{noprof}')"
            )
        )
        == 0
    )

    tarstream = io.BytesIO()
    with tarfile.open(fileobj=tarstream, mode="w") as tar:
        tar.add(
            os.path.join(SCRIPT_DIR, "processors_profile_harness.js"),
            arcname="processors_profile_harness.js",
        )
    tarstream.seek(0)
    nodejs_container.put_archive("/usr/app", tarstream)

    url = "http://{}:8123".format(started_cluster.get_instance_ip("node"))
    config = json.dumps(
        {
            "viewer": viewer,
            "password": viewer_password,
            "scenarios": {
                "own": {"comment": own, "nodes": own_nodes, "edges": own_edges},
                "cross": {"comment": cross, "nodes": cross_nodes, "edges": cross_edges},
                "noprof": {"comment": noprof},
            },
        }
    )
    code, (stdout, stderr) = nodejs_container.exec_run(
        ["node", "/usr/app/processors_profile_harness.js", url, config], demux=True
    )
    out = (stdout or b"").decode()
    err = (stderr or b"").decode()
    assert code == 0, "harness failed:\n{}\n{}".format(out, err)
    assert "All scenarios passed" in out

    # The server saw no re-plan by the viewer, and it would see one.
    assert replans_by(viewer) == 0
    node.query(
        f"EXPLAIN PIPELINE SELECT * FROM {view}", user=viewer, password=viewer_password
    )
    assert replans_by(viewer) >= 1
