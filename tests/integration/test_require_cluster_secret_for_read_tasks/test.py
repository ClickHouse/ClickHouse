import pytest

from helpers.cluster import ClickHouseCluster

# With `require_cluster_secret_for_read_tasks`, a server takes read tasks only from a server
# authenticated with the cluster secret, and does not send them over a cluster without one.

cluster = ClickHouseCluster(__file__)
initiator = cluster.add_instance("initiator", main_configs=["configs/clusters.xml"])
worker = cluster.add_instance(
    "worker", main_configs=["configs/clusters.xml", "configs/require_cluster_secret.xml"]
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def query(cluster_name):
    url = "http://worker:8123/?query=SELECT+1"
    return f"SELECT * FROM urlCluster('{cluster_name}', '{url}', 'LineAsString', 's String')"


def test_with_secret(started_cluster):
    assert initiator.query(query("with_secret")) == "1\n"


def test_worker_refuses_read_tasks_without_secret(started_cluster):
    assert (
        "Read tasks are accepted only from a server authenticated with the cluster secret"
        in initiator.query_and_get_error(query("without_secret"))
    )


def test_initiator_refuses_cluster_without_secret(started_cluster):
    assert "has no secret" in worker.query_and_get_error(query("without_secret"))
