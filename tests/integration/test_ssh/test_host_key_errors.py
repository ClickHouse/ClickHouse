import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=["configs/server.xml", "keys/ssh_host_rsa_key"],
    user_configs=["configs/users.xml"],
    stay_alive=True,
)

CONFIG_PATH = "/etc/clickhouse-server/config.d/server.xml"
KEY_DIR = "/etc/clickhouse-server/config.d"


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def restart_with_host_key(key_path):
    instance.stop_clickhouse()
    instance.exec_in_container(
        ["bash", "-c", f"sed -i 's#<host_rsa_key>.*</host_rsa_key>#<host_rsa_key>{key_path}</host_rsa_key>#' {CONFIG_PATH}"]
    )
    instance.exec_in_container(["bash", "-c", "> /var/log/clickhouse-server/clickhouse-server.log"])
    try:
        instance.start_clickhouse(start_wait_sec=10, retry_start=False)
    except Exception:
        pass


def test_host_key_missing(started_cluster):
    restart_with_host_key(f"{KEY_DIR}/no_such_host_key")

    log = instance.exec_in_container(["bash", "-c", "cat /var/log/clickhouse-server/clickhouse-server*.log || true"])
    assert f"Failed setting host key {KEY_DIR}/no_such_host_key in sshbind: cannot read the file: " in log
    assert "No such file or directory" in log


def test_host_key_not_a_key(started_cluster):
    restart_with_host_key(f"{KEY_DIR}/server.xml")

    log = instance.exec_in_container(["bash", "-c", "cat /var/log/clickhouse-server/clickhouse-server*.log || true"])
    assert f"Failed setting host key {KEY_DIR}/server.xml in sshbind: the file is not a valid private key" in log
