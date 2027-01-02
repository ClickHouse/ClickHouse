import csv
import socket
import ssl
import time

import pytest
import requests

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/keeper_config.xml",
        "configs/keeper_dynamic.xml",
        "configs/keeper_listeners.xml",
        "configs/ssl_conf.xml",
        "configs/server.crt",
        "configs/server.key",
    ],
    stay_alive=True,
)
node_ttl = cluster.add_instance(
    "node_ttl",
    main_configs=[
        "configs/keeper_config_ttl.xml",
        "configs/keeper_dynamic_ttl.xml",
    ],
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_coordination_settings(node):
    """Query the 'conf' 4-letter command and return settings as a dict."""
    data = keeper_utils.send_4lw_cmd(cluster, node, cmd="conf")
    reader = csv.reader(data.split("\n"), delimiter="=")
    result = {}
    for row in reader:
        if len(row) >= 2:
            result[row[0]] = row[1]
    return result


DYNAMIC_CONFIG_PATH = "/etc/clickhouse-server/config.d/keeper_dynamic.xml"

UPDATED_MAX_REQUEST_SIZE = "10240"
UPDATED_DYNAMIC_CONFIG = f"""
<clickhouse>
    <keeper_server>
        <coordination_settings>
            <snapshot_distance>99999</snapshot_distance>
            <max_requests_batch_size>42</max_requests_batch_size>
            <quorum_reads>true</quorum_reads>
            <max_request_size>{UPDATED_MAX_REQUEST_SIZE}</max_request_size>
        </coordination_settings>
    </keeper_server>
</clickhouse>
"""

SNAPSHOT_VERSION_9_CONFIG = """
<clickhouse>
    <keeper_server>
        <coordination_settings>
            <snapshot_distance>75</snapshot_distance>
            <write_snapshot_version>9</write_snapshot_version>
        </coordination_settings>
    </keeper_server>
</clickhouse>
"""

SNAPSHOT_VERSION_INVALID_CONFIG = """
<clickhouse>
    <keeper_server>
        <coordination_settings>
            <snapshot_distance>75</snapshot_distance>
            <write_snapshot_version>3</write_snapshot_version>
        </coordination_settings>
    </keeper_server>
</clickhouse>
"""


def wait_for_setting(node, name, expected):
    """Poll the 'conf' 4-letter command until the setting reaches the expected
    value (the config reloader picks up file changes with a small delay)."""
    settings = {}
    for _ in range(30):
        time.sleep(1)
        settings = get_coordination_settings(node)
        if settings.get(name) == expected:
            return settings
    assert False, (
        f"{name} did not change to {expected} after config reload; "
        f"current value: {settings.get(name)}"
    )


def test_dynamic_settings_hot_reload(started_cluster):
    """Verify that settings marked as HOT_RELOAD are updated after config
    reload, while non-reloadable settings remain unchanged."""

    keeper_utils.wait_until_connected(cluster, node)

    # 1. Check initial values via the 'conf' 4-letter command.
    settings = get_coordination_settings(node)
    assert settings["max_requests_batch_size"] == "100"
    assert settings["quorum_reads"] == "false"
    assert settings["snapshot_distance"] == "75"

    # 2. Replace the config file in-place.  ClickHouse picks up config
    #    changes automatically (ConfigReloader), so no restart is needed.
    with node.with_replace_config(DYNAMIC_CONFIG_PATH, UPDATED_DYNAMIC_CONFIG, reload_after=True):
        # 3. Wait for the config reload to take effect.
        for _ in range(30):
            time.sleep(1)
            settings = get_coordination_settings(node)
            if settings.get("max_requests_batch_size") == "42":
                break
        else:
            assert False, (
                "max_requests_batch_size did not change to 42 after config reload; "
                f"current value: {settings.get('max_requests_batch_size')}"
            )

        # 4. Verify the other HOT_RELOAD setting changed too.
        assert settings["quorum_reads"] == "true"

        # 5. Verify that a non-HOT_RELOAD setting was NOT updated.
        assert settings["snapshot_distance"] == "75", (
            "snapshot_distance should not change via hot reload, "
            f"but got {settings['snapshot_distance']}"
        )


def test_max_request_size_hot_reload(started_cluster):
    """Start with max_request_size=0 (unlimited), write a large node,
    hot-reload to a small limit, verify that large writes are rejected."""

    keeper_utils.wait_until_connected(cluster, node)

    # 1. Initially max_request_size is 0 (unlimited) — large writes work.
    settings = get_coordination_settings(node)
    assert settings["max_request_size"] == "0"

    node.query(
        "INSERT INTO system.zookeeper (name, path, value) "
        "VALUES ('big_before', '/test_max_req', repeat('x', 3000))"
    )

    # 2. Reload config with a small max_request_size
    with node.with_replace_config(DYNAMIC_CONFIG_PATH, UPDATED_DYNAMIC_CONFIG, reload_after=True):
        for _ in range(30):
            time.sleep(1)
            settings = get_coordination_settings(node)
            if settings.get("max_request_size") == UPDATED_MAX_REQUEST_SIZE:
                break
        else:
            assert False, (
                "max_request_size hasn't been updated after config reload; "
                f"current value: {settings.get('max_request_size')}"
            )

        # 3. A large write should now be rejected. `Connection loss`, `Operation timeout`
        # and `exceeds limit` are valid client surfaces of the connection-level rejection.
        with pytest.raises(Exception, match=r"exceeds limit|Connection loss|Operation timeout"):
            node.query(
                "INSERT INTO system.zookeeper (name, path, value) "
                "SELECT number::String, '/test_max_req', repeat('x', 3000) "
                "FROM numbers(100)"
            )

        # 4. A fresh session learns the advertised limit at connect, so after a
        # restart the rejection is client-side and deterministic (`exceeds limit`).
        node.restart_clickhouse()
        keeper_utils.wait_until_connected(cluster, node)
        with pytest.raises(Exception, match="exceeds limit"):
            node.query(
                "INSERT INTO system.zookeeper (name, path, value) "
                "SELECT number::String, '/test_max_req', repeat('x', 3000) "
                "FROM numbers(100)"
            )


SNAPSHOT_DIR = "/var/lib/clickhouse/coordination/snapshots"

UPDATED_SNAPSHOT_VERSION_CONFIG = """
<clickhouse>
    <keeper_server>
        <coordination_settings>
            <snapshot_distance>75</snapshot_distance>
            <max_requests_batch_size>100</max_requests_batch_size>
            <quorum_reads>false</quorum_reads>
            <write_snapshot_version>9</write_snapshot_version>
        </coordination_settings>
    </keeper_server>
</clickhouse>
"""


def create_snapshot_and_get_version(marker):
    """Advance the log, force a snapshot via 'csnp' and return the version
    byte (the first byte of the decompressed snapshot file)."""

    # Write something so the log advances and 'csnp' produces a new snapshot.
    node.query(
        "INSERT INTO system.zookeeper (name, path, value) "
        f"VALUES ('{marker}', '/test_snapshot_version', 'somedata')"
    )

    snapshot_idx = keeper_utils.send_4lw_cmd(cluster, node, cmd="csnp").strip()
    assert snapshot_idx.isdigit(), f"csnp did not return a log index: {snapshot_idx!r}"
    node.wait_for_log_line(f"Created persistent snapshot {snapshot_idx} with path")

    version_byte = node.exec_in_container(
        [
            "bash",
            "-c",
            f'zstd -dc "$(ls -t {SNAPSHOT_DIR}/*.bin.zstd | head -n1)" | od -An -tu1 -N1',
        ]
    )
    return int(version_byte)


def test_write_snapshot_version_hot_reload(started_cluster):
    """Bump write_snapshot_version via config reload (no restart) and verify
    that newly created snapshots are written in the new format version."""

    keeper_utils.wait_until_connected(cluster, node)

    # 1. Initially snapshots are written with version 6.
    settings = get_coordination_settings(node)
    assert settings["write_snapshot_version"] == "6"
    assert create_snapshot_and_get_version("before_reload") == 6

    # 2. Push a new config with write_snapshot_version=9 without restart.
    with node.with_replace_config(
        DYNAMIC_CONFIG_PATH, UPDATED_SNAPSHOT_VERSION_CONFIG, reload_after=True
    ):
        for _ in range(30):
            time.sleep(1)
            settings = get_coordination_settings(node)
            if settings.get("write_snapshot_version") == "9":
                break
        else:
            assert False, (
                "write_snapshot_version did not change to 9 after config reload; "
                f"current value: {settings.get('write_snapshot_version')}"
            )

        # 3. The next snapshot must be written with the new version.
        assert create_snapshot_and_get_version("after_reload") == 9


DYNAMIC_TTL_CONFIG_PATH = "/etc/clickhouse-server/config.d/keeper_dynamic_ttl.xml"

DOWNGRADED_SNAPSHOT_VERSION_CONFIG = """
<clickhouse>
    <keeper_server>
        <coordination_settings>
            <write_snapshot_version>6</write_snapshot_version>
        </coordination_settings>
    </keeper_server>
</clickhouse>
"""


def test_write_snapshot_version_reload_rejected(started_cluster):
    """write_snapshot_version must not be hot-reloadable below what the enabled
    feature flags require: node_ttl has CREATE_TTL enabled, which needs snapshot
    version >= 8, so a reload lowering it to 6 must be rejected and the old
    value kept."""

    keeper_utils.wait_until_connected(cluster, node_ttl)

    settings = get_coordination_settings(node_ttl)
    assert settings["write_snapshot_version"] == "8"

    with node_ttl.with_replace_config(
        DYNAMIC_TTL_CONFIG_PATH, DOWNGRADED_SNAPSHOT_VERSION_CONFIG, reload_after=True
    ):
        # The config reloader picks up the change, the validation throws and the
        # new settings are discarded.
        node_ttl.wait_for_log_line(
            "Feature flag CREATE_TTL requires write_snapshot_version"
        )

        settings = get_coordination_settings(node_ttl)
        assert settings["write_snapshot_version"] == "8", (
            "write_snapshot_version incompatible with CREATE_TTL was accepted "
            f"on reload: {settings['write_snapshot_version']}"
        )


LISTENERS_CONFIG_PATH = "/etc/clickhouse-server/config.d/keeper_listeners.xml"

MOVED_LISTENERS_CONFIG = """
<clickhouse>
    <keeper_server>
        <tcp_port replace="replace">9183</tcp_port>
        <tcp_port_secure>9283</tcp_port_secure>
        <http_control>
            <port>9184</port>
            <secure_port>9284</secure_port>
        </http_control>
    </keeper_server>
</clickhouse>
"""


def secure_ruok(port):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    address = (cluster.get_instance_ip("node"), port)
    with socket.create_connection(address, timeout=10) as sock:
        with context.wrap_socket(sock) as tls_sock:
            tls_sock.sendall(b"ruok")
            return tls_sock.recv(4).decode()


def test_reload_keeps_keeper_listeners(started_cluster):
    """A config reload that changes the Keeper ports must not leave Keeper
    without listeners: Keeper listeners are not reconfigured at runtime."""
    keeper_utils.wait_until_connected(cluster, node)
    host = cluster.get_instance_ip("node")
    ready_url = f"http://{host}:9182/ready"
    secure_ready_url = f"https://{host}:9282/ready"
    assert requests.get(ready_url, timeout=10).status_code == 200
    assert requests.get(secure_ready_url, timeout=10, verify=False).status_code == 200
    assert secure_ruok(9281) == "imok"

    with node.with_replace_config(
        LISTENERS_CONFIG_PATH,
        MOVED_LISTENERS_CONFIG,
        reload_before=True,
        reload_after=True,
    ):
        assert (
            keeper_utils.send_4lw_cmd(cluster, node, "ruok", timeout_sec=10) == "imok"
        )
        assert requests.get(ready_url, timeout=10).status_code == 200
        assert secure_ruok(9281) == "imok"
        assert (
            requests.get(secure_ready_url, timeout=10, verify=False).status_code == 200
        )


def test_keeper_http_listeners_share_one_session(started_cluster):
    """All Keeper HTTP listeners of a server use one Keeper session. Every new
    session of the server sets its session node, which bumps the node version."""
    # After a restart no listener has a session yet, whatever earlier tests did.
    node.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node)
    host = cluster.get_instance_ip("node")
    server_uuid = node.query("SELECT serverUUID()").strip()
    session_node = f"/clickhouse/sessions/internal/{server_uuid}"
    zk = keeper_utils.get_fake_zk(cluster, "node")
    try:
        secure_url = f"https://{host}:9282/api/v1/storage/"
        assert requests.get(secure_url, timeout=30, verify=False).status_code == 200
        version = zk.get(session_node)[1].version

        url = f"http://{host}:9182/api/v1/storage/"
        assert requests.get(url, timeout=30).status_code == 200
        assert zk.get(session_node)[1].version == version
    finally:
        zk.stop()
        zk.close()
