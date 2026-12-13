import re

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node", with_zookeeper=False, main_configs=["configs/log.xml"]
)

original_config = """
<clickhouse>
    <logger>
        <level>trace</level>
        <log>/var/log/clickhouse-server/clickhouse-server.log</log>
    </logger>
</clickhouse>
"""

updated_config = """
<clickhouse>
    <logger>
        <level>trace</level>
        <log>/var/log/clickhouse-server/clickhouse-server.log</log>
        <log_line_regexp_exclude>Loaded config</log_line_regexp_exclude>
        <log_line_regexps>
            <logger>
                <name>executeQuery</name>
                <log_line_regexp>Read</log_line_regexp>
                <log_line_regexp_exclude>from</log_line_regexp_exclude>
            </logger>
        </log_line_regexps>
    </logger>
</clickhouse>
"""


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_regexp_pattern_update(start_cluster):
    node.exec_in_container(["cat", "/etc/clickhouse-server/config.d/log.xml"])

    for _ in range(5):
        node.query("SYSTEM RELOAD CONFIG")
        node.query("SELECT 1")

    assert node.contains_in_log(r"Loaded config")
    assert node.contains_in_log(r"executeQuery.*Read")
    assert node.contains_in_log(r"executeQuery.*from")

    node.replace_config("/etc/clickhouse-server/config.d/log.xml", updated_config)
    node.query("SYSTEM RELOAD CONFIG;")
    node.rotate_logs()

    for _ in range(5):
        node.query("SYSTEM RELOAD CONFIG")
        node.query("SELECT 1")

    assert not node.contains_in_log(r"Loaded config")
    assert node.contains_in_log(r"executeQuery.*Read")
    assert not node.contains_in_log(r"executeQuery.*from")

    node.replace_config("/etc/clickhouse-server/config.d/log.xml", original_config)


def test_invalid_regexp_reload_is_rejected(start_cluster):
    config_path = "/etc/clickhouse-server/config.d/log.xml"

    node.replace_config(config_path, updated_config)
    node.query("SYSTEM RELOAD CONFIG")
    node.rotate_logs()

    for _ in range(5):
        node.query("SYSTEM RELOAD CONFIG")
        node.query("SELECT 1")

    assert not node.contains_in_log(r"Loaded config")
    assert node.contains_in_log(r"executeQuery.*Read")
    assert not node.contains_in_log(r"executeQuery.*from")

    # Validation runs before the live config is replaced, so the working filters keep applying.
    invalid_config = updated_config.replace(
        "<log_line_regexp>Read</log_line_regexp>",
        "<log_line_regexp>(unclosed</log_line_regexp>",
    )
    node.replace_config(config_path, invalid_config)

    node.query("SYSTEM RELOAD CONFIG", ignore_error=True)
    node.rotate_logs()

    for _ in range(5):
        node.query("SELECT 1")

    assert not node.contains_in_log(r"Loaded config")
    assert node.contains_in_log(r"executeQuery.*Read")
    assert not node.contains_in_log(r"executeQuery.*from")

    node.replace_config(config_path, original_config)
