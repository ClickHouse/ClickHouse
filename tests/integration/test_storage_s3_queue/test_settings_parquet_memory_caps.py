"""The queue settings system tables report the Parquet reader settings that the table uses,
after `getFormatSettings` caps them by the server memory limit."""

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import DEFAULT_AUTH

SERVER_MEMORY_LIMIT = 2147483648  # configs/low_server_memory.xml
# `getFormatSettings` takes 90% of the hard memory limit as the budget for both caps.
BUDGET = int(SERVER_MEMORY_LIMIT * 0.9)

WATERMARK = "input_format_parquet_memory_high_watermark"
BLOCK_BYTES = "input_format_parquet_prefer_block_bytes"
DEFAULTS = {WATERMARK: 4294967296, BLOCK_BYTES: 16744704}
CAPS = {WATERMARK: BUDGET // 8, BLOCK_BYTES: BUDGET // 256}

DECLARED = {
    "above": {WATERMARK: 1073741824, BLOCK_BYTES: 16777216},
    "below": {WATERMARK: 100000000, BLOCK_BYTES: 1000000},
    "default": {},
}


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        # A sanitizer server is close to the low memory limit at startup: the export of the system logs to the
        # CI Logs cluster (see helpers/ci_logs_export.py) would not leave room for the sanitizer check below.
        cluster.add_instance(
            "instance",
            user_configs=["configs/users.xml"],
            main_configs=["configs/zookeeper.xml", "configs/low_server_memory.xml"],
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            stay_alive=True,
            with_ci_logs_export=False,
        )
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def engine_definition(started_cluster, engine, table):
    if engine == "S3Queue":
        url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{table}/*"
        return f"S3Queue('{url}', {', '.join(DEFAULT_AUTH)}, 'Parquet')"
    connection_string = started_cluster.env_variables["AZURITE_CONNECTION_STRING"]
    return f"AzureQueue('{connection_string}', '{started_cluster.azurite_container}', '{table}/*', 'Parquet')"


@pytest.mark.parametrize(
    "engine, system_table",
    [("S3Queue", "s3_queue_settings"), ("AzureQueue", "azure_queue_settings")],
)
def test_parquet_memory_caps(started_cluster, engine, system_table):
    node = started_cluster.instances["instance"]
    if node.is_built_with_sanitizer():
        pytest.skip("A sanitizer build does not fit in the low server memory limit")

    tables = {case: f"parquet_caps_{engine.lower()}_{case}" for case in DECLARED}
    for case, table in tables.items():
        settings = {"mode": "'unordered'", "keeper_path": f"'/clickhouse/test_{table}'", **DECLARED[case]}
        node.query(f"DROP TABLE IF EXISTS {table}")
        node.query(
            f"CREATE TABLE {table} (x UInt64) ENGINE = {engine_definition(started_cluster, engine, table)} "
            f"SETTINGS {', '.join(f'{name} = {value}' for name, value in settings.items())}"
        )

    expected = "".join(
        f"{tables[case]}\t{name}\t{min(DECLARED[case].get(name, DEFAULTS[name]), CAPS[name])}\t{int(name in DECLARED[case])}\n"
        for case in sorted(tables)
        for name in sorted(CAPS)
    )
    query = f"""
        SELECT table, name, value, changed FROM system.{system_table}
        WHERE database = 'default' AND table IN ({', '.join(f"'{table}'" for table in tables.values())})
            AND name IN ('{WATERMARK}', '{BLOCK_BYTES}')
        ORDER BY table, name
    """
    assert node.query(query) == expected

    for table in tables.values():
        node.query(f"DETACH TABLE {table}")
        node.query(f"ATTACH TABLE {table}")
    assert node.query(query) == expected

    for table in tables.values():
        node.query(f"DROP TABLE {table}")
