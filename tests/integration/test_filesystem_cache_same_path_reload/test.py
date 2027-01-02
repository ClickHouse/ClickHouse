import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node")


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def set_cache_sizes(**sizes_mib):
    caches = "".join(
        f"""
            <{name}>
                <type>cache</type>
                <disk>blob</disk>
                <path>shared_cache/</path>
                <max_size>{size * 1024 * 1024}</max_size>
                <max_file_segment_size>1048576</max_file_segment_size>
                <boundary_alignment>1048576</boundary_alignment>
                <allow_dynamic_cache_resize>1</allow_dynamic_cache_resize>
            </{name}>"""
        for name, size in sizes_mib.items()
    )
    node.replace_config(
        "/etc/clickhouse-server/config.d/storage.xml",
        f"""<clickhouse>
        <storage_configuration>
            <disks>
                <blob>
                    <type>local_blob_storage</type>
                    <path>/var/lib/clickhouse/blob/</path>
                </blob>
                {caches}
            </disks>
        </storage_configuration>
        </clickhouse>""",
    )


def limits():
    return node.query(
        "SELECT cache_name, max_size FROM system.filesystem_cache_settings "
        "WHERE cache_name IN ('cache_a', 'cache_b', 'cache_c') ORDER BY cache_name"
    )


def test_grow_cache_and_add_same_path_disk_in_one_reload(started_cluster):
    set_cache_sizes(cache_a=10)
    node.query("SYSTEM RELOAD CONFIG")
    assert limits() == "cache_a\t10485760\n"

    set_cache_sizes(cache_a=20, cache_b=20)
    expected = "cache_a\t20971520\ncache_b\t20971520\n"
    for _ in range(2):
        node.query("SYSTEM RELOAD CONFIG")
        assert limits() == expected

    # The new disk matches the old limit, but conflicts with the requested resize.
    set_cache_sizes(cache_a=30, cache_b=30, cache_c=20)
    error = node.query_and_get_error("SYSTEM RELOAD CONFIG")
    assert "same path, but with different cache settings" in error
    assert "cache_c" not in limits()

    set_cache_sizes(cache_a=20, cache_b=20)
    node.query("SYSTEM RELOAD CONFIG")
    assert limits() == expected
