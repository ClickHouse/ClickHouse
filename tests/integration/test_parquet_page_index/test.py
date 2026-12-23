import os
import time
import uuid

import pyarrow.parquet as pq
import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
path_to_userfiles = "/var/lib/clickhouse/user_files/"
node = cluster.add_instance(
    "node", main_configs=["configs/cluster.xml"], external_dirs=[path_to_userfiles]
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def check_page_index(file_path):
    metadata = pq.read_metadata(file_path)
    assert (
        metadata
    ), "pyarrow.parquet library can't read parquet file written by ClickHouse"
    return metadata.row_group(0).column(0).has_offset_index


def delete_if_exists(file_path):
    if os.path.exists(file_path):
        os.remove(file_path)


@pytest.mark.parametrize(
    "query, expected_result",
    [
        (
            "SELECT number, number+1 FROM system.numbers LIMIT 100 "
            "INTO OUTFILE '{file_name}' FORMAT Parquet "
            "SETTINGS output_format_parquet_write_page_index = true;",
            True,
        ),
        (
            "SELECT number, number+1 FROM system.numbers LIMIT 100 "
            "INTO OUTFILE '{file_name}' FORMAT Parquet "
            "SETTINGS output_format_parquet_write_page_index = false;",
            False,
        ),
        (
            "SELECT number, number+1 FROM system.numbers LIMIT 100 "
            "INTO OUTFILE '{file_name}' FORMAT Parquet;",
            True,
        ),
    ],
)
def test_parquet_page_index_select_into_outfile(query, expected_result, start_cluster):
    file_name = f"export{time.time()}.parquet"
    query = query.format(file_name=file_name)
    delete_if_exists(file_name)
    assert node.query(query) == ""
    assert (
        check_page_index(file_name) == expected_result
    ), "Page offset index have wrong value"
    delete_if_exists(file_name)


@pytest.mark.parametrize(
    "query, expected_result",
    [
        (
            "INSERT INTO TABLE FUNCTION file('{file_name}') "
            "SELECT number, number+1 FROM system.numbers LIMIT 100 "
            "SETTINGS output_format_parquet_write_page_index=true FORMAT Parquet",
            True,
        ),
        (
            "INSERT INTO TABLE FUNCTION file('{file_name}') "
            "SELECT number, number+1 FROM system.numbers LIMIT 100 "
            "SETTINGS output_format_parquet_write_page_index=false FORMAT Parquet",
            False,
        ),
        (
            "INSERT INTO TABLE FUNCTION file('{file_name}') "
            "SELECT number, number+1 FROM system.numbers LIMIT 100 FORMAT Parquet",
            True,
        ),
    ],
)
def test_parquet_page_index_insert_into_table_function_file(
    query, expected_result, start_cluster
):
    file_name = f"export{time.time()}.parquet"
    query = query.format(file_name=file_name)
    file_path = f"{cluster.instances_dir}{path_to_userfiles}{file_name}"
    delete_if_exists(file_path)
    assert node.query(query) == ""
    assert (
        check_page_index(file_path) == expected_result
    ), "Page offset index have wrong value"
    delete_if_exists(file_path)


def test_parquet_metadata_shared_by_readers_of_a_file(start_cluster):
    """The readers of the byte-range or row-group tasks of a file on a server share its parsed footer and column chunks,
    also when the Parquet metadata cache cannot keep them."""
    cache_config = "/etc/clickhouse-server/config.d/zz_parquet_metadata_cache_size.xml"
    node.replace_config(
        cache_config,
        "<clickhouse><parquet_metadata_cache_size>1</parquet_metadata_cache_size></clickhouse>",
    )
    node.query("SYSTEM RELOAD CONFIG")
    table = f"t_shared_footer_{uuid.uuid4().hex}"
    table_path = f"{path_to_userfiles}{table}/"
    try:
        # Every cell is evicted right after it is inserted.
        assert (
            node.query(
                "SELECT value FROM system.server_settings WHERE name = 'parquet_metadata_cache_size'"
            ).strip()
            == "1"
        )
        node.query(
            f"CREATE TABLE {table} (id Int64, s String) ENGINE = IcebergLocal('{table_path}', 'Parquet') "
            "SETTINGS output_format_parquet_row_group_size = 1000"
        )
        # The Parquet writer cuts each block into whole row groups, so a smaller block size gives fewer of them.
        insert_settings = {
            "allow_insert_into_iceberg": 1,
            "max_insert_threads": 1,
            "max_threads": 1,
            "max_block_size": 100000,
        }

        def insert(offset):
            node.query(
                f"INSERT INTO {table} SELECT number + {offset}, toString(number) FROM numbers(100000)",
                settings=insert_settings,
            )
            return int(
                node.query(
                    f"SELECT sum(num_row_groups) FROM file('{table_path}data/*.parquet', ParquetMetadata)"
                )
            )

        def check(query, split_settings, row_groups, max_files):
            query_id = f"{table}_{uuid.uuid4().hex}"
            settings = {
                "cluster_table_function_split_granularity": "bucket",
                "max_threads": 4,
                "use_query_condition_cache": 0,
                **split_settings,
            }
            result = node.query(
                f"{query} FROM icebergLocalCluster('test_cluster_two_shards_localhost', '{table_path}', 'Parquet')",
                settings=settings,
                query_id=query_id,
            )
            assert result == node.query(f"{query} FROM {table}")
            node.query("SYSTEM FLUSH LOGS query_log")
            misses, lookups, parsed = map(
                int,
                node.query(
                    "SELECT sum(ProfileEvents['ParquetMetadataCacheMisses']), "
                    "sum(ProfileEvents['ParquetMetadataCacheHits']) + sum(ProfileEvents['ParquetMetadataCacheMisses']), "
                    "sum(ProfileEvents['ParquetColumnChunksParsed']) "
                    f"FROM system.query_log WHERE initial_query_id = '{query_id}' AND is_initial_query = 0 AND type = 'QueryFinish'"
                ).split(),
            )
            # Every task looks the footer up, the footer is read once per file (and per secondary query), and the column
            # chunks of the read column and of column 0 are parsed once.
            assert lookups >= row_groups, (lookups, row_groups)
            assert misses <= 2 * max_files, misses
            assert 1 <= parsed <= 4 * max_files, parsed

        row_groups = insert(0)
        assert row_groups >= 90, row_groups
        byte_ranges = {
            "cluster_table_function_split_by_split_offsets": 1,
            "cluster_table_function_buckets_batch_size": 1,
        }
        row_group_tasks = {
            "cluster_table_function_split_by_split_offsets": 0,
            "cluster_table_function_buckets_batch_size": 0,
        }
        count_only = {
            **byte_ranges,
            "optimize_trivial_count_query": 0,
            "optimize_count_from_files": 0,
        }
        check("SELECT count(), sum(id)", byte_ranges, row_groups, 1)
        check("SELECT count(), sum(id)", row_group_tasks, row_groups, 1)
        check("SELECT count()", count_only, row_groups, 1)

        row_groups = insert(100000)
        check("SELECT count(), sum(id)", byte_ranges, row_groups, 2)
    finally:
        node.query(f"DROP TABLE IF EXISTS {table}")
        node.exec_in_container(["rm", "-rf", table_path, cache_config])
        node.query("SYSTEM RELOAD CONFIG")
