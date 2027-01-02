import concurrent.futures
import json
import logging
import time
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import (
    generate_random_files,
    create_table,
    create_mv,
    generate_random_string,
    put_s3_file_content,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "instance",
            user_configs=["configs/users.xml"],
            with_minio=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
            ],
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        yield cluster
    finally:
        cluster.shutdown()


def run_with_retry(check_result, func, retries=120):
    for _ in range(retries):
        last = func()
        if check_result(last):
            return last
        time.sleep(1)
    raise RuntimeError(f"{last} did not match expectations in {retries} retries")


def assert_each_file_inserted_once(node, dst_table_name, expected_files):
    # Every generated file has exactly one row, and the destination table
    # materializes `_path`, so a lost file together with a duplicated one keeps
    # `count()` intact but changes the number of distinct paths.
    total, distinct = map(
        int,
        node.query(f"SELECT count(), uniqExact(_path) FROM {dst_table_name}").split(),
    )
    assert (total, distinct) == (expected_files, expected_files), (
        f"expected {expected_files} files each inserted once, "
        f"got {total} rows from {distinct} distinct paths"
    )


def test_file_is_retried_after_foreign_processing_node_disappears(started_cluster):
    """A file whose `processing` node belongs to another processor must stay retryable.

    When `trySetProcessing` loses the race for the `processing` node, the local `FileStatus`
    is updated to `Processing`. Unlike `Processed` and `Failed`, that state is not backed by
    a persistent keeper node: the foreign processor can release the file without committing
    it (it can die, or fail the file and reset it). Treating the cached `Processing` state as
    terminal made this table skip the file until the file status was evicted from the cache
    or the server was restarted.

    The foreign processor is emulated by a real `processing` node in keeper (there is no
    difference from the point of view of this table - the node just does not carry our own
    processor info), and its disappearance by removing that node.

    The cached observation of the foreign `processing` node is trusted for
    `s3queue_processing_state_cache_ttl_seconds` (so that the table does not probe keeper
    for the file on every polling pass), therefore the file is picked up within that timeout
    after the node disappears, not immediately.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_processing_node_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            # Do not trust the observation of the foreign `processing` node for long,
            # so that the file is retried quickly after the node disappears.
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    # The node name is the SipHash64 of the file path, which is what
    # `ObjectStorageQueueIFileMetadata::getNodeName` uses.
    conflict_file = f"{files_path}/test_2.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        # The configured TTL must be visible to operators.
        assert (
            node.query(
                f"SELECT value FROM system.s3_queue_settings "
                f"WHERE table = '{table_name}' AND name = 'processing_state_cache_ttl_seconds'"
            ).strip()
            == "5"
        )

        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # Every file except the one held by the foreign processor is processed.
        run_with_retry(lambda x: x == files_to_generate - 1, get_count)

        # The file must not be committed while the foreign `processing` node is there.
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_2.csv'").strip() == "0"

        # The foreign processor released the file without committing it.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        # It must now be picked up: the cached `Processing` state is only a hint.
        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_file_is_retried_in_ordered_mode(started_cluster):
    """Same as above, but for `ordered` mode.

    `Ordered` mode tracks a max processed file name instead of per-file `processed` nodes,
    but the `processing` nodes are per-file, so losing the race for one is handled the same
    way: the cached foreign `Processing` observation must stay a retryable hint.

    The foreign processor holds the lexicographically greatest file: committing the other
    files must not advance the max processed path past a file which was never committed.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_processing_node_ordered_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    # `test_4.csv` sorts after every other generated file, so the max processed path
    # of this table never reaches it while it is held by the foreign processor.
    conflict_file = f"{files_path}/test_4.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # Every file except the one held by the foreign processor is processed.
        run_with_retry(lambda x: x == files_to_generate - 1, get_count)
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_4.csv'").strip() == "0"

        # The foreign processor released the file without committing it.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        # The file is retried when the cached observation expires: it was not
        # swallowed by the max processed path of the files committed around it.
        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_later_files_do_not_advance_past_foreign_held_file_in_ordered_mode(started_cluster):
    """The foreign processor holds a file in the MIDDLE of the ordering domain.

    Later files of the domain must not be processed while the held file is unresolved:
    committing one would advance the max processed path past the held file, and the
    next listing pass would drop the held file as already processed - losing it forever.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_processing_node_ordered_gap_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    # `test_2.csv` sorts in the middle: `test_3.csv` and `test_4.csv` must wait for it.
    conflict_file = f"{files_path}/test_2.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # Only the files before the held one are processed: committing a later file
        # would advance the max processed path past the file held by the foreign
        # processor, and it would never be retried.
        run_with_retry(lambda x: x == 2, get_count)
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_2.csv' OR _path LIKE '%test_3.csv' OR _path LIKE '%test_4.csv'").strip() == "0"

        # The foreign processor released the file without committing it.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        # The held file is retried when the cached observation expires,
        # and the files after it follow.
        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_partitions_do_not_advance_past_foreign_held_file_without_partition_key(started_cluster):
    """A foreign-held file without a partition key blocks the later files of every partition.

    With partitioning, a file whose name does not match `partition_regex` has no partition key:
    it is ordered by the bucket-level `processed` pointer, and every commit of a partitioned file
    of the bucket advances that pointer as well. So while such a file is held by a foreign
    processor, committing a later file of a partition would declare it processed forever.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_processing_node_partition_gap_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # `0.csv` and `a.csv` do not match the regex, `b_1.csv` is in the partition `b`.
    files = [(f"{files_path}/0.csv", 0), (f"{files_path}/a.csv", 1), (f"{files_path}/b_1.csv", 2)]
    generate_random_files(started_cluster, files_path, len(files), row_num=1, files=files)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_max_processed_files_before_commit": 1,
            "s3queue_processing_state_cache_ttl_seconds": 1,
            "s3queue_polling_min_timeout_ms": 100,
            "s3queue_polling_max_timeout_ms": 1000,
        },
        partitioning_mode="regex",
        partition_regex=r"^(?P<p>b)_[0-9]+[.]csv$",
        partition_component="p",
    )

    conflict_file = f"{files_path}/a.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        run_with_retry(lambda x: x == 1, get_count)
        run_with_retry(
            lambda x: x,
            lambda: node.contains_in_log(
                f"Skipping file {files_path}/b_1.csv: a smaller file of its ordering domain is processed by another processor"
            ),
        )
        assert get_count() == 1

        # The foreign processor released the file without committing it.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        run_with_retry(lambda x: x == len(files), get_count)
        assert_each_file_inserted_once(node, dst_table_name, len(files))
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_cached_state_updated_when_foreign_processor_commits(started_cluster):
    """A file committed by another processor must not stay cached as `Processing`.

    The listing pre-filter (`filterProcessableFiles`) drops a file as soon as its
    `processed` (or `failed`) node appears in keeper. That discovery is written back
    into the local file status cache, so `system.s3queue_metadata_cache` reports the
    terminal state instead of keeping the stale foreign `Processing` observation
    until cache eviction. The whole cached record follows keeper: a file failed by
    another processor carries the exception from the `failed` node.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_commit_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 3
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            # Always check keeper, so that the terminal node is discovered promptly.
            "s3queue_processing_state_cache_ttl_seconds": 0,
        },
    )

    # `test_1.csv` will be committed as processed by the foreign processor,
    # `test_2.csv` will be failed by it.
    processed_file = f"{files_path}/test_1.csv"
    failed_file = f"{files_path}/test_2.csv"
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")

    def keeper_node_of(file_path):
        return node.query(f"SELECT sipHash64('{file_path}')").strip()

    for conflict_file in (processed_file, failed_file):
        zk.create(f"{keeper_path}/processing/{keeper_node_of(conflict_file)}", b"another processor")

    def foreign_node_metadata(file_path, exception, retries):
        return json.dumps(
            {
                "file_path": file_path,
                "last_processed_timestamp": int(time.time()),
                "last_exception": exception,
                "retries": retries,
                "processor_id": "0",
            }
        ).encode()

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        run_with_retry(lambda x: x == files_to_generate - 2, get_count)

        def get_cached_status(file_path):
            return node.query(
                f"SELECT status FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{file_path}'"
            ).strip()

        # The cached states of the files are observations of the foreign `processing` nodes.
        run_with_retry(lambda x: x == "Processing", lambda: get_cached_status(processed_file))
        run_with_retry(lambda x: x == "Processing", lambda: get_cached_status(failed_file))

        # The foreign processor commits one file and fails the other.
        zk.create(
            f"{keeper_path}/processed/{keeper_node_of(processed_file)}",
            foreign_node_metadata(processed_file, exception="", retries=0),
        )
        zk.delete(f"{keeper_path}/processing/{keeper_node_of(processed_file)}")
        zk.create(
            f"{keeper_path}/failed/{keeper_node_of(failed_file)}",
            foreign_node_metadata(failed_file, exception="Cannot parse the file", retries=100),
        )
        zk.delete(f"{keeper_path}/processing/{keeper_node_of(failed_file)}")

        # The cached states follow keeper instead of staying `Processing`.
        run_with_retry(lambda x: x == "Processed", lambda: get_cached_status(processed_file))
        run_with_retry(lambda x: x == "Failed", lambda: get_cached_status(failed_file))

        # The failed file carries the exception of the processor which failed it.
        assert (
            node.query(
                f"SELECT exception FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{failed_file}'"
            ).strip()
            == "Cannot parse the file"
        )

        # Neither file was ingested by this table.
        assert get_count() == files_to_generate - 2
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_1.csv'").strip() == "0"
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_2.csv'").strip() == "0"

        # The write-back must not touch the cached record of a file processed by THIS
        # server: `test_0.csv` has been relisted many times by now (the TTL is zero),
        # and its `processed` node is discovered by the pre-filter on every pass.
        assert (
            node.query(
                f"SELECT status, rows_processed FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{files_path}/test_0.csv'"
            ).strip()
            == "Processed\t1"
        )
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_foreign_processing_node_cache_ttl_is_alterable(started_cluster):
    """`processing_state_cache_ttl_seconds` must be changeable on a live table.

    Shortening the TTL with `ALTER TABLE ... MODIFY SETTING` is how an operator gets a
    stuck file retried immediately. The running streaming task reads the value through
    a reference to the storage, so the new value applies without recreating the table
    or its file iterator.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_ttl_alter_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 3
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            # Without the ALTER below the file would not be retried for an hour.
            "s3queue_processing_state_cache_ttl_seconds": 3600,
        },
    )

    conflict_file = f"{files_path}/test_1.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        run_with_retry(lambda x: x == files_to_generate - 1, get_count)

        # The foreign `processing` node has been observed; its owner releases the file
        # without committing it. The observation is trusted for an hour.
        def get_cached_status():
            return node.query(
                f"SELECT status FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{conflict_file}'"
            ).strip()

        run_with_retry(lambda x: x == "Processing", get_cached_status)
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_processing_state_cache_ttl_seconds = 0"
        )

        # The new value is reported and, more importantly, in effect: the file is
        # retried by the already-running streaming task.
        assert (
            node.query(
                f"SELECT value FROM system.s3_queue_settings "
                f"WHERE table = '{table_name}' AND name = 'processing_state_cache_ttl_seconds'"
            ).strip()
            == "0"
        )
        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_ttl_bounds_retry_latency_on_idle_queue(started_cluster):
    """`processing_state_cache_ttl_seconds` bounds the retry latency on an idle queue.

    With a single foreign-held file every streaming cycle processes zero rows, so the
    polling backoff grows far beyond the TTL. The streaming task must wake up no later
    than the earliest pending foreign-processing recheck instead of sleeping through
    the backoff, otherwise the TTL is not a bound on the retry latency at all.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_idle_queue_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # The only file of the queue is held by the foreign processor: the queue is idle.
    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
            # The backoff after an empty cycle far exceeds the TTL: without the
            # recheck-based wake-up the retry would take more than two minutes.
            "s3queue_polling_min_timeout_ms": 1000,
            "s3queue_polling_backoff_ms": 120000,
            "s3queue_polling_max_timeout_ms": 600000,
        },
    )

    conflict_file = f"{files_path}/test_0.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        # The first cycle observes the foreign `processing` node and processes nothing.
        def get_cached_status():
            return node.query(
                f"SELECT status FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{conflict_file}'"
            ).strip()

        run_with_retry(lambda x: x == "Processing", get_cached_status)

        # The foreign processor releases the file without committing it.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The file is picked up within the TTL plus a couple of streaming cycles,
        # well before the two-minute polling backoff.
        run_with_retry(lambda x: x == 1, get_count, retries=45)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


SET_PROCESSING_PAUSE_FAILPOINT = (
    "object_storage_queue_ordered_pause_before_set_processing_multi"
)


def wait_failpoint_paused(node, failpoint, timeout=60):
    """Block until a background thread parks at `failpoint`.

    `SYSTEM WAIT FAILPOINT ... PAUSE` blocks, so it runs on a worker thread: a failpoint
    that is never reached must fail the test rather than hang it."""
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(node.query, f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
    done, _ = concurrent.futures.wait([future], timeout=timeout)
    if not done:
        pool.shutdown(wait=False, cancel_futures=True)
        raise AssertionError(f"failpoint {failpoint} was not reached within {timeout}s")
    pool.shutdown(wait=False)
    future.result()


def test_failed_node_appearing_during_set_processing_in_ordered_mode(started_cluster):
    """The payload of a `failed` node which appears in the set-processing race window is kept.

    `ObjectStorageQueueOrderedFileMetadata::setProcessingImpl` reads the file state first,
    and then submits a multi request which includes a check that the `failed` node does not
    exist. When another processor fails the file between the two, the multi fails on that
    check and the state must be reread: returning a bare `Failed` would write a record with
    no exception and zero retries into the file status cache, and the write-back guards
    would then keep the wrong record forever, because the cached state already matches the
    state of the node in keeper.

    The window cannot be hit deterministically from outside, so a failpoint parks the
    set-processing attempt between the initial read and the multi request.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ordered_set_processing_race_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 3,
            "s3queue_processing_state_cache_ttl_seconds": 0,
        },
    )

    conflict_file = f"{files_path}/test_0.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")

    node.query(f"SYSTEM ENABLE FAILPOINT {SET_PROCESSING_PAUSE_FAILPOINT}")
    try:
        create_mv(node, table_name, dst_table_name)

        # The only file of the queue parks at the failpoint: the initial state read saw
        # neither a `processed` nor a `failed` node.
        wait_failpoint_paused(node, SET_PROCESSING_PAUSE_FAILPOINT)

        # Another processor fails the file inside the race window. The retries have been
        # exhausted (`s3queue_loading_retries` is 3), so the state is terminal.
        zk.ensure_path(f"{keeper_path}/failed")
        zk.create(
            f"{keeper_path}/failed/{conflict_node}",
            json.dumps(
                {
                    "file_path": conflict_file,
                    "last_processed_timestamp": int(time.time()),
                    "last_exception": "Cannot parse the file",
                    "retries": 3,
                    "processor_id": "0",
                }
            ).encode(),
        )

        node.query(f"SYSTEM DISABLE FAILPOINT {SET_PROCESSING_PAUSE_FAILPOINT}")

        # The cached record follows the `failed` node, including its payload.
        def get_cached_record():
            return node.query(
                f"SELECT status, exception FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{conflict_file}'"
            ).strip()

        run_with_retry(lambda x: x == "Failed\tCannot parse the file", get_cached_record)

        # The file failed by the other processor was not ingested.
        assert node.query(f"SELECT count() FROM {dst_table_name}").strip() == "0"
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {SET_PROCESSING_PAUSE_FAILPOINT}")
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_terminal_failure_replaces_cached_retriable_local_failure(started_cluster):
    """A cached retriable local `Failed` follows the terminal `failed` node of another processor.

    `FileStatus::Failed` also describes retriable local attempts (`retries < loading_retries`).
    When this server fails a file with retries to spare and another processor later exhausts
    the retries, the write-back guards must not treat the equal cached state as the terminal
    record: the cached exception and retries must be replaced with the `failed` node payload,
    and the file must stop being retried locally.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_terminal_over_retriable_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=1)

    # A file this table cannot parse: every local attempt fails retriably.
    bad_file = f"{files_path}/test_bad.csv"
    put_s3_file_content(started_cluster, bad_file, b"unparsable,1,1\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            # Always check keeper, so that the terminal node is discovered promptly.
            "s3queue_processing_state_cache_ttl_seconds": 0,
        },
    )

    bad_node = node.query(f"SELECT sipHash64('{bad_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The good file is ingested, the bad one keeps failing retriably.
        run_with_retry(lambda x: x == 1, get_count)

        def get_cached_record():
            return node.query(
                f"SELECT status, exception FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{bad_file}'"
            ).strip()

        # The cached record describes a retriable local failure.
        run_with_retry(lambda x: x.startswith("Failed\t"), get_cached_record)
        assert "another processor" not in get_cached_record()

        # Another processor exhausts the retries and commits the terminal `failed` node.
        zk.ensure_path(f"{keeper_path}/failed")
        zk.create(
            f"{keeper_path}/failed/{bad_node}",
            json.dumps(
                {
                    "file_path": bad_file,
                    "last_processed_timestamp": int(time.time()),
                    "last_exception": "Failed by another processor",
                    "retries": 100,
                    "processor_id": "0",
                }
            ).encode(),
        )

        # The cached record follows the terminal payload instead of keeping the
        # stale retriable local exception.
        run_with_retry(lambda x: x == "Failed\tFailed by another processor", get_cached_record)

        # The file was never ingested.
        assert get_count() == 1
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_ordered_failed_node_takes_precedence_over_processed_pointer(started_cluster):
    """An ordered queue keeps a foreign terminal failure after its pointer has advanced.

    A `processed` pointer is a high-water mark, not a record of the outcome of every
    preceding file. A foreign processor can leave a terminal `failed` node for one file
    and later advance the pointer of its bucket past it. In that case the listing
    pre-filter must report the former as `Failed`, including its Keeper payload, rather
    than overwriting it with `Processed` in `system.s3queue_metadata_cache`.

    The queue uses more buckets than there are files, so that at least one bucket never
    advances: listing then cannot be resumed from the smallest processed key
    (`getStartAfterForListing`) and the failed file keeps being listed.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ordered_failed_over_processed_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    # More buckets than files: at least one bucket never advances, so listing cannot be
    # resumed from the smallest processed key and the failed file keeps being listed.
    buckets = 4

    generate_random_files(started_cluster, files_path, 3, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_buckets": buckets,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 1,
        },
    )

    failed_file = f"{files_path}/test_1.csv"
    failed_node = node.query(f"SELECT sipHash64('{failed_file}')").strip()
    failed_bucket = node.query(f"SELECT sipHash64('{failed_file}') % {buckets}").strip()
    zk = started_cluster.get_kazoo_client("zoo1")

    def foreign_node_metadata(file_path, exception, retries):
        return json.dumps(
            {
                "file_path": file_path,
                "last_processed_timestamp": int(time.time()),
                "last_exception": exception,
                "retries": retries,
                "processor_id": "0",
            }
        ).encode()

    try:
        # First make the queue cache a foreign `processing` observation for `test_1.csv`.
        # Terminal-state write-back only refreshes existing cache entries: a file skipped
        # before it is ever considered has no `FileStatus` to expose in the system table.
        zk.ensure_path(f"{keeper_path}/processing")
        zk.create(
            f"{keeper_path}/processing/{failed_node}",
            foreign_node_metadata(failed_file, exception="", retries=0),
        )

        create_mv(node, table_name, dst_table_name)

        def get_cached_record():
            return node.query(
                f"SELECT status, exception FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{failed_file}'"
            ).strip()

        run_with_retry(lambda x: x == "Processing", get_cached_record)

        # The foreign processor now fails `test_1.csv` and advances the pointer of its
        # bucket over it. The failed node remains authoritative for the cached record.
        zk.delete(f"{keeper_path}/processing/{failed_node}")
        zk.ensure_path(f"{keeper_path}/failed")
        zk.create(
            f"{keeper_path}/failed/{failed_node}",
            foreign_node_metadata(failed_file, exception="Failed by another processor", retries=100),
        )
        processed_path = f"{keeper_path}/buckets/{failed_bucket}/processed"
        processed_metadata = foreign_node_metadata(failed_file, exception="", retries=0)
        zk.ensure_path(f"{keeper_path}/buckets/{failed_bucket}")
        if zk.exists(processed_path):
            zk.set(processed_path, processed_metadata)
        else:
            zk.create(processed_path, processed_metadata)

        run_with_retry(lambda x: x == "Failed\tFailed by another processor", get_cached_record)

        # The failed file itself was never ingested by this table.
        assert (
            node.query(
                f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%{failed_file}'"
            ).strip()
            == "0"
        )
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_later_files_wait_for_unresolved_set_processing_with_multiple_threads(started_cluster):
    """A later file must wait for the set-processing outcome of a smaller file of its domain.

    With several processing threads sharing one ordering domain (`buckets = 1`), a later
    file could be handed out while the set-processing attempt of a smaller file was still
    in flight. When that attempt then lost the race to a foreign `processing` node, the
    later file was already being processed, and committing it advanced the max processed
    path past the held file - losing it forever.

    The race window cannot be hit deterministically from outside, so a failpoint parks the
    set-processing attempt of the smallest file before its multi request: while it is
    parked, its outcome is unknown, and the other processing thread must not ingest the
    later files.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_multithreaded_domain_gate_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 3
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            # Several processing threads share one ordering domain.
            "s3queue_processing_threads_num": 2,
            "s3queue_buckets": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    # The foreign processor holds the SMALLEST file: its set-processing attempt is the
    # first to start and parks at the failpoint with the outcome unknown.
    conflict_file = f"{files_path}/test_0.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    node.query(f"SYSTEM ENABLE FAILPOINT {SET_PROCESSING_PAUSE_FAILPOINT}")
    try:
        create_mv(node, table_name, dst_table_name)

        wait_failpoint_paused(node, SET_PROCESSING_PAUSE_FAILPOINT)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # While the outcome of the smallest file is unknown, the other processing thread
        # must not ingest the later files: the smallest file can (and here does) turn out
        # to be held by a foreign processor.
        time.sleep(5)
        assert get_count() == 0

        # The parked attempt resumes and loses the race to the foreign `processing` node.
        node.query(f"SYSTEM DISABLE FAILPOINT {SET_PROCESSING_PAUSE_FAILPOINT}")

        # The foreign processor releases the file without committing it: every file
        # is ingested once the cached observation expires. Without the wait, the later
        # files would have advanced the max processed path past `test_0.csv` and the
        # count would stay at two.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")
        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {SET_PROCESSING_PAUSE_FAILPOINT}")
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_paused_streaming_does_not_busy_loop_on_overdue_recheck(started_cluster):
    """A paused table must not hot-loop because of an overdue foreign-processing recheck.

    The wake-up cap by `earliestForeignProcessingRecheckTime` bounds the retry latency of a
    foreign-held file, but a `SYSTEM PAUSE`d (or streaming-disabled) cycle never consumes the
    iterator, so a pending recheck stays overdue forever. Capping the reschedule interval on
    such a cycle would make the background task reschedule with a zero delay in a tight loop.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_paused_no_busy_loop_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # The only file of the queue is held by the foreign processor, so the recheck stays pending.
    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 3,
            "s3queue_polling_min_timeout_ms": 1000,
            "s3queue_polling_backoff_ms": 1000,
            "s3queue_polling_max_timeout_ms": 5000,
        },
    )

    conflict_file = f"{files_path}/test_0.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        # Wait until the foreign `processing` node is observed, i.e. a recheck is pending.
        def get_cached_status():
            return node.query(
                f"SELECT status FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{conflict_file}'"
            ).strip()

        run_with_retry(lambda x: x == "Processing", get_cached_status)

        node.query(f"SYSTEM PAUSE {table_name}")

        def count_reschedules():
            node.query("SYSTEM FLUSH LOGS")
            return int(
                node.query(
                    f"SELECT count() FROM system.text_log "
                    f"WHERE message ILIKE '%Reschedule processing thread%' "
                    f"AND logger_name ILIKE '%{table_name}%'"
                ).strip()
            )

        before = count_reschedules()

        # The pending recheck is overdue long before this sleep is over.
        time.sleep(15)

        # A paused table reschedules every 5 seconds, so a handful of cycles at most;
        # a zero-delay loop produces thousands of them.
        assert count_reschedules() - before < 50
    finally:
        node.query(f"SYSTEM START {table_name}")
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


BLOCKED_FILES_CAP_PAUSE_FAILPOINT = "object_storage_queue_pause_after_blocked_files_replay_cap"


def test_files_dropped_by_the_replay_cap_are_not_skipped_in_ordered_mode(started_cluster):
    """The replay cap must not let the `processed` pointer move past the dropped files.

    While a foreign-held file blocks its ordering domain, the later files of the domain are
    retained so that they can be replayed as soon as the blocker resolves; beyond
    `max_blocked_files_to_replay` they are dropped and left to the next listing pass. That is
    only safe while nothing of the domain is processed in the meantime: the blocker can
    resolve in the middle of the pass (here: the foreign observation expires and is rechecked
    at a batch boundary), and processing the files listed after the dropped range would
    advance the `processed` pointer past it, so the next pass would treat the dropped files as
    already processed and never ingest them.

    The failpoint parks the listing right after the first file is dropped, which is where the
    foreign `processing` node is released - so the blocker resolves with the dropped range
    still inside this pass and files above it still unlisted.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_replay_cap_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # `max_blocked_files_to_replay` is 1000: one blocker, 1000 retained files, and enough
    # files above them to have both a dropped range and files listed after the blocker
    # resolves.
    files_to_generate = 1102
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_list_objects_batch_size": 100,
            "s3queue_polling_min_timeout_ms": 1000,
            "s3queue_polling_max_timeout_ms": 1000,
            "s3queue_polling_backoff_ms": 0,
            "s3queue_processing_state_cache_ttl_seconds": 1,
        },
    )

    # `test_0.csv` is the smallest path of the only ordering domain, so it blocks all of it.
    conflict_file = f"{files_path}/test_0.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    node.query(f"SYSTEM ENABLE FAILPOINT {BLOCKED_FILES_CAP_PAUSE_FAILPOINT}")
    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The listing parks as soon as the cap drops the first blocked file.
        wait_failpoint_paused(node, BLOCKED_FILES_CAP_PAUSE_FAILPOINT)

        assert get_count() == 0

        # The foreign processor released the file without committing it. The cached
        # observation (TTL 1 s) is already expired by the time the listing resumes, so the
        # blocker is rechecked at the next batch boundary - in the middle of the pass.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")
        time.sleep(2)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BLOCKED_FILES_CAP_PAUSE_FAILPOINT}")

    try:
        # Every file is ingested exactly once: the files dropped by the cap are listed again
        # by a later pass instead of being cut off by an advanced `processed` pointer.
        run_with_retry(lambda x: x == files_to_generate, get_count, retries=180)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_evicted_statuses_do_not_starve_the_listing(started_cluster):
    """Pending rechecks must not prevent the listing from reaching the later files.

    A file skipped because of a foreign `processing` node is rechecked when the cached
    observation expires. The observation lives in the file status cache, which can evict it
    (here: a cache of one element and several foreign-held files). An evicted status must not
    make the recheck due immediately: the failed claim records a fresh observation, which
    evicts the statuses of the other pending files again, and the rechecks would then fill
    every batch, so the listing would never reach the available files of the next batch.

    The deadline of a recheck whose status was evicted must still follow the current TTL:
    after the foreign holds are released, lowering the TTL makes the files retried at once.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_evicted_status_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # The first listing batch holds the foreign-held files, the second one the available files.
    held_files = 3
    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_list_objects_batch_size": held_files,
            "s3queue_metadata_cache_size_elements": 1,
            # The foreign observations stay trusted for the whole test.
            "s3queue_processing_state_cache_ttl_seconds": 300,
        },
    )

    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    for i in range(held_files):
        conflict_node = node.query(f"SELECT sipHash64('{files_path}/test_{i}.csv')").strip()
        zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The available files are processed while the foreign holds remain.
        run_with_retry(lambda x: x == files_to_generate - held_files, get_count, retries=60)

        # The foreign owners release the files without committing them. The evicted statuses
        # were observed with a TTL of 300 seconds; the lowered TTL applies to them as well.
        for i in range(held_files):
            conflict_node = node.query(f"SELECT sipHash64('{files_path}/test_{i}.csv')").strip()
            zk.delete(f"{keeper_path}/processing/{conflict_node}")
        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_processing_state_cache_ttl_seconds = 0"
        )
        run_with_retry(lambda x: x == files_to_generate, get_count, retries=60)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_foreign_processing_rechecks_are_capped(started_cluster):
    """The rechecks of foreign-held files are retained only up to a cap.

    A file skipped because of a foreign `processing` node is kept for a recheck when the
    observation expires. Without a cap the retained objects grow with the number of distinct
    contended files, regardless of the size of the file status cache (here: one element), and
    they are carried over to every following iterator. Beyond `max_foreign_processing_rechecks`
    (1000) the files are not retained and the next listing pass lists them again: every file is
    still ingested once the foreign holds are released.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_rechecks_cap_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    held_files = 1050
    files_to_generate = held_files + 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_list_objects_batch_size": 100,
            "s3queue_metadata_cache_size_elements": 1,
            "s3queue_polling_min_timeout_ms": 1000,
            "s3queue_polling_max_timeout_ms": 1000,
            # The foreign observations stay trusted until the holds are released.
            "s3queue_processing_state_cache_ttl_seconds": 300,
        },
    )

    conflict_nodes = node.query(
        f"SELECT sipHash64(concat('{files_path}/test_', toString(number), '.csv')) FROM numbers({held_files})"
    ).split()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")

    def for_each_conflict_node(apply):
        for begin in range(0, len(conflict_nodes), 100):
            transaction = zk.transaction()
            for conflict_node in conflict_nodes[begin : begin + 100]:
                apply(transaction, f"{keeper_path}/processing/{conflict_node}")
            assert all(not isinstance(r, Exception) for r in transaction.commit())

    for_each_conflict_node(lambda t, path: t.create(path, b"another processor"))

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The available files are processed while the foreign holds remain.
        run_with_retry(lambda x: x == files_to_generate - held_files, get_count, retries=120)
        assert node.contains_in_log(
            "Not retaining more than 1000 rechecks of files processed by another processor"
        )

        # The foreign owners release the files without committing them: both the retained
        # rechecks and the files beyond the cap are retried.
        for_each_conflict_node(lambda t, path: t.delete(path))
        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_processing_state_cache_ttl_seconds = 0"
        )
        run_with_retry(lambda x: x == files_to_generate, get_count, retries=120)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_ordering_barriers_are_capped_in_ordered_mode(started_cluster):
    """The ordering barriers of foreign-held files are retained only up to a cap.

    In Ordered mode a foreign-held file blocks the later files of its ordering domain for the
    rest of the listing pass. With partitioning, every partition is a separate domain, so without
    a cap the retained barriers grow with the number of partitions which have a foreign-held file,
    regardless of the size of the file status cache (here: one element). Beyond
    `max_ordering_barriers` (1000) the rest of the pass is blocked as a whole and left to the next
    listing pass. No later file may be committed past a foreign-held one meanwhile: once the
    foreign holds are released, every file is ingested.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_barriers_cap_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # The available files are listed first. Every partition `p...` has a foreign-held file,
    # and the partitions beyond the cap have a later file as well.
    held_partitions = 1050
    available_files = [(f"{files_path}/a{i}_0.csv", i) for i in range(5)]
    held_files = [(f"{files_path}/p{i:04}_0.csv", i) for i in range(held_partitions)]
    later_files = [(f"{files_path}/p{i:04}_1.csv", i) for i in range(1000, held_partitions)]
    files = available_files + held_files + later_files
    generate_random_files(started_cluster, files_path, len(files), row_num=1, files=files)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_list_objects_batch_size": 100,
            "s3queue_metadata_cache_size_elements": 1,
            "s3queue_polling_min_timeout_ms": 1000,
            "s3queue_polling_max_timeout_ms": 1000,
            # The foreign observations stay trusted until the holds are released.
            "s3queue_processing_state_cache_ttl_seconds": 300,
        },
        partitioning_mode="regex",
        partition_regex=r"(?P<partition>[^_/]+)_(?P<sequence>\d+)",
        partition_component="partition",
    )

    conflict_nodes = node.query(
        f"SELECT sipHash64(concat('{files_path}/p', leftPad(toString(number), 4, '0'), '_0.csv')) FROM numbers({held_partitions})"
    ).split()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")

    def for_each_conflict_node(apply):
        for begin in range(0, len(conflict_nodes), 100):
            transaction = zk.transaction()
            for conflict_node in conflict_nodes[begin : begin + 100]:
                apply(transaction, f"{keeper_path}/processing/{conflict_node}")
            assert all(not isinstance(r, Exception) for r in transaction.commit())

    for_each_conflict_node(lambda t, path: t.create(path, b"another processor"))

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The available files are processed while the foreign holds remain.
        run_with_retry(lambda x: x == len(available_files), get_count, retries=120)
        run_with_retry(
            lambda x: x,
            lambda: node.contains_in_log(
                "Not retaining more than 1000 ordering barriers of files processed by another processor"
            ),
            retries=120,
        )
        assert get_count() == len(available_files)

        # The foreign owners release the files without committing them: the files of every
        # partition are ingested, including the ones blocked beyond the cap.
        for_each_conflict_node(lambda t, path: t.delete(path))
        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING s3queue_processing_state_cache_ttl_seconds = 0"
        )
        run_with_retry(lambda x: x == len(files), get_count, retries=180)
        assert_each_file_inserted_once(node, dst_table_name, len(files))
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


BUCKET_ACQUISITION_FAILPOINT = "object_storage_queue_fail_bucket_acquisition"


def test_files_are_not_lost_after_bucket_acquisition_failure_in_ordered_mode(started_cluster):
    """A failed bucket acquisition must not lose the file taken for it.

    With buckets, the file iterator takes a file from the listing (or from the queue of
    replays of files released by a foreign processor) before it acquires the bucket of the
    file in keeper. When the acquisition throws, that file is neither handed out nor queued
    any more, and a taken replay stayed an ordering barrier of its domain, deferring the later
    files of the domain forever. The iterator must be stopped instead, so that the next
    listing pass lists the files again in order.

    A foreign processor holds `test_1.csv`; the acquisition fails once after the hold is
    released, when the released file and the files behind it are replayed. Every file must be
    ingested.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_bucket_acquisition_failure_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_buckets": 2,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    conflict_file = f"{files_path}/test_1.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        # The table observed the foreign hold.
        run_with_retry(
            lambda x: x == "Processing",
            lambda: node.query(
                f"SELECT status FROM system.s3queue_metadata_cache WHERE file_path LIKE '%{conflict_file}'"
            ).strip(),
        )
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_1.csv'").strip() == "0"

        # The foreign processor releases the file without committing it, and the next
        # bucket acquisition fails.
        node.query(f"SYSTEM ENABLE FAILPOINT {BUCKET_ACQUISITION_FAILPOINT}")
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        run_with_retry(
            lambda x: x,
            lambda: node.contains_in_log("Failpoint-triggered failure to acquire bucket"),
        )
        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BUCKET_ACQUISITION_FAILPOINT}")
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


ORDERING_BARRIER_HAND_OFF_FAILPOINT = "object_storage_queue_fail_ordering_barrier_hand_off"


def test_files_are_not_lost_after_ordering_barrier_hand_off_failure(started_cluster):
    """A failure to record a foreign-held file as an ordering barrier must not lose the file.

    The claim of `test_2.csv` discovers the `processing` node of a foreign processor, and
    recording the file as a blocker of its ordering domain throws (as on a memory limit).
    The file is then tracked nowhere, so the rest of the listing pass has to stay blocked:
    committing `test_3.csv` or `test_4.csv` would advance the `processed` pointer past the
    held file, and it would never be ingested after the foreign processor releases it
    without a commit.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_ordering_barrier_hand_off_failure_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    conflict_file = f"{files_path}/test_2.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    node.query(f"SYSTEM ENABLE FAILPOINT {ORDERING_BARRIER_HAND_OFF_FAILPOINT}")
    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        run_with_retry(
            lambda x: x,
            lambda: node.contains_in_log(
                f"Failpoint-triggered failure to record the ordering barrier of file {conflict_file}"
            ),
        )

        # The next listing pass observes the foreign hold again, this time successfully.
        run_with_retry(
            lambda x: x == "Processing",
            lambda: node.query(
                f"SELECT status FROM system.s3queue_metadata_cache WHERE file_path LIKE '%{conflict_file}'"
            ).strip(),
        )
        run_with_retry(lambda x: x == 2, get_count)
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_2.csv' OR _path LIKE '%test_3.csv' OR _path LIKE '%test_4.csv'").strip() == "0"

        # The foreign processor released the file without committing it.
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {ORDERING_BARRIER_HAND_OFF_FAILPOINT}")
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


RECHECK_BATCH_EXTRACTION_FAILPOINT = "object_storage_queue_fail_recheck_batch_extraction"


def test_pending_rechecks_survive_a_failed_batch_extraction(started_cluster):
    """A failure to extract a batch of due rechecks must leave the pending rechecks intact.

    Two files are held by a foreign processor, so their rechecks are pending. The extraction
    of a batch of due rechecks throws (as on a memory limit). The file iterator
    is retained after the exception in `unordered` mode, and it consults the pending rechecks
    again: both entries must still be there with their objects, and both files must be
    ingested after the foreign processor releases them without a commit.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_recheck_batch_extraction_failure_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 5
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 5,
        },
    )

    conflict_files = [f"{files_path}/test_1.csv", f"{files_path}/test_3.csv"]
    conflict_nodes = [node.query(f"SELECT sipHash64('{file}')").strip() for file in conflict_files]
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    for conflict_node in conflict_nodes:
        zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        run_with_retry(lambda x: x == files_to_generate - len(conflict_files), get_count)

        node.query(f"SYSTEM ENABLE FAILPOINT {RECHECK_BATCH_EXTRACTION_FAILPOINT}")
        run_with_retry(
            lambda x: x,
            # The observations are recorded with a one-second granularity, and every recheck
            # observes its file again, so the deadlines of the two files can drift apart and the
            # failed batch may hold only one of them: the other one is pending either way.
            lambda: node.contains_in_log("Failpoint-triggered failure to extract a batch of"),
        )

        # The foreign processor released the files without committing them.
        for conflict_node in conflict_nodes:
            zk.delete(f"{keeper_path}/processing/{conflict_node}")

        run_with_retry(lambda x: x == files_to_generate, get_count)
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {RECHECK_BATCH_EXTRACTION_FAILPOINT}")
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )


def test_terminal_node_resolves_trusted_foreign_observation_in_ordered_mode(started_cluster):
    """A terminal node must be seen while the observation of a foreign `processing` node is trusted.

    With a positive `processing_state_cache_ttl_seconds`, a file observed as processed by another
    processor is not tried again until the observation expires. But the other processor can fail
    (or commit) the file and remove its `processing` node earlier: the next listing pass must
    discover the terminal node right away, update the cached state, and unblock the later files
    of the ordering domain, instead of waiting for the (here: hour-long) observation to expire.
    """
    node = started_cluster.instances["instance"]

    table_name = f"test_foreign_processing_trusted_terminal_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    files_to_generate = 4
    generate_random_files(started_cluster, files_path, files_to_generate, start_ind=0, row_num=1)

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "s3queue_loading_retries": 100,
            "s3queue_processing_state_cache_ttl_seconds": 3600,
            "s3queue_polling_max_timeout_ms": 1000,
        },
    )

    # `test_1.csv` is held by the foreign processor: `test_2.csv` and `test_3.csv` must wait for it.
    conflict_file = f"{files_path}/test_1.csv"
    conflict_node = node.query(f"SELECT sipHash64('{conflict_file}')").strip()
    zk = started_cluster.get_kazoo_client("zoo1")
    zk.ensure_path(f"{keeper_path}/processing")
    zk.create(f"{keeper_path}/processing/{conflict_node}", b"another processor")

    try:
        create_mv(node, table_name, dst_table_name)

        def get_count():
            return int(node.query(f"SELECT count() FROM {dst_table_name}").strip())

        def get_cached_status():
            return node.query(
                f"SELECT status FROM system.s3queue_metadata_cache "
                f"WHERE file_path LIKE '%{conflict_file}'"
            ).strip()

        run_with_retry(lambda x: x == 1, get_count)
        run_with_retry(lambda x: x == "Processing", get_cached_status)

        # The foreign processor fails the file for good and removes its `processing` node.
        zk.ensure_path(f"{keeper_path}/failed")
        zk.create(
            f"{keeper_path}/failed/{conflict_node}",
            json.dumps(
                {
                    "file_path": conflict_file,
                    "last_processed_timestamp": int(time.time()),
                    "last_exception": "Cannot parse the file",
                    "retries": 100,
                    "processor_id": "0",
                }
            ).encode(),
        )
        zk.delete(f"{keeper_path}/processing/{conflict_node}")

        # The terminal node is discovered long before the observation expires,
        # and the files after the failed one follow.
        run_with_retry(lambda x: x == "Failed", get_cached_status)
        run_with_retry(lambda x: x == files_to_generate - 1, get_count)
        assert node.query(f"SELECT count() FROM {dst_table_name} WHERE _path LIKE '%test_1.csv'").strip() == "0"
        assert_each_file_inserted_once(node, dst_table_name, files_to_generate - 1)
    finally:
        node.query(
            f"""
        DROP TABLE IF EXISTS {dst_table_name};
        DROP TABLE IF EXISTS {table_name};
        """
        )
