import concurrent.futures

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

from .prometheus_test_utils import (
    convert_metrics_metadata_to_protobuf,
    convert_time_series_to_protobuf,
    execute_query_via_http_api,
    get_response_to_remote_write,
    remote_pb2,
    types_pb2,
)

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/prometheus_dist.xml",
        "configs/config.d/two_shards_dist.xml",
        "configs/config.d/two_shards_restricted_dist.xml",
    ],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)

START_TIME = 1724112000
# A timestamp carrying milliseconds: a shard declaring whole seconds would round it away.
SUB_SECOND_TIME = START_TIME + 0.25
SUB_SECOND_MS = int(round(SUB_SECOND_TIME * 1000))
# Pauses a remote write between its shard-target check and its INSERT.
BEFORE_INSERT = "prometheus_remote_write_before_insert"
# Eight fixed hosts: the sharding hash is stable, so the split across the two shards is the same
# on every run, and with eight distinct keys both shards receive rows.
HOSTS = [f"h{i}" for i in range(8)]

# The user of the `two_shards_restricted` cluster entry: it may select and insert the two shard
# databases, which is all the generated shard read and the shard INSERT ask of it.
CLUSTER_SHARD_USER = "prom_cluster_shard_user"
# What the probe used to select from over that connection, and now does without.
HIDDEN_SYSTEM_TABLES = ["tables", "columns"]

# The user of the `two_shards_column_granted` cluster entry: it holds the shard INSERT column by
# column, which is all a remote write sends, and nothing that lets it read a table's metadata.
CLUSTER_COLUMN_USER = "prom_cluster_column_user"
# The columns a remote write sends, and so the only ones the shard INSERT names.
WRITTEN_COLUMNS = "metric_name, tags, samples"

# The metric family a sample and its metadata are sent under, and the metadata sent with it: a
# wrapper declaring only the columns above has no column any of the three could travel in.
METADATA_METRIC = "metadata_metric"
METADATA_HELP = "Metadata carried with the samples"
METADATA_UNIT = "seconds"


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.query("CREATE DATABASE shard_0")
        node.query("CREATE DATABASE shard_1")
        node.query("CREATE TABLE shard_0.ts_local ENGINE=TimeSeries")
        node.query("CREATE TABLE shard_1.ts_local ENGINE=TimeSeries")
        node.query(
            "CREATE TABLE prom_dist AS shard_0.ts_local "
            "ENGINE = Distributed(two_shards_dist, '', ts_local, cityHash64(tags['host']))"
        )
        # Same outer schema, wrong engine: an ordinary INSERT would accept these rows, and no
        # prometheus read surface could ever return them.
        node.query(
            "CREATE TABLE shard_0.mt_bad AS shard_0.ts_local ENGINE = MergeTree ORDER BY tuple()"
        )
        node.query(
            "CREATE TABLE shard_1.mt_bad AS shard_1.ts_local ENGINE = MergeTree ORDER BY tuple()"
        )
        node.query(
            "CREATE TABLE prom_dist_bad AS shard_0.ts_local "
            "ENGINE = Distributed(two_shards_dist, '', mt_bad, cityHash64(tags['host']))"
        )
        # The right shards behind a wrapper declaring a coarser samples type than they hold:
        # the sink would round every sample to whole seconds before it reached a shard.
        node.query(
            "CREATE TABLE prom_dist_coarse (metric_name String, tags Map(String, String), "
            "samples Array(Tuple(DateTime64(0), Float64))) "
            "ENGINE = Distributed(two_shards_dist, '', ts_local, cityHash64(tags['host']))"
        )
        # The same coarser samples type behind a wrapper that also declares the metadata columns.
        node.query(
            "CREATE TABLE prom_dist_coarse_full (metric_name String, tags Map(String, String), "
            "samples Array(Tuple(DateTime64(0), Float64)), metric_family String, type String, "
            "unit String, help String) "
            "ENGINE = Distributed(two_shards_dist, '', ts_local, cityHash64(tags['host']))"
        )
        # Two shards and no sharding key: the sink refuses this unless the caller picks a shard.
        node.query(
            "CREATE TABLE prom_dist_keyless AS shard_0.ts_local "
            "ENGINE = Distributed(two_shards_dist, '', ts_local)"
        )
        # A TimeSeries table of another samples type, to swap in under a shard-local name:
        # its engine says nothing about the samples the sink would round into it.
        node.query(
            "CREATE TABLE shard_0.ts_coarse (samples Array(Tuple(DateTime64(0), Float64))) "
            "ENGINE = TimeSeries"
        )

        # The cluster entry names this user, so it exists before the wrapper is first used. Its
        # grants are the databases' and nothing more: the selector and the sink of a TimeSeries
        # table read and write its inner tables by name, on the caller's own context.
        node.query(f"CREATE USER {CLUSTER_SHARD_USER} IDENTIFIED WITH no_password")
        node.query(f"GRANT SELECT, INSERT ON shard_0.* TO {CLUSTER_SHARD_USER}")
        node.query(f"GRANT SELECT, INSERT ON shard_1.* TO {CLUSTER_SHARD_USER}")
        # Its own shard tables, so the exact counts of the other tests are untouched.
        node.query("CREATE TABLE shard_0.ts_restricted ENGINE=TimeSeries")
        node.query("CREATE TABLE shard_1.ts_restricted ENGINE=TimeSeries")
        node.query(
            "CREATE TABLE prom_restricted AS shard_0.ts_restricted "
            "ENGINE = Distributed(two_shards_restricted, '', ts_restricted, cityHash64(tags['host']))"
        )
        # The same credentials over a shard target the probe must still refuse.
        node.query(
            "CREATE TABLE prom_restricted_bad AS shard_0.ts_restricted "
            "ENGINE = Distributed(two_shards_restricted, '', mt_bad, cityHash64(tags['host']))"
        )

        # The other cluster entry names this user, again before the wrapper is first used. Its own
        # shard tables once more, so the exact counts of the other tests are untouched.
        node.query(f"CREATE USER {CLUSTER_COLUMN_USER} IDENTIFIED WITH no_password")
        node.query("CREATE TABLE shard_0.ts_column_granted ENGINE=TimeSeries")
        node.query("CREATE TABLE shard_1.ts_column_granted ENGINE=TimeSeries")
        for shard_db in ("shard_0", "shard_1"):
            # Only the columns the shard INSERT names, on the table it names: a grant on the table
            # itself would carry SHOW COLUMNS on it and leave nothing for the probe to be denied.
            node.query(
                f"GRANT INSERT({WRITTEN_COLUMNS}) ON {shard_db}.ts_column_granted TO {CLUSTER_COLUMN_USER}"
            )
            # The same on the decoy, so its refusal is the engine check rather than an access error.
            node.query(
                f"GRANT INSERT({WRITTEN_COLUMNS}) ON {shard_db}.mt_bad TO {CLUSTER_COLUMN_USER}"
            )
            # The sink writes the inner tables of a TimeSeries table by name, on the caller's own
            # context: they are named after the outer table's UUID, and hold no outer column.
            ts_uuid = node.query(
                f"SELECT uuid FROM system.tables WHERE database = '{shard_db}' AND name = 'ts_column_granted'"
            ).strip()
            for inner in node.query(
                f"SELECT name FROM system.tables WHERE database = '{shard_db}' AND endsWith(name, '{ts_uuid}')"
            ).split():
                node.query(
                    f"GRANT INSERT ON {shard_db}.`{inner}` TO {CLUSTER_COLUMN_USER}"
                )
        # Declaring only the columns a write sends, so the shard INSERT names no more than those.
        node.query(
            "CREATE TABLE prom_column_granted (metric_name String, tags Map(String, String), "
            "samples Array(Tuple(DateTime64(3), Float64))) "
            "ENGINE = Distributed(two_shards_column_granted, '', ts_column_granted, cityHash64(tags['host']))"
        )
        # The same columns and the same credentials over a shard target that must still be refused.
        node.query(
            "CREATE TABLE prom_column_granted_bad AS prom_column_granted "
            "ENGINE = Distributed(two_shards_column_granted, '', mt_bad, cityHash64(tags['host']))"
        )
        node.query(
            "CREATE TABLE prom_column_granted_replicated AS prom_column_granted "
            "ENGINE = Distributed(one_shard_column_granted_replicated, '', ts_column_granted)"
        )
        # Over the same credentials, shard tables of their own the cluster user may write on shard_0 only.
        node.query("CREATE TABLE shard_0.ts_half_granted ENGINE=TimeSeries")
        node.query("CREATE TABLE shard_1.ts_half_granted ENGINE=TimeSeries")
        grant_half_granted("GRANT", "shard_0")
        node.query(
            "CREATE TABLE prom_half_granted AS prom_column_granted "
            "ENGINE = Distributed(two_shards_column_granted, '', ts_half_granted, cityHash64(tags['host']))"
        )

        # Wrappers retyped away from the outer schema a TimeSeries table generates for itself, over
        # shard tables of their own, so the exact counts of the other tests are untouched.
        node.query("CREATE TABLE shard_0.ts_retyped ENGINE=TimeSeries")
        node.query("CREATE TABLE shard_1.ts_retyped ENGINE=TimeSeries")
        node.query(
            "CREATE TABLE prom_retyped_name (metric_name Int64, tags Map(String, String), "
            "samples Array(Tuple(DateTime64(3), Float64)), metric_family String, type String, "
            "unit String, help String) "
            "ENGINE = Distributed(two_shards_dist, '', ts_retyped, cityHash64(tags['host']))"
        )
        # Only `type` is retyped: the other three metadata columns are declared as the shards declare them.
        node.query(
            "CREATE TABLE prom_retyped_metadata (metric_name String, tags Map(String, String), "
            "samples Array(Tuple(DateTime64(3), Float64)), metric_family String, type Int64, "
            "unit String, help String) "
            "ENGINE = Distributed(two_shards_dist, '', ts_retyped, cityHash64(tags['host']))"
        )
        # No `metric_name` at all, which every sample is written with.
        node.query(
            "CREATE TABLE prom_no_metric_name (tags Map(String, String), "
            "samples Array(Tuple(DateTime64(3), Float64))) "
            "ENGINE = Distributed(two_shards_dist, '', ts_retyped, cityHash64(tags['host']))"
        )
        # The same shards declared as they are: what the ones above would be without the retyping.
        node.query(
            "CREATE TABLE prom_retyped_ok AS shard_0.ts_retyped "
            "ENGINE = Distributed(two_shards_dist, '', ts_retyped, cityHash64(tags['host']))"
        )
        yield cluster
    finally:
        cluster.shutdown()


def grant_half_granted(statement, shard_db):
    """GRANT or REVOKE the cluster user's INSERT on one shard's `ts_half_granted` and its inner tables."""
    preposition = "TO" if statement == "GRANT" else "FROM"
    ts_uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{shard_db}' AND name = 'ts_half_granted'"
    ).strip()
    tables = ["ts_half_granted"] + node.query(
        f"SELECT name FROM system.tables WHERE database = '{shard_db}' AND endsWith(name, '{ts_uuid}')"
    ).split()
    for table in tables:
        node.query(
            f"{statement} INSERT ON {shard_db}.`{table}` {preposition} {CLUSTER_COLUMN_USER}"
        )


def grant_inner_denied(statement, shard_db):
    """GRANT or REVOKE the cluster user's INSERT on one shard's `ts_inner_denied` inner tables."""
    preposition = "TO" if statement == "GRANT" else "FROM"
    ts_uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = '{shard_db}' AND name = 'ts_inner_denied'"
    ).strip()
    for table in node.query(
        f"SELECT name FROM system.tables WHERE database = '{shard_db}' AND endsWith(name, '{ts_uuid}')"
    ).split():
        node.query(
            f"{statement} INSERT ON {shard_db}.`{table}` {preposition} {CLUSTER_COLUMN_USER}"
        )


def write(path, metric_name, hosts=("h0",)):
    """One sample per host, staggered so the samples of a batch stay distinct."""
    time_series = [
        ({"__name__": metric_name, "host": host}, {START_TIME + i: float(i)})
        for i, host in enumerate(hosts)
    ]
    return get_response_to_remote_write(
        node.ip_address, 9093, path, convert_time_series_to_protobuf(time_series)
    )


def write_one(path, metric_name, host, timestamp):
    """One sample, at a timestamp a shard of a coarser samples type could not hold."""
    return get_response_to_remote_write(
        node.ip_address,
        9093,
        path,
        convert_time_series_to_protobuf(
            [({"__name__": metric_name, "host": host}, {timestamp: 1.0})]
        ),
    )


def write_with_metadata(path, metric_name):
    """One sample and the metadata of its family, in the one request a sender sends both in."""
    write_request = convert_time_series_to_protobuf(
        [({"__name__": metric_name, "host": "h0"}, {START_TIME: 1.0})]
    )
    write_request.metadata.extend(
        convert_metrics_metadata_to_protobuf(
            [(metric_name, "GAUGE", METADATA_HELP, METADATA_UNIT)]
        ).metadata
    )
    return get_response_to_remote_write(node.ip_address, 9093, path, write_request)


def count_on_the_shards(wrapper, metric_name, flush=True, table="ts_local"):
    if flush:
        node.query(f"SYSTEM FLUSH DISTRIBUTED {wrapper}")
    return int(
        node.query(
            f"SELECT (SELECT count() FROM timeSeriesTags(shard_0.{table}) WHERE metric_name = '{metric_name}')"
            f" + (SELECT count() FROM timeSeriesTags(shard_1.{table}) WHERE metric_name = '{metric_name}')"
        )
    )


def metadata_on_the_shards(metric_family, table="ts_local"):
    """The `type`, `help` and `unit` stored for a metric family, from both shards: a metadata row
    carries no tags, so the sharding key always puts it on one of the two."""
    return node.query(
        f"SELECT type, help, unit FROM timeSeriesMetrics(shard_0.{table})"
        f" WHERE metric_family = '{metric_family}'"
        " UNION ALL "
        f"SELECT type, help, unit FROM timeSeriesMetrics(shard_1.{table})"
        f" WHERE metric_family = '{metric_family}'"
    )


def rows_on_the_retyped_shards():
    """Every series and every metric family the shard tables behind the retyped wrappers hold: a name or
    a family a write corrupted is counted whatever the corruption turned it into."""
    return node.query(
        "SELECT (SELECT count() FROM timeSeriesTags(shard_0.ts_retyped))"
        " + (SELECT count() FROM timeSeriesTags(shard_1.ts_retyped))"
        " + (SELECT count() FROM timeSeriesMetrics(shard_0.ts_retyped))"
        " + (SELECT count() FROM timeSeriesMetrics(shard_1.ts_retyped))"
    ).strip()


def test_remote_write_rejects_non_timeseries_shards():
    """The wrapper declares no remote database, so each shard resolves `mt_bad` in its own default
    database - the case the initiator cannot answer with its own `currentDatabase()`."""
    response = write("/bad/write", "bad_metric")
    assert response.status_code >= 400
    assert "UNEXPECTED_TABLE_ENGINE" in response.text
    # Both entries of this cluster share an address, so the refusal names the table each shard resolves
    # rather than a bare count that points at neither of them.
    assert "(shard_0.mt_bad)" in response.text, response.text
    assert "(shard_1.mt_bad)" in response.text, response.text
    # Nothing was written anywhere, on either shard.
    assert (
        node.query(
            "SELECT (SELECT count() FROM shard_0.mt_bad) + (SELECT count() FROM shard_1.mt_bad)"
        ).strip()
        == "0"
    )


def test_remote_write_rejects_a_mismatching_time_series_type():
    response = write("/coarse/write", "coarse_metric")
    assert response.status_code >= 400
    assert "INCOMPATIBLE_SCHEMA" in response.text
    # The refusal names both types, and nothing was written to either shard.
    assert "Array(Tuple(DateTime64(0), Float64))" in response.text
    assert "Array(Tuple(DateTime64(3), Float64))" in response.text
    # The shard's own type is named beside the replica and the name that replica resolves. Both entries of
    # this cluster share an address, so only that name tells the two shards apart.
    assert "Array(Tuple(DateTime64(3), Float64)) on " in response.text, response.text
    assert "(shard_0.ts_local)" in response.text, response.text
    assert "(shard_1.ts_local)" in response.text, response.text
    assert count_on_the_shards("prom_dist_coarse", "coarse_metric") == 0


def test_remote_write_over_distributed():
    response = write("/dist/write", "dist_metric", HOSTS)
    assert response.status_code == 204, response.text

    # Every sample lands exactly once across the shards, and the fixed hash split fills both. Only this
    # metric is counted: other tests write into the same shard tables, in whatever order they run.
    def samples_on(shard_db):
        return (
            f"(SELECT sum(length(samples)) FROM timeSeriesData({shard_db}.ts_local) WHERE id IN "
            f"(SELECT id FROM timeSeriesTags({shard_db}.ts_local) WHERE metric_name = 'dist_metric'))"
        )

    assert_eq_with_retry(
        node,
        f"SELECT {samples_on('shard_0')} + {samples_on('shard_1')}",
        str(len(HOSTS)),
    )
    assert int(node.query(f"SELECT {samples_on('shard_0')}")) > 0
    assert int(node.query(f"SELECT {samples_on('shard_1')}")) > 0

    # Written data reads back through PromQL over the wrapper, in SQL and over HTTP.
    evaluation_time = START_TIME + len(HOSTS)
    sql_result = node.query(
        f"SELECT count() FROM prometheusQuery(prom_dist, 'dist_metric', {evaluation_time})"
    )
    assert int(sql_result) == len(HOSTS)
    http_result = execute_query_via_http_api(
        node.ip_address, 9093, "/api/v1/query", "count(dist_metric)", evaluation_time
    )
    assert f'"{len(HOSTS)}"' in http_result


def test_remote_write_over_distributed_drops_native_histograms():
    """A Distributed table passes no native histograms to its shards, even to shards storing them: they are
    dropped and counted, while the float samples of the same request are written."""
    histogram = types_pb2.Histogram(
        count_int=1,
        sum=1,
        positive_spans=[types_pb2.BucketSpan(offset=0, length=1)],
        positive_deltas=[1],
        timestamp=START_TIME * 1000,
    )
    write_request = remote_pb2.WriteRequest()
    for metric_name, host, samples in [
        ("dist_histograms_only", "h0", {}),
        ("dist_histograms_and_samples", "h1", {START_TIME * 1000: 1.0}),
    ]:
        time_series = write_request.timeseries.add()
        time_series.labels.extend(
            [types_pb2.Label(name="__name__", value=metric_name), types_pb2.Label(name="host", value=host)]
        )
        time_series.histograms.append(histogram)
        for timestamp_ms, value in samples.items():
            time_series.samples.append(types_pb2.Sample(timestamp=timestamp_ms, value=value))

    def event(name):
        return int(node.query(f"SELECT sum(value) FROM system.events WHERE event = '{name}'"))

    def stored(metric_name, column):
        return int(
            node.query(
                "SELECT "
                + " + ".join(
                    f"(SELECT sum(length({column})) FROM timeSeriesSamples({shard_db}.ts_local) WHERE id IN "
                    f"(SELECT id FROM timeSeriesTags({shard_db}.ts_local) WHERE metric_name = '{metric_name}'))"
                    for shard_db in ("shard_0", "shard_1")
                )
            )
        )

    histograms_before = event("PrometheusRemoteWriteHistograms")
    dropped_before = event("PrometheusRemoteWriteDroppedHistograms")
    response = get_response_to_remote_write(node.ip_address, 9093, "/dist/write", write_request)
    assert response.status_code == 204, response.text

    assert stored("dist_histograms_and_samples", "samples") == 1
    assert stored("dist_histograms_and_samples", "histograms") == 0
    # A series with histograms only has nothing left to write, so it gets no row of the tags table either.
    assert count_on_the_shards("prom_dist", "dist_histograms_only") == 0
    assert event("PrometheusRemoteWriteHistograms") == histograms_before + 2
    assert event("PrometheusRemoteWriteDroppedHistograms") == dropped_before + 2

    # A request of exemplars only writes nothing, and is accepted.
    exemplars_before = event("PrometheusRemoteWriteDroppedExemplars")
    exemplar_request = remote_pb2.WriteRequest()
    time_series = exemplar_request.timeseries.add()
    time_series.labels.extend(
        [types_pb2.Label(name="__name__", value="dist_exemplar_only"), types_pb2.Label(name="host", value="h2")]
    )
    time_series.exemplars.append(types_pb2.Exemplar(value=1.0, timestamp=START_TIME * 1000))
    response = get_response_to_remote_write(node.ip_address, 9093, "/dist/write", exemplar_request)
    assert response.status_code == 204, response.text
    assert count_on_the_shards("prom_dist", "dist_exemplar_only") == 0
    assert event("PrometheusRemoteWriteDroppedExemplars") == exemplars_before + 1


def test_remote_write_over_distributed_ignores_async_insert():
    """A queued batch would be flushed after the shard-target check, into whatever answers to
    the shard-local name by then, so this path always inserts in the foreground."""
    async_inserts_before = int(
        node.query(
            "SELECT sum(value) FROM system.events WHERE event = 'AsyncInsertQuery'"
        )
    )
    response = write("/dist/write?async_insert=1", "async_dist_metric", HOSTS)
    assert response.status_code == 204, response.text

    # The samples are on the shards, and no asynchronous insert ran: the batch never waited in
    # the queue for a busy timeout before reaching them.
    on_the_shards = count_on_the_shards("prom_dist", "async_dist_metric", flush=False)
    assert on_the_shards == len(HOSTS)
    assert (
        int(
            node.query(
                "SELECT sum(value) FROM system.events WHERE event = 'AsyncInsertQuery'"
            )
        )
        == async_inserts_before
    )


def test_remote_write_refuses_insert_shard_id():
    """A plain INSERT with insert_shard_id = 1 sends the batch to shard 1 whatever the key says; the
    endpoint refuses it instead, so a 204 always means the wrapper's own placement."""
    response = write("/dist/write?insert_shard_id=1", "pinned_metric", HOSTS)
    assert response.status_code == 400
    assert "BAD_ARGUMENTS" in response.text
    assert "does not accept insert_shard_id" in response.text
    assert count_on_the_shards("prom_dist", "pinned_metric") == 0


def test_remote_write_refuses_insert_shard_id_from_the_profile():
    """The same refusal when the setting comes from the profile rather than the URL."""
    node.query(
        "CREATE USER prom_pinned IDENTIFIED WITH no_password SETTINGS insert_shard_id = 1"
    )
    node.query("GRANT INSERT ON default.prom_dist TO prom_pinned")
    try:
        response = write(
            "/dist/write?user=prom_pinned&password=", "profile_metric", HOSTS
        )
        assert response.status_code == 400
        assert "does not accept insert_shard_id" in response.text
        assert count_on_the_shards("prom_dist", "profile_metric") == 0
    finally:
        node.query("DROP USER prom_pinned")


def test_remote_write_refuses_one_random_shard_on_a_keyless_wrapper():
    # Without a shard choice the sink itself refuses a keyless multi-shard wrapper...
    response = write("/keyless/write", "random_metric", HOSTS)
    assert response.status_code >= 400
    assert "no sharding key provided" in response.text
    # ...and the setting that would let it scatter whole batches over random shards is refused first.
    response = write(
        "/keyless/write?insert_distributed_one_random_shard=1", "random_metric", HOSTS
    )
    assert response.status_code == 400
    assert "BAD_ARGUMENTS" in response.text
    assert (
        "does not accept insert_shard_id or insert_distributed_one_random_shard"
        in response.text
    )
    assert count_on_the_shards("prom_dist_keyless", "random_metric") == 0


def test_remote_write_refuses_a_shard_target_swapped_after_the_check():
    """A same-schema MergeTree table swapped in under a shard-local name after the check is refused
    by the shard as it would write it: nothing lands, and the write is not acknowledged.
    """
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    swapped = False
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {BEFORE_INSERT}")
        # `h3` hashes to shard_0: the whole batch goes to the shard whose target is swapped meanwhile.
        pending = pool.submit(write, "/dist/write", "swapped_metric", ("h3",))
        node.query(f"SYSTEM WAIT FAILPOINT {BEFORE_INSERT} PAUSE", timeout=60)
        node.query("EXCHANGE TABLES shard_0.ts_local AND shard_0.mt_bad")
        swapped = True
        node.query(f"SYSTEM NOTIFY FAILPOINT {BEFORE_INSERT}")
        response = pending.result(timeout=60)
        assert response.status_code >= 500, response.text
        assert "UNEXPECTED_TABLE_ENGINE" in response.text
        # The shard names the engine it found under the name and the one the INSERT expects.
        assert "engine MergeTree" in response.text
        assert "expects TimeSeries" in response.text
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BEFORE_INSERT}")
        pool.shutdown(wait=True)
        if swapped:
            node.query("EXCHANGE TABLES shard_0.ts_local AND shard_0.mt_bad")

    # The decoy took nothing under the TimeSeries name, nothing reached a TimeSeries table, and the
    # retry lands once the name is right again.
    assert int(node.query("SELECT count() FROM shard_0.mt_bad")) == 0
    assert count_on_the_shards("prom_dist", "swapped_metric") == 0
    assert write("/dist/write", "swapped_metric", ("h3",)).status_code == 204
    assert count_on_the_shards("prom_dist", "swapped_metric") == 1


def test_remote_write_refuses_another_time_series_type_swapped_after_the_check():
    """A TimeSeries table of another samples type swapped in under a shard-local name is refused
    too: its engine passes, and the sink would round every sample into it and answer 204.
    """
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    swapped = False
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {BEFORE_INSERT}")
        # `h3` hashes to shard_0: the whole batch goes to the shard whose target is swapped meanwhile.
        pending = pool.submit(
            write_one, "/dist/write", "coarse_swapped_metric", "h3", SUB_SECOND_TIME
        )
        node.query(f"SYSTEM WAIT FAILPOINT {BEFORE_INSERT} PAUSE", timeout=60)
        node.query("EXCHANGE TABLES shard_0.ts_local AND shard_0.ts_coarse")
        swapped = True
        node.query(f"SYSTEM NOTIFY FAILPOINT {BEFORE_INSERT}")
        response = pending.result(timeout=60)
        # A 4xx would have Prometheus drop the batch; this refusal is the retryable kind.
        assert response.status_code >= 500, response.text
        assert "INCOMPATIBLE_SCHEMA" in response.text
        # The shard names the type it declares under the name and the one the INSERT expects.
        assert "Array(Tuple(DateTime64(0), Float64))" in response.text
        assert "Array(Tuple(DateTime64(3), Float64))" in response.text
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BEFORE_INSERT}")
        pool.shutdown(wait=True)
        if swapped:
            node.query("EXCHANGE TABLES shard_0.ts_local AND shard_0.ts_coarse")

    # The decoy took no rounded sample under the TimeSeries name, nothing reached a shard of the
    # wrapper's own type, and the retry keeps the milliseconds the decoy would have dropped.
    assert (
        node.query(
            "SELECT (SELECT count() FROM timeSeriesData(shard_0.ts_coarse))"
            " + (SELECT count() FROM timeSeriesTags(shard_0.ts_coarse))"
        ).strip()
        == "0"
    )
    assert count_on_the_shards("prom_dist", "coarse_swapped_metric") == 0
    assert (
        write_one(
            "/dist/write", "coarse_swapped_metric", "h3", SUB_SECOND_TIME
        ).status_code
        == 204
    )
    assert count_on_the_shards("prom_dist", "coarse_swapped_metric") == 1
    assert (
        node.query(
            "SELECT sum(arrayCount(s -> toUnixTimestamp64Milli(s.1) = "
            f"{SUB_SECOND_MS}, samples)) FROM timeSeriesData(shard_0.ts_local)"
        ).strip()
        == "1"
    )


def test_remote_write_refuses_a_distributed_table_swapped_after_the_check():
    """A same-schema Distributed table swapped in under a shard-local name is refused by the shard,
    rather than passing the requirement on to the TimeSeries table behind it.
    """
    node.query("CREATE TABLE shard_1.ts_nested ENGINE=TimeSeries")
    node.query(
        "CREATE TABLE shard_0.dist_nested AS shard_0.ts_local "
        "ENGINE = Distributed(two_shards_dist, shard_1, ts_nested, cityHash64(tags['host']))"
    )
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    swapped = False
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {BEFORE_INSERT}")
        # `h3` hashes to shard_0: the whole batch goes to the shard whose target is swapped meanwhile.
        pending = pool.submit(write, "/dist/write", "nested_swapped_metric", ("h3",))
        node.query(f"SYSTEM WAIT FAILPOINT {BEFORE_INSERT} PAUSE", timeout=60)
        node.query("EXCHANGE TABLES shard_0.ts_local AND shard_0.dist_nested")
        swapped = True
        node.query(f"SYSTEM NOTIFY FAILPOINT {BEFORE_INSERT}")
        response = pending.result(timeout=60)
        assert response.status_code >= 500, response.text
        assert "UNEXPECTED_TABLE_ENGINE" in response.text
        assert "engine Distributed" in response.text
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BEFORE_INSERT}")
        pool.shutdown(wait=True)
        if swapped:
            node.query("EXCHANGE TABLES shard_0.ts_local AND shard_0.dist_nested")

    # Nothing went through the decoy, and the retry lands once the name is right again.
    nested = "SELECT count() FROM timeSeriesTags(shard_1.ts_nested) WHERE metric_name = 'nested_swapped_metric'"
    assert int(node.query(nested)) == 0
    assert count_on_the_shards("prom_dist", "nested_swapped_metric") == 0
    assert write("/dist/write", "nested_swapped_metric", ("h3",)).status_code == 204
    assert count_on_the_shards("prom_dist", "nested_swapped_metric") == 1
    node.query("DROP TABLE shard_0.dist_nested SYNC")
    node.query("DROP TABLE shard_1.ts_nested SYNC")


def test_remote_write_refuses_a_wrapper_altered_after_the_block_is_built():
    """The wrapper itself retyped between building the block and inserting it: the write is refused
    before any row is pushed, instead of handing the old columns to a pipeline of the new types."""
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    altered = False
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {BEFORE_INSERT}")
        pending = pool.submit(write, "/dist/write", "altered_wrapper_metric", ("h3",))
        node.query(f"SYSTEM WAIT FAILPOINT {BEFORE_INSERT} PAUSE", timeout=60)
        node.query("ALTER TABLE prom_dist MODIFY COLUMN metric_name Array(UInt8)")
        altered = True
        node.query(f"SYSTEM NOTIFY FAILPOINT {BEFORE_INSERT}")
        response = pending.result(timeout=60)
        assert response.status_code >= 500, response.text
        assert "INCOMPATIBLE_SCHEMA" in response.text
        assert "changed its columns during the remote write" in response.text
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BEFORE_INSERT}")
        pool.shutdown(wait=True)
        if altered:
            node.query("ALTER TABLE prom_dist MODIFY COLUMN metric_name String")

    # The server is still up, nothing reached a shard, and the retry lands once the wrapper is back.
    assert count_on_the_shards("prom_dist", "altered_wrapper_metric") == 0
    assert write("/dist/write", "altered_wrapper_metric", ("h3",)).status_code == 204
    assert count_on_the_shards("prom_dist", "altered_wrapper_metric") == 1


def test_the_cluster_user_needs_no_temporary_table_grant():
    """The read ships `timeSeriesSelector(...)` to every shard, where it runs as the cluster's user:
    a selector that is not readonly would ask that user for CREATE TEMPORARY TABLE on every read.
    """
    # The premise: this user holds the two shard databases and nothing else.
    denied = node.query_and_get_error(
        "CREATE TEMPORARY TABLE t (x UInt8) ENGINE = Memory", user=CLUSTER_SHARD_USER
    )
    assert "CREATE TEMPORARY TABLE" in denied, denied

    response = write("/restricted/write", "no_temp_table_metric", HOSTS)
    assert response.status_code == 204, response.text
    assert count_on_the_shards(
        "prom_restricted", "no_temp_table_metric", table="ts_restricted"
    ) == len(HOSTS)

    # And every sample reads back over that same connection, in SQL and over HTTP.
    evaluation_time = START_TIME + len(HOSTS)
    sql_result = node.query(
        f"SELECT count() FROM prometheusQuery(prom_restricted, 'no_temp_table_metric', {evaluation_time})"
    )
    assert int(sql_result) == len(HOSTS)
    http_result = execute_query_via_http_api(
        node.ip_address,
        9093,
        "/restricted_api/v1/query",
        "count(no_temp_table_metric)",
        evaluation_time,
    )
    assert f'"{len(HOSTS)}"' in http_result


def test_the_probe_asks_the_cluster_user_no_more_than_the_shards_do():
    """The shard-target check runs over the cluster's own connection, so it may ask that user for
    nothing the generated shard read and the shard INSERT do: here it may not read `system` at all.
    """
    try:
        for system_table in HIDDEN_SYSTEM_TABLES:
            # Permissive for everyone else first, so only this user's view of the table is emptied.
            node.query(
                f"CREATE ROW POLICY p_rest_{system_table} ON system.{system_table} "
                f"USING 1 TO ALL EXCEPT {CLUSTER_SHARD_USER}"
            )
            node.query(
                f"CREATE ROW POLICY p_hide_{system_table} ON system.{system_table} "
                f"USING 0 TO {CLUSTER_SHARD_USER}"
            )
        # The premise: as the cluster user the real shard read and the real shard INSERT both run...
        node.query(
            f"SELECT count() FROM timeSeriesSelector(shard_0.ts_restricted, 'premise_metric', 0, {START_TIME}, 'samples')",
            user=CLUSTER_SHARD_USER,
        )
        node.query(
            "INSERT INTO shard_0.ts_restricted (metric_name, tags, samples) VALUES "
            f"('premise_metric', map('host', 'h3'), [(toDateTime64({START_TIME}, 3), 1)])",
            user=CLUSTER_SHARD_USER,
        )
        # ...while the tables the probe used to select from hold no row it may see.
        for system_table in HIDDEN_SYSTEM_TABLES:
            hidden = node.query(
                f"SELECT count() FROM system.{system_table}", user=CLUSTER_SHARD_USER
            )
            assert hidden.strip() == "0", hidden

        # A remote write through the wrapper is acknowledged, and every sample is on the shards.
        response = write("/restricted/write", "restricted_metric", HOSTS)
        assert response.status_code == 204, response.text
        assert count_on_the_shards(
            "prom_restricted", "restricted_metric", table="ts_restricted"
        ) == len(HOSTS)

        # And a PromQL read over the same connection answers from the shards it just wrote.
        evaluation_time = START_TIME + len(HOSTS)
        sql_result = node.query(
            f"SELECT count() FROM prometheusQuery(prom_restricted, 'restricted_metric', {evaluation_time})"
        )
        assert int(sql_result) == len(HOSTS)

        # Not vacuous: over the very same credentials the probe still refuses a shard target it must.
        engine_error = node.query_and_get_error(
            f"SELECT count() FROM prometheusQuery(prom_restricted_bad, 'restricted_metric', {evaluation_time})"
        )
        assert "are not TimeSeries tables" in engine_error, engine_error
    finally:
        for system_table in HIDDEN_SYSTEM_TABLES:
            node.query(
                f"DROP ROW POLICY IF EXISTS p_hide_{system_table} ON system.{system_table}"
            )
            node.query(
                f"DROP ROW POLICY IF EXISTS p_rest_{system_table} ON system.{system_table}"
            )


def test_the_probe_accepts_a_cluster_user_granted_only_the_written_columns():
    """The narrower sibling: a column-level INSERT is all the shard write asks for, and it carries no
    right to read metadata, so the shard-target check may not ask that user for it either.
    """
    # The premise: as the cluster user the real shard INSERT runs...
    node.query(
        f"INSERT INTO shard_0.ts_column_granted ({WRITTEN_COLUMNS}) VALUES "
        f"('premise_metric', map('host', 'h3'), [(toDateTime64({START_TIME}, 3), 1)])",
        user=CLUSTER_COLUMN_USER,
    )
    # ...while both statements the probe makes on a remote replica are denied it.
    for statement in ("SHOW CREATE TABLE", "DESC TABLE"):
        denied = node.query_and_get_error(
            f"{statement} shard_0.ts_column_granted", user=CLUSTER_COLUMN_USER
        )
        assert "Not enough privileges" in denied, denied

    # A remote write through the wrapper is acknowledged, and every sample is on the shards.
    response = write("/column_granted/write", "column_granted_metric", HOSTS)
    assert response.status_code == 204, response.text
    assert count_on_the_shards(
        "prom_column_granted", "column_granted_metric", table="ts_column_granted"
    ) == len(HOSTS)

    # Not vacuous: over the very same credentials a shard target that must be refused still is - by
    # the shard's own insert, which names the engine it found and the one the INSERT expects.
    response = write("/column_granted_bad/write", "column_granted_metric", HOSTS)
    assert response.status_code >= 500, response.text
    assert "UNEXPECTED_TABLE_ENGINE" in response.text
    assert "engine MergeTree" in response.text
    assert "expects TimeSeries" in response.text
    # And the decoy took nothing, on either shard.
    assert (
        node.query(
            "SELECT (SELECT count() FROM shard_0.mt_bad) + (SELECT count() FROM shard_1.mt_bad)"
        ).strip()
        == "0"
    )


def test_a_replica_denying_the_probe_is_the_checked_target_of_its_replicated_shard():
    """That same replica checks the target of its own insert, so it is the one verified target an
    internally replicated shard needs while its other replica is down."""
    response = write(
        "/column_granted_replicated/write", "column_granted_replicated_metric"
    )
    assert response.status_code == 204, response.text
    on_the_shards = count_on_the_shards(
        "prom_column_granted_replicated",
        "column_granted_replicated_metric",
        table="ts_column_granted",
    )
    assert on_the_shards == 1


def test_a_shard_the_cluster_user_may_not_write_is_refused_before_any_shard_is():
    """The cluster user may not read either shard's metadata, and may write only shard_0: the batch is
    refused with a retryable status before shard_0 takes its rows, not with a 403 by shard_1's insert."""
    response = write("/half_granted/write", "half_granted_metric", HOSTS)
    assert response.status_code == 500, response.text
    assert "ALL_CONNECTION_TRIES_FAILED" in response.text
    assert "no INSERT grant on shard_1.ts_half_granted" in response.text
    assert (
        count_on_the_shards(
            "prom_half_granted", "half_granted_metric", table="ts_half_granted"
        )
        == 0
    )


def test_a_shard_denying_an_inner_target_write_is_refused_before_any_shard_is():
    """The cluster user may write the shard tables' written columns but not their inner tables: the batch is
    refused with a retryable status before either shard takes its rows, not by an insert that has already
    committed its part."""
    for shard_db in ("shard_0", "shard_1"):
        node.query(f"CREATE TABLE {shard_db}.ts_inner_denied ENGINE=TimeSeries")
        node.query(
            f"GRANT INSERT({WRITTEN_COLUMNS}) ON {shard_db}.ts_inner_denied TO {CLUSTER_COLUMN_USER}"
        )
    node.query(
        "CREATE TABLE prom_inner_denied AS prom_column_granted "
        "ENGINE = Distributed(two_shards_column_granted, '', ts_inner_denied, cityHash64(tags['host']))"
    )
    try:
        response = write("/inner_denied/write", "inner_denied_metric", HOSTS)
        assert response.status_code == 500, response.text
        assert "ALL_CONNECTION_TRIES_FAILED" in response.text
        assert "no INSERT grant on shard_0." in response.text
        assert "no INSERT grant on shard_1." in response.text
        assert (
            count_on_the_shards(
                "prom_inner_denied", "inner_denied_metric", table="ts_inner_denied"
            )
            == 0
        )

        # Not vacuous: granting the inner tables the write needs is all it takes.
        for shard_db in ("shard_0", "shard_1"):
            grant_inner_denied("GRANT", shard_db)
        response = write("/inner_denied/write", "inner_denied_metric", HOSTS)
        assert response.status_code == 204, response.text
        assert (
            count_on_the_shards(
                "prom_inner_denied", "inner_denied_metric", table="ts_inner_denied"
            )
            == len(HOSTS)
        )
    finally:
        node.query("DROP TABLE IF EXISTS prom_inner_denied")
        for shard_db in ("shard_0", "shard_1"):
            node.query(f"DROP TABLE IF EXISTS {shard_db}.ts_inner_denied")


def test_a_shard_denying_the_insert_after_the_check_is_a_retryable_refusal():
    """A grant revoked between the check and the insert is refused by the shard's own insert, and that
    refusal must stay retryable: a 403 would make Prometheus drop the batch."""
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    grant_half_granted("GRANT", "shard_1")
    try:
        node.query(f"SYSTEM ENABLE FAILPOINT {BEFORE_INSERT}")
        pending = pool.submit(write, "/half_granted/write", "revoked_metric", HOSTS)
        node.query(f"SYSTEM WAIT FAILPOINT {BEFORE_INSERT} PAUSE", timeout=60)
        grant_half_granted("REVOKE", "shard_1")
        node.query(f"SYSTEM NOTIFY FAILPOINT {BEFORE_INSERT}")
        response = pending.result(timeout=60)
        assert response.status_code == 500, response.text
        assert "ALL_CONNECTION_TRIES_FAILED" in response.text
        assert "Not enough privileges" in response.text
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {BEFORE_INSERT}")
        pool.shutdown(wait=True)
        grant_half_granted("REVOKE", "shard_1")


def test_remote_write_metadata_needs_a_wrapper_declaring_its_columns():
    """Metadata reaches the shards through a wrapper of the full schema; the same request over one
    declaring only the sample columns is refused whole, since none of them could carry it."""
    # The full wrapper: the sample and the metadata of its family both reach the shard tables.
    response = write_with_metadata("/dist/write", METADATA_METRIC)
    assert response.status_code == 204, response.text
    assert count_on_the_shards("prom_dist", METADATA_METRIC) == 1
    stored = metadata_on_the_shards(METADATA_METRIC)
    assert stored == f"gauge\t{METADATA_HELP}\t{METADATA_UNIT}\n", stored

    # The same request over a wrapper declaring only the columns a sample needs is refused before
    # the shards are asked anything, and the refusal names the column the metadata would need.
    response = write_with_metadata("/column_granted/write", METADATA_METRIC)
    assert response.status_code >= 500, response.text
    assert "INCOMPATIBLE_SCHEMA" in response.text
    assert "prom_column_granted" in response.text
    assert "does not declare column `metric_family`" in response.text
    # Nothing landed on either shard: neither the samples nor the metadata sent with them.
    on_the_narrow_shards = count_on_the_shards(
        "prom_column_granted", METADATA_METRIC, table="ts_column_granted"
    )
    assert on_the_narrow_shards == 0
    assert metadata_on_the_shards(METADATA_METRIC, table="ts_column_granted") == ""

    # Not vacuous: the very same samples without metadata still travel that narrow wrapper.
    assert write("/column_granted/write", METADATA_METRIC).status_code == 204
    on_the_narrow_shards = count_on_the_shards(
        "prom_column_granted", METADATA_METRIC, table="ts_column_granted"
    )
    assert on_the_narrow_shards == 1
    assert metadata_on_the_shards(METADATA_METRIC, table="ts_column_granted") == ""


def test_remote_write_metadata_only_needs_only_the_metadata_grant():
    """A metadata-only write sends no samples, so the grant on the four metadata columns is enough."""
    user = "prom_metadata_only_user"
    family = "metadata_only_family"
    node.query(f"CREATE USER {user} IDENTIFIED WITH no_password")
    try:
        node.query(
            f"GRANT INSERT(metric_family, type, unit, help) ON default.prom_dist TO {user}"
        )
        # Both shards are this server, so their inserts run as the caller.
        node.query(f"GRANT INSERT ON shard_0.* TO {user}")
        node.query(f"GRANT INSERT ON shard_1.* TO {user}")
        response = get_response_to_remote_write(
            node.ip_address,
            9093,
            f"/dist/write?user={user}&password=",
            convert_metrics_metadata_to_protobuf(
                [(family, "GAUGE", METADATA_HELP, METADATA_UNIT)]
            ),
        )
        assert response.status_code == 204, response.text
        stored = metadata_on_the_shards(family)
        assert stored == f"gauge\t{METADATA_HELP}\t{METADATA_UNIT}\n", stored
    finally:
        node.query(f"DROP USER {user}")


def test_remote_write_hides_a_samples_type_the_caller_may_not_see():
    """A metadata-only writer holds no grant on `samples`, so the refusal of a wrapper whose samples
    type differs from the shards' names neither type to it."""
    user = "prom_metadata_hidden_user"
    family = "metadata_hidden_family"
    request = convert_metrics_metadata_to_protobuf(
        [(family, "GAUGE", METADATA_HELP, METADATA_UNIT)]
    )
    node.query(f"CREATE USER {user} IDENTIFIED WITH no_password")
    try:
        node.query(
            f"GRANT INSERT(metric_family, type, unit, help) ON default.prom_dist_coarse_full TO {user}"
        )
        node.query(f"GRANT INSERT ON shard_0.* TO {user}")
        node.query(f"GRANT INSERT ON shard_1.* TO {user}")
        response = get_response_to_remote_write(
            node.ip_address, 9093, f"/coarse_full/write?user={user}&password=", request
        )
        assert response.status_code >= 400, response.text
        assert "INCOMPATIBLE_SCHEMA" in response.text, response.text
        assert "DateTime64" not in response.text, response.text
        assert "samples" not in response.text, response.text
        assert metadata_on_the_shards(family) == ""

        # Not vacuous: a caller who may see the column is told both types.
        response = get_response_to_remote_write(
            node.ip_address, 9093, "/coarse_full/write", request
        )
        assert response.status_code >= 400, response.text
        assert "Array(Tuple(DateTime64(0), Float64))" in response.text, response.text
        assert "Array(Tuple(DateTime64(3), Float64))" in response.text, response.text
    finally:
        node.query(f"DROP USER {user}")


def test_remote_write_refuses_a_wrapper_retyping_the_metric_name():
    """The block a write sends is filled with the types the table it names declares, and a Distributed
    table declares its own: a `metric_name` no TimeSeries table would declare takes the label bytes to a
    shard reinterpreted as an integer, under a 204."""
    before = rows_on_the_retyped_shards()
    response = write("/retyped_name/write", "retyped_name_metric")
    assert response.status_code >= 500, response.text
    assert "INCOMPATIBLE_SCHEMA" in response.text
    assert "prom_retyped_name" in response.text
    assert "declares column `metric_name` as Int64" in response.text
    # Neither under the name that was sent nor under the integer it would have been reinterpreted into:
    # the shards hold exactly what they held, and no batch is left to flush into them.
    node.query("SYSTEM FLUSH DISTRIBUTED prom_retyped_name")
    assert rows_on_the_retyped_shards() == before

    # Not vacuous: the same request over the same shards, through a wrapper declaring them as they are.
    assert write("/retyped_ok/write", "retyped_name_metric").status_code == 204
    on_the_shards = count_on_the_shards(
        "prom_retyped_ok", "retyped_name_metric", table="ts_retyped"
    )
    assert on_the_shards == 1


def test_remote_write_refuses_a_wrapper_retyping_a_metadata_column():
    """The same for the columns the metadata travels in, which are filled the same way. Only `type` is
    retyped here, so the refusal has to name that column and not one of the three declared as the shards
    declare them."""
    before = rows_on_the_retyped_shards()
    response = write_with_metadata("/retyped_metadata/write", "retyped_metadata_metric")
    assert response.status_code >= 500, response.text
    assert "INCOMPATIBLE_SCHEMA" in response.text
    assert "prom_retyped_metadata" in response.text
    assert "declares column `type` as Int64" in response.text
    # Neither the samples nor the metadata sent with them reached a shard.
    node.query("SYSTEM FLUSH DISTRIBUTED prom_retyped_metadata")
    assert rows_on_the_retyped_shards() == before

    # Not vacuous: that same request travels the well-formed wrapper over those shards, metadata and all.
    response = write_with_metadata("/retyped_ok/write", "retyped_metadata_metric")
    assert response.status_code == 204, response.text
    on_the_shards = count_on_the_shards(
        "prom_retyped_ok", "retyped_metadata_metric", table="ts_retyped"
    )
    assert on_the_shards == 1
    stored = metadata_on_the_shards("retyped_metadata_metric", table="ts_retyped")
    assert stored == f"gauge\t{METADATA_HELP}\t{METADATA_UNIT}\n", stored


def test_remote_write_refuses_a_retyped_column_the_write_leaves_out():
    """A samples-only write fills no metadata column, but the Distributed table sends the default of each:
    the `0` of the retyped `type` would reach a shard as the type `'0'` of a family with no name."""
    before = rows_on_the_retyped_shards()
    response = write("/retyped_metadata/write", "retyped_omitted_metric")
    assert response.status_code >= 500, response.text
    assert "INCOMPATIBLE_SCHEMA" in response.text
    assert "prom_retyped_metadata" in response.text
    node.query("SYSTEM FLUSH DISTRIBUTED prom_retyped_metadata")
    assert rows_on_the_retyped_shards() == before

    # Not vacuous: the same request through the wrapper declaring the shards as they are.
    assert write("/retyped_ok/write", "retyped_omitted_metric").status_code == 204
    on_the_shards = count_on_the_shards(
        "prom_retyped_ok", "retyped_omitted_metric", table="ts_retyped"
    )
    assert on_the_shards == 1


def test_remote_write_refuses_a_wrapper_without_the_metric_name():
    """A samples-only write names `metric_name`, so a wrapper not declaring it is refused first."""
    before = rows_on_the_retyped_shards()
    response = write("/no_metric_name/write", "no_metric_name_metric")
    assert response.status_code >= 500, response.text
    assert "INCOMPATIBLE_SCHEMA" in response.text
    assert "prom_no_metric_name" in response.text
    assert "does not declare column `metric_name`" in response.text
    node.query("SYSTEM FLUSH DISTRIBUTED prom_no_metric_name")
    assert rows_on_the_retyped_shards() == before
