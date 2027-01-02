#!/usr/bin/env python3
# Tags: no-fasttest
# no-fasttest: requires clickhouse_driver

# A long primary key analysis runs while the query is planned. The server has to send progress to the native client during it.

import os

from clickhouse_driver import Client
from clickhouse_driver.protocol import ServerPacketTypes

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT_TCP = int(os.environ.get("CLICKHOUSE_PORT_TCP", "9000"))
CLICKHOUSE_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "default")


def receive_packet(connection):
    packet = connection.receive_packet()
    if packet.type == ServerPacketTypes.EXCEPTION:
        raise packet.exception
    return packet


if __name__ == "__main__":
    client = Client(CLICKHOUSE_HOST, port=CLICKHOUSE_PORT_TCP, database=CLICKHOUSE_DATABASE)
    client.execute("DROP TABLE IF EXISTS t_progress_pk_analysis")
    # A compact part would compress each of these one-row granules separately, which takes minutes under the thread fuzzer.
    client.execute(
        "CREATE TABLE t_progress_pk_analysis (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY (k, v) "
        "SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0"
    )
    client.execute("INSERT INTO t_progress_pk_analysis SELECT number, number FROM numbers(100000) SETTINGS max_insert_threads = 1")

    # The condition on the second key column makes the search visit every mark.
    connection = client.connection
    connection.send_query(
        "SELECT count() FROM t_progress_pk_analysis WHERE v = 1 "
        "SETTINGS interactive_delay = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0, max_rows_to_read = 0"
    )
    connection.send_external_tables([])

    # The first `Data` packet is the header, which is sent before the pipeline starts.
    num_progress = 0
    packet = receive_packet(connection)
    while packet.type != ServerPacketTypes.DATA:
        num_progress += packet.type == ServerPacketTypes.PROGRESS
        packet = receive_packet(connection)
    # The table has one part, and outside of the search only a few packets are sent per part.
    print("many progress packets before the header:", num_progress > 10)

    rows = []
    while packet.type != ServerPacketTypes.END_OF_STREAM:
        if packet.type == ServerPacketTypes.DATA:
            rows += packet.block.get_rows()
        packet = receive_packet(connection)
    print("rows:", rows)

    client.execute("DROP TABLE t_progress_pk_analysis")

    # The primary keys can also be read before this analysis, to decide whether to load the statistics of the parts.
    # An insert keeps the statistics in memory, so attach the table again. One part per partition: there is nothing to merge.
    client = Client(CLICKHOUSE_HOST, port=CLICKHOUSE_PORT_TCP, database=CLICKHOUSE_DATABASE, settings={"send_logs_level": "trace"})
    client.execute("DROP TABLE IF EXISTS t_progress_statistics_probe")
    client.execute(
        "CREATE TABLE t_progress_statistics_probe (k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY v % 4 ORDER BY k "
        "SETTINGS index_granularity = 1, auto_statistics_types = 'basic', prewarm_statistics_cache = 0, "
        "primary_key_lazy_load = 1, use_primary_key_cache = 0"
    )
    client.execute("INSERT INTO t_progress_statistics_probe SELECT number, number FROM numbers(4000)")
    client.execute("DETACH TABLE t_progress_statistics_probe")
    client.execute("ATTACH TABLE t_progress_statistics_probe")

    connection = client.connection
    connection.send_query(
        "SELECT count() FROM t_progress_statistics_probe WHERE k = 5 AND v < 1000 "
        "SETTINGS interactive_delay = 0, use_statistics = 1, use_statistics_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 64, "
        "max_threads = 4, max_threads_for_indexes = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0, max_rows_to_read = 0"
    )
    connection.send_external_tables([])

    packets = []
    packet = receive_packet(connection)
    while packet.type != ServerPacketTypes.END_OF_STREAM:
        if packet.type == ServerPacketTypes.PROGRESS:
            packets.append("Progress")
        elif packet.type == ServerPacketTypes.LOG:
            packets.append("\n".join(row[-1] for row in packet.block.get_rows()))
        packet = receive_packet(connection)

    # The server sends the progress together with all messages logged so far. The first message is logged before the keys
    # are read and the second one after it, so without progress in between they come in the same packet.
    start = next(i for i, text in enumerate(packets) if "to decide whether to load statistics" in text)
    end = next(i for i, text in enumerate(packets) if "Not pruning 4 parts without statistics in memory" in text)
    print("progress while deciding whether to load statistics:", "Progress" in packets[start:end])

    client.execute("DROP TABLE t_progress_statistics_probe")
