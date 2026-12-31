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
    client.execute(
        "CREATE TABLE t_progress_pk_analysis (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY (k, v) SETTINGS index_granularity = 1"
    )
    client.execute("INSERT INTO t_progress_pk_analysis SELECT number, number FROM numbers(100000) SETTINGS max_insert_threads = 1")

    # The condition on the second key column makes the search visit every mark, the function of the first one makes each step slow.
    connection = client.connection
    connection.send_query(
        "SELECT count() FROM t_progress_pk_analysis WHERE v = 1 AND k + 1 != 0 "
        "SETTINGS interactive_delay = 1000, use_query_condition_cache = 0, enable_parallel_replicas = 0, max_rows_to_read = 0"
    )
    connection.send_external_tables([])

    # The first `Data` packet is the header, which is sent before the pipeline starts.
    has_progress = False
    packet = receive_packet(connection)
    while packet.type != ServerPacketTypes.DATA:
        has_progress |= packet.type == ServerPacketTypes.PROGRESS
        packet = receive_packet(connection)
    print("progress before the header:", has_progress)

    rows = []
    while packet.type != ServerPacketTypes.END_OF_STREAM:
        if packet.type == ServerPacketTypes.DATA:
            rows += packet.block.get_rows()
        packet = receive_packet(connection)
    print("rows:", rows)

    client.execute("DROP TABLE t_progress_pk_analysis")
