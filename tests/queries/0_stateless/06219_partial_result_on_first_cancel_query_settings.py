#!/usr/bin/env python3
# Tags: no-fasttest
# no-fasttest: requires clickhouse_driver

# The `SETTINGS` clause of a query decides `partial_result_on_first_cancel`, also when the native client sends
# a different value with the query packet (`clickhouse-client` applies the clause itself, other drivers do not).

import os
import threading
import time
import uuid

from clickhouse_driver import Client

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT_TCP = int(os.environ.get("CLICKHOUSE_PORT_TCP", "9000"))

TIMEOUT = 60


def run(sent, in_query, prefix=""):
    control = Client(CLICKHOUSE_HOST, port=CLICKHOUSE_PORT_TCP)
    client = Client(CLICKHOUSE_HOST, port=CLICKHOUSE_PORT_TCP)
    query_id = f"{os.environ.get('CLICKHOUSE_DATABASE', 'test')}_{uuid.uuid4().hex}"
    results = []

    def execute():
        # A canceled query returns no rows.
        results.extend(
            client.execute(
                f"{prefix}SELECT sum(number) FROM numbers(1000000000000) "
                f"SETTINGS partial_result_on_first_cancel = {in_query}, max_threads = 1, max_block_size = 1000, max_rows_to_read = 0",
                query_id=query_id,
                settings={"partial_result_on_first_cancel": sent},
            )
        )

    worker = threading.Thread(target=execute)
    worker.start()
    deadline = time.monotonic() + TIMEOUT
    while not control.execute(
        "SELECT 1 FROM system.processes WHERE query_id = %(query_id)s AND read_rows > 10000",
        {"query_id": query_id},
    ):
        if time.monotonic() > deadline:
            control.execute(f"KILL QUERY WHERE query_id = '{query_id}' ASYNC")
            raise RuntimeError("the query did not start")
        time.sleep(0.01)

    client.connection.send_cancel()
    worker.join(TIMEOUT)
    if worker.is_alive():
        control.execute(f"KILL QUERY WHERE query_id = '{query_id}' ASYNC")
        raise RuntimeError("the cancellation did not finish")

    print(f"{prefix}sent {sent}, in query {in_query}:", "partial result" if results else "canceled")


if __name__ == "__main__":
    run(sent=1, in_query=0)
    run(sent=0, in_query=1)
    # `EXPLAIN ANALYZE` runs the query inside `executeQuery`.
    run(sent=0, in_query=1, prefix="EXPLAIN ANALYZE ")
    run(sent=1, in_query=0, prefix="EXPLAIN ANALYZE ")
