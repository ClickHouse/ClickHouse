#!/usr/bin/env python3
"""A fake Keeper four letter command endpoint which responds to `mntr`,
`srvr`, `dirs` and `lgif` with values above 2^31 - 1, as on a Keeper which has
committed more than 2^31 - 1 transactions (port 9998), and endpoints which
answer only `mntr`, each like a real server:
9992 - a ZooKeeper 3.6+ quorum leader with the default metrics provider: only `zk_avg_latency` is a double,
9993 - the same leader with PrometheusMetricsProvider: every metric is a double, from 10^7 on in E notation,
       and -1.0 for a file descriptor count the JVM cannot read,
9994 - a ZooKeeper 3.6+ quorum leader whose metrics provider prints no gauges,
9995 - a ClickHouse Keeper observer,
9997 - a ZooKeeper 3.4/3.5 leader with one follower, one observer and three pending syncs."""

import socket
import threading

RESPONSES = {
    b"ruok": "imok",
    b"isro": "rw",
    b"mntr": (
        "zk_version\tv26.6.1.1-testing\n"
        "zk_avg_latency\t0\n"
        "zk_packets_received\t3000000000\n"
        "zk_packets_sent\t3000000000\n"
        "zk_open_file_descriptor_count\t-1\n"
        "zk_max_file_descriptor_count\t18446744073709551615\n"
    ),
    b"srvr": (
        "ClickHouse Keeper version: v26.6.1.1-testing\n"
        "Latency min/avg/max: 0/0/0\n"
        "Received: 0\n"
        "Sent: 0\n"
        "Connections: 1\n"
        "Outstanding: 0\n"
        "Zxid: 0x80000000\n"
        "Mode: leader\n"
        "Node count: 5\n"
    ),
    b"dirs": (
        "snapshot_dir_size: 3000000000\n"
        "log_dir_size: 4000000000\n"
    ),
    b"lgif": (
        "first_log_idx\t1\n"
        "first_log_term\t1\n"
        "last_log_idx\t5000000000\n"
        "last_log_term\t1\n"
        "last_committed_log_idx\t5000000000\n"
        "leader_committed_log_idx\t5000000000\n"
        "target_committed_log_idx\t5000000000\n"
        "last_snapshot_idx\t2500000000\n"
    ),
}


ZOOKEEPER_36_LEADER_RESPONSES = {
    b"mntr": (
        "zk_version\t3.6.2-mock\n"
        "zk_server_state\tleader\n"
        "zk_avg_latency\t5.7692\n"
        "zk_max_latency\t42\n"
        "zk_min_latency\t0\n"
        "zk_packets_received\t47\n"
        "zk_packets_sent\t50\n"
        "zk_outstanding_requests\t0\n"
        "zk_znode_count\t9\n"
        "zk_watch_count\t1\n"
        "zk_ephemerals_count\t2\n"
        "zk_approximate_data_size\t197\n"
        "zk_open_file_descriptor_count\t133\n"
        "zk_max_file_descriptor_count\t524288\n"
        "zk_learners\t2\n"
        "zk_synced_followers\t2\n"
        "zk_pending_syncs\t0\n"
    ),
}

ZOOKEEPER_36_PROMETHEUS_LEADER_RESPONSES = {
    b"mntr": (
        "zk_version\t3.6.2-mock\n"
        "zk_server_state\tleader\n"
        "zk_avg_latency\t1.0E-4\n"
        "zk_max_latency\t42.0\n"
        "zk_min_latency\t0.0\n"
        "zk_packets_received\t1.2345678E7\n"
        "zk_packets_sent\t1.2345679E7\n"
        "zk_outstanding_requests\t0.0\n"
        "zk_znode_count\t5.0\n"
        "zk_watch_count\t0.0\n"
        "zk_ephemerals_count\t0.0\n"
        "zk_approximate_data_size\t197.0\n"
        "zk_open_file_descriptor_count\t-1.0\n"
        "zk_max_file_descriptor_count\t524288.0\n"
        "zk_learners\t2.0\n"
        "zk_synced_followers\t2.0\n"
        "zk_pending_syncs\t0.0\n"
    ),
}

ZOOKEEPER_LEADER_WITHOUT_METRICS_RESPONSES = {
    b"mntr": (
        "zk_version\t3.6.2-mock\n"
        "zk_server_state\tleader\n"
        "zk_peer_state\tleading - broadcast\n"
    ),
}

KEEPER_OBSERVER_RESPONSES = {
    b"mntr": (
        "zk_version\tv26.6.1.1-testing\n"
        "zk_avg_latency\t0\n"
        "zk_server_state\tstandalone\n"
    ),
}

ZOOKEEPER_LEADER_WITH_OBSERVER_RESPONSES = {
    b"mntr": (
        "zk_version\t3.4.9-mock\n"
        "zk_avg_latency\t0\n"
        "zk_server_state\tleader\n"
        "zk_followers\t2\n"
        "zk_synced_followers\t1\n"
        "zk_pending_syncs\t3\n"
    ),
}


def listen(port):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", port))
    server.listen(10)
    return server


def serve(server, responses):
    while True:
        connection, _ = server.accept()
        try:
            command = connection.recv(4)
            connection.sendall(responses.get(command, "").encode())
        finally:
            connection.close()


def main():
    # The fixture waits for 9998, so every other endpoint listens before it.
    extra_servers = [
        (listen(9992), ZOOKEEPER_36_LEADER_RESPONSES),
        (listen(9993), ZOOKEEPER_36_PROMETHEUS_LEADER_RESPONSES),
        (listen(9994), ZOOKEEPER_LEADER_WITHOUT_METRICS_RESPONSES),
        (listen(9995), KEEPER_OBSERVER_RESPONSES),
        (listen(9997), ZOOKEEPER_LEADER_WITH_OBSERVER_RESPONSES),
    ]
    server = listen(9998)
    for extra_server, responses in extra_servers:
        threading.Thread(target=serve, args=(extra_server, responses), daemon=True).start()
    serve(server, RESPONSES)


if __name__ == "__main__":
    main()
