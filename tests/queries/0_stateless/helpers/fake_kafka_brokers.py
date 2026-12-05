#!/usr/bin/env python3
"""Two fake Kafka brokers, A and B, for the tests of a broker that changes its address.

The cluster has one broker, the node 0, which leads the only partition of the topic. At first the node is at
the address of A. A acknowledges the first `Produce` request, and from that moment the node is at the address
of B: A says so in every `Metadata` response and answers `Produce` with `NOT_LEADER_OR_FOLLOWER`, and B, which
says the same about the node, acknowledges every `Produce` request. A real cluster looks like this when
a broker is started again under another name, or when its address is given to another broker.

Usage: fake_kafka_brokers.py --port-file FILE --log FILE --topic TOPIC

The brokers listen on free ports that the kernel selects, and the ports are written to the port file, the one
of A and the one of B, one per line. The log gets a line for every `Produce` request: the broker, the number
of the messages of the request, and what the broker answered.

The brokers speak the versions of the protocol that are not flexible (`Metadata` v7, `Produce` v7), so
the encoding is short.
"""

import argparse
import os
import socketserver
import struct
import threading

API_PRODUCE = 0
API_METADATA = 3
API_VERSIONS = 18
NODE = 0
NOT_LEADER_OR_FOLLOWER = 6


def string(value):
    return struct.pack(">h", len(value)) + value


class Cluster:
    def __init__(self, topic, log):
        self.topic = topic.encode()
        self.log = log
        self.lock = threading.Lock()
        self.ports = {}
        self.moved = False
        self.next_offset = 0

    def apiVersions(self):
        """The response of the version 3, whatever the version of the request is."""
        keys = [(API_VERSIONS, 0, 3), (API_METADATA, 0, 7), (API_PRODUCE, 3, 7)]
        body = struct.pack(">h", 0)
        body += bytes([len(keys) + 1])
        for key, low, high in keys:
            body += struct.pack(">hhh", key, low, high) + b"\x00"
        body += struct.pack(">i", 0) + b"\x00"
        return body

    def metadata(self, broker):
        with self.lock:
            port = self.ports["B" if broker == "B" or self.moved else "A"]
        body = struct.pack(">i", 0)  # throttle_time_ms
        body += struct.pack(">i", 1)  # brokers
        body += struct.pack(">i", NODE) + string(b"127.0.0.1") + struct.pack(">i", port) + struct.pack(">h", -1)
        body += string(b"cluster")
        body += struct.pack(">i", NODE)  # controller_id
        body += struct.pack(">i", 1)  # topics
        body += struct.pack(">h", 0) + string(self.topic) + b"\x00"
        body += struct.pack(">i", 1)  # partitions
        body += struct.pack(">hiii", 0, 0, NODE, 0)  # error, partition, leader, leader epoch
        body += struct.pack(">ii", 1, NODE)  # replicas
        body += struct.pack(">ii", 1, NODE)  # in-sync replicas
        body += struct.pack(">i", 0)  # offline replicas
        return body

    def produce(self, broker, request):
        messages = countMessages(request)
        with self.lock:
            if broker == "A" and self.moved:
                error, offset = NOT_LEADER_OR_FOLLOWER, -1
            else:
                error, offset = 0, self.next_offset
                self.next_offset += messages
                self.moved = True
            with open(self.log, "a") as f:
                f.write(f"{broker} {messages} {'acknowledged' if error == 0 else 'NOT_LEADER_OR_FOLLOWER'}\n")
        body = struct.pack(">i", 1) + string(self.topic)
        body += struct.pack(">i", 1)
        body += struct.pack(">ihqqq", 0, error, offset, -1, 0)  # partition, error, base offset, append time, log start
        body += struct.pack(">i", 0)  # throttle_time_ms
        return body


def countMessages(request):
    """The number of the records in a `Produce` request of the version 7 for one partition of one topic."""
    pos = 8  # api_key, api_version, correlation_id
    (size,) = struct.unpack_from(">h", request, pos)  # client_id
    pos += 2 + max(size, 0)
    (size,) = struct.unpack_from(">h", request, pos)  # transactional_id
    pos += 2 + max(size, 0)
    pos += 2 + 4  # acks, timeout_ms
    pos += 4  # topics
    (size,) = struct.unpack_from(">h", request, pos)  # name
    pos += 2 + size
    pos += 4 + 4  # partitions, index
    (size,) = struct.unpack_from(">i", request, pos)  # records
    pos += 4
    end = pos + size
    messages = 0
    while pos < end:
        # The base offset, the length of the rest, and the version of the format in the same place for all of them.
        (length,) = struct.unpack_from(">i", request, pos + 8)
        if request[pos + 16] == 2:
            # A batch: the count of its records is at a fixed place.
            (count,) = struct.unpack_from(">i", request, pos + 57)
            messages += count
        else:
            # A message of the old format, which librdkafka writes for a broker that does not tell the versions
            # of its `Fetch`.
            messages += 1
        pos += 12 + length
    return messages


class Handler(socketserver.BaseRequestHandler):
    def readExact(self, size):
        data = b""
        while len(data) < size:
            chunk = self.request.recv(size - len(data))
            if not chunk:
                return None
            data += chunk
        return data

    def handle(self):
        cluster = self.server.cluster
        broker = self.server.broker
        try:
            while True:
                prefix = self.readExact(4)
                if prefix is None:
                    return
                request = self.readExact(struct.unpack(">i", prefix)[0])
                if request is None:
                    return
                api_key, _, correlation_id = struct.unpack_from(">hhi", request)
                if api_key == API_VERSIONS:
                    body = cluster.apiVersions()
                elif api_key == API_METADATA:
                    body = cluster.metadata(broker)
                elif api_key == API_PRODUCE:
                    body = cluster.produce(broker, request)
                else:
                    # Not a request of a producer: the connection is closed, as a broker does it.
                    return
                response = struct.pack(">i", correlation_id) + body
                self.request.sendall(struct.pack(">i", len(response)) + response)
        except OSError:
            pass


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port-file", required=True)
    parser.add_argument("--log", required=True)
    parser.add_argument("--topic", required=True)
    arguments = parser.parse_args()

    cluster = Cluster(arguments.topic, arguments.log)
    servers = []
    for broker in ("A", "B"):
        server = Server(("127.0.0.1", 0), Handler)
        server.cluster = cluster
        server.broker = broker
        cluster.ports[broker] = server.server_address[1]
        servers.append(server)

    # The sockets listen at this point. The rename makes the port file appear with its full content.
    with open(arguments.port_file + ".tmp", "w") as f:
        for server in servers:
            f.write(f"{server.server_address[1]}\n")
    os.rename(arguments.port_file + ".tmp", arguments.port_file)

    threads = [threading.Thread(target=server.serve_forever, daemon=True) for server in servers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


if __name__ == "__main__":
    main()
