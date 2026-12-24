"""The Kafka protocol by hand, for tests that need to know every byte. Only needs the standard library."""

import gzip
import http.client
import os
import socket
import struct
import time
import urllib.parse

DATABASE = os.environ["CLICKHOUSE_DATABASE"]
HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
TOPIC, USER = DATABASE, f"user_{DATABASE}"


def query(sql):
    connection = http.client.HTTPConnection(HOST, int(os.environ.get("CLICKHOUSE_PORT_HTTP", 8123)), timeout=120)
    connection.request("POST", "/?" + urllib.parse.urlencode({"database": DATABASE}), sql.encode())
    response = connection.getresponse()
    body = response.read().decode()
    assert response.status == 200, f"{sql}\n{body}"
    return body.rstrip("\n")


def create():
    with open(os.path.join(os.path.dirname(__file__), "kafka_protocol.sql"), encoding="utf-8") as file:
        for statement in file.read().split(";\n"):
            if statement.strip():
                query(statement)
    query(f"CREATE USER OR REPLACE {USER} IDENTIFIED BY 'secret'")
    query(f"GRANT SELECT, INSERT ON kafka_protocol.log TO {USER}")


def drop():
    query(f"DROP USER {USER}")


def eventually(check, what, timeout=60):
    deadline = time.monotonic() + timeout
    while not (result := check()):
        assert time.monotonic() < deadline, f"Timed out: {what}"
        time.sleep(0.05)
    return result


def crc32c(data):
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = crc >> 1 ^ (0x82F63B78 if crc & 1 else 0)
    return crc ^ 0xFFFFFFFF


def varint(value):
    value = value << 1 ^ value >> 63
    out = bytearray()
    while value >= 128:
        out.append(value & 127 | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def varbytes(data):
    return varint(-1) if data is None else varint(len(data)) + data


def encode(records, producer=(-1, -1, -1), timestamp=1700000000000, compressed=None):
    """A batch. `records`: values, or (key, value, headers). `producer`: id, epoch, sequence. `compressed` replaces the records with gzip."""
    out = b""
    for i, record in enumerate(records):
        key, value, headers = record if isinstance(record, tuple) else (None, record, [])
        body = b"\0" + varint(0) + varint(i) + varbytes(key) + varbytes(value) + varint(len(headers))
        body += b"".join(varbytes(name) + varbytes(item) for name, item in headers)
        out += varint(len(body)) + body
    if compressed is not None:
        out = compressed
    body = struct.pack(">hiqq", int(compressed is not None), len(records) - 1, timestamp, timestamp)
    body += struct.pack(">qhii", *producer, len(records)) + out
    return struct.pack(">qiib", 0, len(body) + 9, -1, 2) + struct.pack(">I", crc32c(body)) + body


class Reader:
    def __init__(self, data):
        self.data, self.at = data, 0

    def raw(self, size):
        self.at += size
        assert self.at <= len(self.data)
        return self.data[self.at - size : self.at]

    def number(self, form):
        return struct.unpack(">" + form, self.raw(struct.calcsize(">" + form)))[0]

    def varint(self):
        value = shift = 0
        while True:
            byte = self.number("B")
            value |= (byte & 127) << shift
            if byte < 128:
                return value >> 1 ^ -(value & 1)
            shift += 7

    def varbytes(self):
        size = self.varint()
        return None if size < 0 else self.raw(size)

    def bytes(self, form="i"):
        size = self.number(form)
        return None if size < 0 else self.raw(size)

    def text(self):
        value = self.bytes("h")
        return None if value is None else value.decode()

    def array(self, item):
        return [item() for _ in range(self.number("i"))]


def decode(data):
    """[(offset, key, value, headers)] of all batches."""
    result, log = [], Reader(data)
    while log.at < len(data):
        base, size = log.number("q"), log.number("i")
        batch = Reader(log.raw(size))
        batch.raw(5)
        assert batch.number("I") == crc32c(batch.data[9:]), "Bad checksum"
        attributes = batch.number("h")
        batch.raw(34)
        count = batch.number("i")
        records = Reader(gzip.decompress(batch.data[batch.at :]) if attributes & 7 == 1 else batch.data[batch.at :])
        for _ in range(count):
            end = records.varint() + records.at
            records.raw(1), records.varint()
            offset = base + records.varint()
            key, value = records.varbytes(), records.varbytes()
            result.append((offset, key, value, [(records.varbytes(), records.varbytes()) for _ in range(records.varint())]))
            assert records.at == end
    return result


def text(value):
    return struct.pack(">h", -1) if value is None else struct.pack(">h", len(value.encode())) + value.encode()


def data(value):
    return struct.pack(">i", len(value)) + value


def array(items):
    return struct.pack(">i", len(items)) + b"".join(items)


class Client:
    def __init__(self, password="secret"):
        self.socket = socket.create_connection(("127.0.0.1", 9192), timeout=60)
        self.file = self.socket.makefile("rb")
        if password:
            assert self.log_in(password) == 0

    def send(self, key, version, body):
        frame = struct.pack(">hhi", key, version, 7) + text("test") + body
        self.socket.sendall(data(frame))

    def receive(self):
        size = self.file.read(4)
        if len(size) < 4:
            raise ConnectionError("The server closed the connection")
        answer = Reader(self.file.read(struct.unpack(">i", size)[0]))
        assert answer.number("i") == 7
        return answer

    def request(self, key, version, body):
        self.send(key, version, body)
        return self.receive()

    def log_in(self, password):
        assert self.request(17, 1, text("PLAIN")).number("h") == 0
        return self.request(36, 0, data(f"\0{USER}\0{password}".encode())).number("h")

    def init_producer(self):
        """id, epoch"""
        answer = self.request(22, 0, text(None) + struct.pack(">i", 30000))
        answer.raw(4)
        assert answer.number("h") == 0
        return answer.number("q"), answer.number("h")

    @staticmethod
    def produce_body(batch, partition=0, acks=1):
        return text(None) + struct.pack(">hi", acks, 30000) + array([text(TOPIC) + array([struct.pack(">i", partition) + data(batch)])])

    @staticmethod
    def produced(answer):
        """error, offset"""
        answer.number("i"), answer.text(), answer.number("i"), answer.number("i")
        return answer.number("h"), answer.number("q")

    def produce(self, batch, partition=0):
        return self.produced(self.request(0, 3, self.produce_body(batch, partition)))

    def offset(self, partition=0, timestamp=-1):
        """Of the end, or of the start with the timestamp -2. A server that has just started may not know it yet."""

        def ask():
            answer = self.request(2, 1, struct.pack(">i", -1) + array([text(TOPIC) + array([struct.pack(">iq", partition, timestamp)])]))
            answer.number("i"), answer.text(), answer.number("i"), answer.number("i")
            error, _, offset = answer.number("h"), answer.number("q"), answer.number("q")
            assert error in (0, 56), error
            return None if error else (offset,)

        return eventually(ask, "the offset")[0]

    def fetch(self, offset, partition=0, wait_ms=500):
        """error, end, records"""
        body = struct.pack(">iiiib", -1, wait_ms, 1, 1 << 20, 0)
        answer = self.request(1, 4, body + array([text(TOPIC) + array([struct.pack(">iqi", partition, offset, 1 << 20)])]))
        answer.raw(4), answer.number("i"), answer.text(), answer.number("i"), answer.number("i")
        error, end = answer.number("h"), answer.number("q")
        answer.number("q"), answer.array(lambda: answer.raw(16))
        return error, end, [record for record in decode(answer.bytes() or b"") if record[0] >= offset]

    def read(self, offset, count, partition=0):
        records = []

        def more():
            error, _, found = self.fetch(records[-1][0] + 1 if records else offset, partition)
            assert error in (0, 56), error
            records.extend(found)
            return len(records) >= count

        eventually(more, f"{count} records")
        return records
