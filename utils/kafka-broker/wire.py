"""The Kafka protocol by hand, for requests that a client library would not send."""
import gzip
import socket
import struct
import subprocess
import time
from compression import zstd

NONE, OUT_OF_RANGE, STORAGE_ERROR = 0, 1, 56
GZIP, SNAPPY, LZ4, ZSTD = 1, 2, 3, 4


def snappy_block(data):
    """Only literals, which every decoder has to understand."""
    size, out = len(data), bytearray()
    while size >= 128:
        out.append(size & 127 | 128)
        size >>= 7
    out.append(size)
    for i in range(0, len(data), 60):
        part = data[i:i + 60]
        out += bytes([len(part) - 1 << 2]) + part
    return bytes(out)


def snappy_unblock(data):
    at = size = shift = 0
    while True:
        byte = data[at]
        at += 1
        size |= (byte & 127) << shift
        shift += 7
        if byte < 128:
            break
    out = bytearray()
    while at < len(data):
        tag = data[at]
        at += 1
        if tag & 3 == 0:
            length = tag >> 2
            if length >= 60:
                extra = length - 59
                length = int.from_bytes(data[at:at + extra], "little")
                at += extra
            out += data[at:at + length + 1]
            at += length + 1
            continue
        if tag & 3 == 1:
            length, offset = (tag >> 2 & 7) + 4, (tag >> 5) << 8 | data[at]
            at += 1
        else:
            width = 2 if tag & 3 == 2 else 4
            length, offset = (tag >> 2) + 1, int.from_bytes(data[at:at + width], "little")
            at += width
        for _ in range(length):
            out.append(out[-offset])
    assert len(out) == size, "Bad snappy block"
    return bytes(out)


def compress(codec, data):
    if codec == GZIP:
        return gzip.compress(data)
    if codec == SNAPPY:
        return snappy_block(data)  # Like librdkafka. The Java client frames it, see the Java tests.
    if codec == LZ4:
        return subprocess.run(["lz4", "-c"], input=data, capture_output=True, check=True).stdout
    return zstd.compress(data)


def decompress(codec, data):
    if codec == GZIP:
        return gzip.decompress(data)
    if codec == SNAPPY:
        assert data[:8] == b"\x82SNAPPY\0", "Clients expect the framing of Java"
        at, out = 16, b""
        while at < len(data):
            size, = struct.unpack_from(">i", data, at)
            out += snappy_unblock(data[at + 4:at + 4 + size])
            at += 4 + size
        return out
    if codec == LZ4:
        return subprocess.run(["lz4", "-dc"], input=data, capture_output=True, check=True).stdout
    return zstd.decompress(data)


def _crc_table():
    table = []
    for i in range(256):
        for _ in range(8):
            i = i >> 1 ^ (0x82F63B78 if i & 1 else 0)
        table.append(i)
    return table


CRC = _crc_table()


def crc32c(data):
    crc = 0xFFFFFFFF
    for byte in data:
        crc = CRC[(crc ^ byte) & 255] ^ crc >> 8
    return crc ^ 0xFFFFFFFF


def varint(value):
    value = value << 1 ^ value >> 63
    out = bytearray()
    while value >= 128:
        out.append(value & 127 | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def read_varint(data, at):
    value = shift = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value >> 1 ^ -(value & 1), at
        shift += 7


def nullable(data):
    return varint(-1) if data is None else varint(len(data)) + data


def encode_batch(values, producer_id=-1, epoch=-1, sequence=-1, attributes=0, timestamp=None, keys=None, headers=None, codec=0, payload=None):
    """`keys` and `headers`, if given, have an item for every value. The headers of a record are a list of names and values.
    `payload` replaces the compressed records."""
    timestamp = timestamp or int(time.time() * 1000)
    records = b""
    for i, value in enumerate(values):
        record = b"\0" + varint(0) + varint(i) + nullable(keys[i] if keys else None) + nullable(value)
        items = headers[i] if headers else []
        record += varint(len(items)) + b"".join(varint(len(name)) + name + nullable(item) for name, item in items)
        records += varint(len(record)) + record
    if codec:
        attributes |= codec
        records = compress(codec, records) if payload is None else payload
    body = struct.pack(">hiqqqhii", attributes, len(values) - 1, timestamp, timestamp, producer_id, epoch, sequence, len(values)) + records
    return struct.pack(">qiib", 0, len(body) + 9, -1, 2) + struct.pack(">I", crc32c(body)) + body


def codecs(data):
    """Of every batch."""
    result, at = [], 0
    while at < len(data):
        length, = struct.unpack_from(">i", data, at + 8)
        result.append(struct.unpack_from(">h", data, at + 21)[0] & 7)
        at += 12 + length
    return result


def decode_batches(data, whole=False):
    """[(offset, value)], or [(offset, key, value, headers)]"""
    result, at, log = [], 0, data
    while at < len(log):
        data = log
        base, length = struct.unpack_from(">qi", data, at)
        assert crc32c(data[at + 21:at + 12 + length]) == struct.unpack_from(">I", data, at + 17)[0], "Bad CRC"
        count, = struct.unpack_from(">i", data, at + 57)
        p = at + 61
        codec = struct.unpack_from(">h", data, at + 21)[0] & 7
        if codec:
            data, p = decompress(codec, data[p:at + 12 + length]), 0
        for _ in range(count):
            size, p = read_varint(data, p)
            end = p + size
            _, q = read_varint(data, p + 1)
            delta, q = read_varint(data, q)

            def read_bytes():
                nonlocal q
                length, q = read_varint(data, q)
                start, q = q, q + max(length, 0)
                return None if length < 0 else bytes(data[start:q])

            key, value = read_bytes(), read_bytes()
            if whole:
                items, q = read_varint(data, q)
                result.append((base + delta, key, value, [(read_bytes(), read_bytes()) for _ in range(items)]))
                assert q == end, "Bad record length"
            else:
                result.append((base + delta, value))
            p = end
        at += 12 + length
    return result


class Client:
    def __init__(self, host, port=19092, timeout=30, tls=None):
        self.socket = socket.create_connection((host, port), timeout=timeout)
        if tls:
            self.socket = tls.wrap_socket(self.socket)
        self.file = self.socket.makefile("rb")

    def close(self):
        self.file.close()
        self.socket.close()

    @staticmethod
    def frame(key, version, body, correlation_id=7):
        frame = struct.pack(">hhih", key, version, correlation_id, 4) + b"wire" + body
        return struct.pack(">i", len(frame)) + frame

    def response(self):
        """correlation id, body"""
        size = self.file.read(4)
        if len(size) < 4:
            raise ConnectionError("The broker closed the connection")
        data = self.file.read(struct.unpack(">i", size)[0])
        return struct.unpack_from(">i", data)[0], data[4:]

    def request(self, key, version, body):
        self.socket.sendall(self.frame(key, version, body))
        return self.response()[1]

    def log_in(self, user, password, mechanism="PLAIN", version=1, identity=""):
        """The error of the handshake, or else the one of the login."""
        name = mechanism.encode()
        error = struct.unpack_from(">h", self.request(17, 1, struct.pack(">h", len(name)) + name))[0]
        if error:
            return error
        token = b"\0".join(x.encode() for x in (identity, user, password))
        return struct.unpack_from(">h", self.request(36, version, struct.pack(">i", len(token)) + token))[0]

    def init_producer_id(self):
        """error, producer id, epoch"""
        return struct.unpack(">ihqh", self.request(22, 0, struct.pack(">hi", -1, 30000)))[1:]

    def produce(self, batches, topic="orders", acks=1, timeout_ms=10000, version=3):
        """`batches`: {partition: bytes}. Returns {partition: (error, base offset)}."""
        return self.produced(self.request(0, version, self.produce_body(batches, topic, acks, timeout_ms)), len(batches), topic, version)

    @staticmethod
    def produce_body(batches, topic="orders", acks=1, timeout_ms=10000):
        body = struct.pack(">hhiih", -1, acks, timeout_ms, 1, len(topic)) + topic.encode() + struct.pack(">i", len(batches))
        for partition, batch in batches.items():
            body += struct.pack(">ii", partition, len(batch)) + batch
        return body

    @staticmethod
    def produced(data, count, topic="orders", version=3):
        at = 4 + 2 + len(topic) + 4
        return {p: (e, o) for p, e, o, _ in (struct.unpack_from(">ihqq", data, at + (30 if version >= 5 else 22) * i) for i in range(count))}

    def offsets(self, partition=0, topic="orders", timestamp=-1):
        """error, offset"""
        data = self.request(2, 1, struct.pack(">iih", -1, 1, len(topic)) + topic.encode() + struct.pack(">iiq", 1, partition, timestamp))
        return struct.unpack_from(">hqq", data, 4 + 2 + len(topic) + 4 + 4)[::2]

    def leader(self, partition=0, topic="orders"):
        data = self.request(3, 4, struct.pack(">ih", 1, len(topic)) + topic.encode() + b"\0")
        at = 4  # Throttle time.
        def number(form):
            nonlocal at
            at += struct.calcsize(form)
            return struct.unpack_from(form, data, at - struct.calcsize(form))[0]
        def text():
            nonlocal at
            length = number(">h")
            at += max(0, length)
        for _ in range(number(">i")):
            number(">i"), text(), number(">i"), text()
        text(), number(">i"), number(">i"), number(">h"), text(), number(">b")
        for _ in range(number(">i")):
            _, index, leader = number(">h"), number(">i"), number(">i")
            for _ in range(2):
                count = number(">i")
                at += 4 * count
            if index == partition:
                return leader

    def fetch_many(self, offsets, topic="orders", wait_ms=300, max_bytes=1 << 20, whole=False, version=6, session=0, raw=False):
        """`offsets`: {partition: offset}. Returns {partition: (error, high watermark, log start, [(offset, value)])}."""
        body = struct.pack(">iiiib", -1, wait_ms, 1, max_bytes, 0) + (struct.pack(">ii", session, -1) if version >= 7 else b"")
        body += struct.pack(">ih", 1, len(topic)) + topic.encode() + struct.pack(">i", len(offsets))
        for partition, offset in offsets.items():
            body += struct.pack(">i", partition) + (struct.pack(">i", -1) if version >= 9 else b"") + struct.pack(">qqi", offset, -1, max_bytes)
        if version >= 7:
            body += struct.pack(">i", 0)
        data = self.request(1, version, body)
        at, result = 4 + 4 + 2 + len(topic) + 4, {}
        if version >= 7:
            error, assigned = struct.unpack_from(">hi", data, 4)
            assert assigned == 0, "No session was asked for"
            if error:
                return error
            at += 6
        for _ in offsets:
            partition, error, high, _, start, aborted, size = struct.unpack_from(">ihqqqii", data, at)
            at += 38 + 16 * max(aborted, 0)
            result[partition] = (error, high, start, data[at:at + max(size, 0)] if raw else [r for r in decode_batches(data[at:at + max(size, 0)], whole) if r[0] >= offsets[partition]])
            at += max(size, 0)
        return result

    def fetch_session(self, session, epoch, offsets, forget=(), wait_ms=300, max_bytes=1 << 20):
        """`offsets`: {(topic, partition): offset}, only what changed. Returns (error, session, {(topic, partition): (error, [(offset, value)])})."""
        body = struct.pack(">iiiibii", -1, wait_ms, 1, max_bytes, 0, session, epoch) + struct.pack(">i", len(offsets))
        for (topic, partition), offset in offsets.items():
            body += struct.pack(">h", len(topic)) + topic.encode() + struct.pack(">iiiqqi", 1, partition, -1, offset, -1, max_bytes)
        body += struct.pack(">i", len(forget))
        for topic, partition in forget:
            body += struct.pack(">h", len(topic)) + topic.encode() + struct.pack(">ii", 1, partition)
        data = self.request(1, 10, body)
        error, session, topics = struct.unpack_from(">hii", data, 4)
        at, result = 14, {}
        for _ in range(topics):
            size = struct.unpack_from(">h", data, at)[0]
            topic = data[at + 2:at + 2 + size].decode()
            count = struct.unpack_from(">i", data, at + 2 + size)[0]
            at += 6 + size
            for _ in range(count):
                partition, code, _, _, _, aborted, size = struct.unpack_from(">ihqqqii", data, at)
                at += 38 + 16 * max(aborted, 0)
                assert (topic, partition) not in result
                result[topic, partition] = (code, decode_batches(data[at:at + max(size, 0)], False))
                at += max(size, 0)
        return error, session, result

    def fetch(self, offset, partition=0, **options):
        return self.fetch_many({partition: offset}, **options)[partition]

    def read(self, offset, count, partition=0, timeout=20, **options):
        """Follows the log until `count` records. Retriable errors are repeated, like a real client does."""
        records, deadline = [], time.monotonic() + timeout
        while len(records) < count:
            assert time.monotonic() < deadline, f"Got {len(records)} of {count} records from {offset}"
            error, _, _, found = self.fetch(records[-1][0] + 1 if records else offset, partition, **options)
            assert error in (NONE, STORAGE_ERROR), f"Fetch error {error} at {records[-1][0] + 1 if records else offset}, {len(records)} records so far, bounds {self.offsets(partition, timestamp=-2)}-{self.offsets(partition)}"
            if error:
                time.sleep(0.02)
            records += found
        return records
