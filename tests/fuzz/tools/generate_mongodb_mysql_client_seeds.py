#!/usr/bin/env python3
"""Writes the seed corpora of `bson_fuzzer`, `mongodb_reply_fuzzer` and `mysql_client_fuzzer`.

The seeds are what MongoDB and MySQL servers send to the client of ClickHouse, built by hand after the
specifications of the protocols: https://bsonspec.org/spec.html, the MongoDB wire protocol, and the MySQL
client/server protocol. They are deterministic, so the script can be run again to refresh them.

Usage: generate_mongodb_mysql_client_seeds.py [<directory with tests/fuzz>]
"""

import hashlib
import os
import struct
import sys
import zlib

try:
    import zstandard
except ImportError:
    zstandard = None


# ---------------------------------------------------------------- BSON


def cstring(value):
    return value.encode() + b"\x00"


def bson_string(value):
    data = value.encode() if isinstance(value, str) else value
    return struct.pack("<i", len(data) + 1) + data + b"\x00"


def document(*elements):
    body = b"".join(elements)
    return struct.pack("<i", len(body) + 5) + body + b"\x00"


def element(type_byte, name, value):
    return bytes([type_byte]) + cstring(name) + value


def array(*values):
    """`values` are pairs of a type byte and the encoded value."""
    return document(*[element(t, str(i), v) for i, (t, v) in enumerate(values)])


def e_double(name, value):
    return element(0x01, name, struct.pack("<d", value))


def e_string(name, value):
    return element(0x02, name, bson_string(value))


def e_document(name, value):
    return element(0x03, name, value)


def e_array(name, value):
    return element(0x04, name, value)


def e_binary(name, subtype, data):
    if subtype == 2:
        data = struct.pack("<i", len(data)) + data
    return element(0x05, name, struct.pack("<i", len(data)) + bytes([subtype]) + data)


def e_undefined(name):
    return element(0x06, name, b"")


def e_oid(name, value):
    return element(0x07, name, bytes.fromhex(value))


def e_bool(name, value):
    return element(0x08, name, b"\x01" if value else b"\x00")


def e_datetime(name, value):
    return element(0x09, name, struct.pack("<q", value))


def e_null(name):
    return element(0x0A, name, b"")


def e_regex(name, pattern, options):
    return element(0x0B, name, cstring(pattern) + cstring(options))


def e_dbpointer(name, collection, oid):
    return element(0x0C, name, bson_string(collection) + bytes.fromhex(oid))


def e_code(name, code):
    return element(0x0D, name, bson_string(code))


def e_symbol(name, value):
    return element(0x0E, name, bson_string(value))


def e_code_w_scope(name, code, scope):
    value = bson_string(code) + scope
    return element(0x0F, name, struct.pack("<i", len(value) + 4) + value)


def e_int32(name, value):
    return element(0x10, name, struct.pack("<i", value))


def e_timestamp(name, increment, seconds):
    return element(0x11, name, struct.pack("<II", increment, seconds))


def e_int64(name, value):
    return element(0x12, name, struct.pack("<q", value))


def decimal128(sign, coefficient, exponent):
    high = (sign << 63) | ((exponent + 6176) << 49) | (coefficient >> 64)
    return struct.pack("<QQ", coefficient & ((1 << 64) - 1), high)


def e_decimal128(name, value):
    return element(0x13, name, value)


def e_minkey(name):
    return element(0xFF, name, b"")


def e_maxkey(name):
    return element(0x7F, name, b"")


DECIMALS = [
    decimal128(0, 0, 0),
    decimal128(1, 0, 0),
    decimal128(0, 15, -1),
    decimal128(1, 12345678901234567890123456789012345 // 10, -20),
    decimal128(0, 10**34 - 1, 6111),
    decimal128(0, 1, -6176),
    decimal128(0, 0, -6176),
    decimal128(0, 12, 10),
    decimal128(0, 1, -7),
    struct.pack("<QQ", 0, 0x7800000000000000),
    struct.pack("<QQ", 0, 0xF800000000000000),
    struct.pack("<QQ", 0, 0x7C00000000000000),
    struct.pack("<QQ", 0, 0x7E00000000000000),
    # The form with the implicit leading bits of the significand, which is never canonical.
    struct.pack("<QQ", 0, 0x6C10000000000000),
    # A significand of more than 34 digits, which means zero.
    struct.pack("<QQ", 0xFFFFFFFFFFFFFFFF, 0x3041ED09BEAD87C0 | 0x1FFFF),
]

OID = "5f4dcc3b5aa765d61d8327de"

ALL_TYPES = document(
    e_oid("_id", OID),
    e_double("double", 1.5),
    e_double("integral", 3.0),
    e_double("nan", float("nan")),
    e_double("inf", float("-inf")),
    e_string("string", "hello, мир"),
    e_string("empty", ""),
    e_document("document", document(e_int32("a", 1), e_document("b", document(e_string("c", "d"))))),
    e_array("array", array((0x10, struct.pack("<i", 1)), (0x02, bson_string("two")), (0x04, array()))),
    e_binary("binary", 0, b"\x00\x01\x02"),
    e_binary("binary_old", 2, b"old"),
    e_binary("uuid", 4, bytes(range(16))),
    e_binary("md5", 5, hashlib.md5(b"x").digest()),
    e_binary("user", 0x80, b"user defined"),
    e_undefined("undefined"),
    e_bool("true", True),
    e_bool("false", False),
    e_datetime("datetime", 1577836800000),
    e_datetime("negative_datetime", -62135596800000),
    e_null("null"),
    e_regex("regex", "^a.*b$", "imsx"),
    e_dbpointer("dbpointer", "db.collection", OID),
    e_code("code", "function() { return 1; }"),
    e_symbol("symbol", "symbol"),
    e_code_w_scope("code_w_scope", "x + y", document(e_int32("x", 1), e_int32("y", 2))),
    e_int32("int32", -2147483648),
    e_timestamp("timestamp", 1, 1577836800),
    e_int64("int64", 9223372036854775807),
    *[e_decimal128(f"decimal{i}", value) for i, value in enumerate(DECIMALS)],
    e_minkey("minkey"),
    e_maxkey("maxkey"),
)


def nested(depth):
    doc = document()
    for i in range(depth):
        doc = document(e_array("a", document(e_document("0", doc)))) if i % 2 else document(e_document("d", doc))
    return doc


def hello_reply(**extra):
    elements = [
        e_bool("helloOk", True),
        e_bool("isWritablePrimary", True),
        e_document("topologyVersion", document(e_oid("processId", OID), e_int64("counter", 0))),
        e_int32("maxBsonObjectSize", 16777216),
        e_int32("maxMessageSizeBytes", 48000000),
        e_int32("maxWriteBatchSize", 100000),
        e_datetime("localTime", 1577836800000),
        e_int32("logicalSessionTimeoutMinutes", 30),
        e_int64("connectionId", 7),
        e_int32("minWireVersion", 0),
        e_int32("maxWireVersion", 21),
        e_bool("readOnly", False),
        e_array("compression", array((0x02, bson_string("zstd")), (0x02, bson_string("snappy")))),
        e_array("saslSupportedMechs", array((0x02, bson_string("SCRAM-SHA-256")), (0x02, bson_string("SCRAM-SHA-1")))),
    ]
    elements += extra.get("more", [])
    elements.append(e_double("ok", 1.0))
    return document(*elements)


REPLICA_SET_HELLO = hello_reply(
    more=[
        e_array("hosts", array((0x02, bson_string("a.example.com:27017")), (0x02, bson_string("[::1]:27018")))),
        e_array("passives", array((0x02, bson_string("c.example.com")))),
        e_string("setName", "rs0"),
        e_int32("setVersion", 3),
        e_bool("secondary", False),
        e_string("primary", "a.example.com:27017"),
        e_string("me", "a.example.com:27017"),
        e_oid("electionId", "7fffffff0000000000000001"),
        e_document("lastWrite", document(e_document("opTime", document(e_timestamp("ts", 1, 1577836800), e_int64("t", 1))), e_datetime("lastWriteDate", 1577836800000))),
        e_document("tags", document(e_string("dc", "east"), e_string("rack", "1"))),
    ]
)

MONGOS_HELLO = hello_reply(more=[e_string("msg", "isdbgrid")])

FIND_REPLY = document(
    e_document("cursor", document(e_array("firstBatch", array((0x03, ALL_TYPES), (0x03, document(e_int32("_id", 2))))), e_int64("id", 0), e_string("ns", "db.collection"))),
    e_double("ok", 1.0),
)

GET_MORE_REPLY = document(
    e_document("cursor", document(e_array("nextBatch", array((0x03, document(e_int32("_id", 3), e_string("x", "y"))))), e_int64("id", 123456789), e_string("ns", "db.collection"))),
    e_double("ok", 1.0),
)

ERROR_REPLY = document(e_double("ok", 0.0), e_string("errmsg", "not authorized on db to execute command"), e_int32("code", 13), e_string("codeName", "Unauthorized"))

SASL_START_REPLY = document(
    e_int32("conversationId", 1),
    e_bool("done", False),
    e_binary("payload", 0, b"r=fyko+d2lbbFgONRv9qkxdawLHo+Vgk7qvUOKUwuWLIWg4l/9SraGMHEE,s=rQ9ZY3MntBeuP3E1TDVC4w==,i=10000"),
    e_double("ok", 1.0),
)

SASL_CONTINUE_REPLY = document(e_int32("conversationId", 1), e_bool("done", True), e_binary("payload", 0, b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="), e_int32("ok", 1))

KILL_CURSORS_REPLY = document(e_array("cursorsKilled", array((0x12, struct.pack("<q", 123456789)))), e_array("cursorsNotFound", array()), e_double("ok", 1.0))

OP_MSG = 0
OP_COMPRESSED = 1
OP_REPLY = 2


def op_msg(body, flags=0, sequences=(), checksum=False):
    payload = struct.pack("<I", flags | (1 if checksum else 0)) + b"\x00" + body
    for identifier, documents in sequences:
        section = cstring(identifier) + b"".join(documents)
        payload += b"\x01" + struct.pack("<i", len(section) + 4) + section
    if checksum:
        payload += struct.pack("<I", zlib.crc32(payload) & 0xFFFFFFFF)
    return payload


def op_reply(body, flags=8):
    return struct.pack("<iqii", flags, 0, 0, 1) + body


def op_compressed(original_operation, payload, compressor):
    if compressor == 3:
        compressed = zstandard.ZstdCompressor().compress(payload)
    else:
        compressed = payload
    return struct.pack("<ii", original_operation, len(payload)) + bytes([compressor]) + compressed


# ---------------------------------------------------------------- MySQL

CLIENT_LONG_FLAG = 1 << 2
CLIENT_CONNECT_WITH_DB = 1 << 3
CLIENT_COMPRESS = 1 << 5
CLIENT_PROTOCOL_41 = 1 << 9
CLIENT_TRANSACTIONS = 1 << 13
CLIENT_SECURE_CONNECTION = 1 << 15
CLIENT_MULTI_RESULTS = 1 << 17
CLIENT_PLUGIN_AUTH = 1 << 19
CLIENT_CONNECT_ATTRS = 1 << 20
CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA = 1 << 21
CLIENT_DEPRECATE_EOF = 1 << 24

SERVER_CAPABILITIES = (
    CLIENT_LONG_FLAG
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_COMPRESS
    | CLIENT_PROTOCOL_41
    | CLIENT_TRANSACTIONS
    | CLIENT_SECURE_CONNECTION
    | CLIENT_MULTI_RESULTS
    | CLIENT_PLUGIN_AUTH
    | CLIENT_CONNECT_ATTRS
    | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
    | CLIENT_DEPRECATE_EOF
)

STATUS_AUTOCOMMIT = 0x0002
STATUS_MORE_RESULTS = 0x0008
STATUS_NO_BACKSLASH_ESCAPES = 0x0200

SCRAMBLE = b"abcdefghijklmnopqrst"

# A throwaway public key: only its format matters, nobody has the private one.
RSA_PUBLIC_KEY = b"""-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAzdaGEQK0gc8uMECsAaRd
oYpIIxFLnMWMmME2rAkLpgxp2TcNs2uR6ld4+qnSHE4n+ZYxnXI4XgWOK95CJiar
pzFHP7neADPk5oFVZX1U0g994NNhpdnYO1nDndJkt4BQvkd/sYT0MvkKA7tbOEni
xlKS96TrgkTPXjlEhBPuy+vdQsLIwOPYvfn+qgPHhmkJ71qHA1SLGGo8PGgmDO5A
deqM4I04Jd5DliyhbIF9W+uodB7i/ivxA6CP/f9c+DLJXog0QWTjwwuO0joQY2QJ
o9dMLB+5HJSL7cJfTUt4usjCNEcwEQkjy4x9OZLjYqRD2NQS7ZP+vmU6ajXO1r3Y
UwIDAQAB
-----END PUBLIC KEY-----
"""

ED25519_PUBLIC_KEY = b"""-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEA7oy1MhVnxUoolnBhUZ+6jqdtzuub84ddGbsRoBC/ulM=
-----END PUBLIC KEY-----
"""

TYPE_DECIMAL = 0
TYPE_TINY = 1
TYPE_LONG = 3
TYPE_FLOAT = 4
TYPE_DOUBLE = 5
TYPE_NULL = 6
TYPE_TIMESTAMP = 7
TYPE_LONGLONG = 8
TYPE_DATE = 10
TYPE_TIME = 11
TYPE_DATETIME = 12
TYPE_YEAR = 13
TYPE_BIT = 16
TYPE_JSON = 245
TYPE_NEWDECIMAL = 246
TYPE_ENUM = 247
TYPE_BLOB = 252
TYPE_VAR_STRING = 253
TYPE_STRING = 254
TYPE_GEOMETRY = 255

# The options byte of the input of the fuzzer.
OPTION_COMPRESSION = 1
OPTION_TCP = 2
OPTION_EMPTY_PASSWORD = 4


def lenenc_int(value):
    if value < 0xFB:
        return bytes([value])
    if value <= 0xFFFF:
        return b"\xfc" + struct.pack("<H", value)
    if value <= 0xFFFFFF:
        return b"\xfd" + struct.pack("<I", value)[:3]
    return b"\xfe" + struct.pack("<Q", value)


def lenenc_str(value):
    return lenenc_int(len(value)) + value


class Stream:
    """What the server sends: packets with the sequence numbers, and the compressed protocol once it is on."""

    def __init__(self):
        self.data = b""
        self.sequence = 0
        self.compressed = False
        self.compressed_sequence = 0
        self.piece_kind = 0

    def start_command(self):
        # The client starts every command from zero, and expects the answer to continue its numbers.
        self.sequence = 1
        self.compressed_sequence = 1

    def packet(self, payload):
        raw = b""
        pos = 0
        while True:
            part = payload[pos : pos + 0xFFFFFF]
            raw += struct.pack("<I", len(part))[:3] + bytes([self.sequence & 0xFF]) + part
            self.sequence += 1
            pos += len(part)
            if len(part) < 0xFFFFFF:
                break
        if not self.compressed:
            self.data += raw
            return
        # Pieces of every kind, cut where the packets are not: compressed, too short to compress, not compressed.
        pos = 0
        while pos < len(raw):
            kind = self.piece_kind % 3
            self.piece_kind += 1
            piece = raw[pos : pos + [1000, 3, 100][kind]]
            pos += len(piece)
            if kind == 0:
                body = zlib.compress(piece)
                uncompressed_size = len(piece)
            else:
                body = piece
                uncompressed_size = 0
            self.data += struct.pack("<I", len(body))[:3] + bytes([self.compressed_sequence & 0xFF]) + struct.pack("<I", uncompressed_size)[:3] + body
            self.compressed_sequence += 1

    def ok(self, status=STATUS_AUTOCOMMIT, affected_rows=0, insert_id=0):
        self.packet(b"\x00" + lenenc_int(affected_rows) + lenenc_int(insert_id) + struct.pack("<HH", status, 0))

    def error(self, code, message, sql_state=b"#HY000"):
        self.packet(b"\xff" + struct.pack("<H", code) + sql_state + message)

    def eof(self, status=STATUS_AUTOCOMMIT):
        self.packet(b"\xfe" + struct.pack("<HH", 0, status))

    def result_set(self, columns, rows, status=STATUS_AUTOCOMMIT):
        self.packet(lenenc_int(len(columns)))
        for name, field_type in columns:
            self.packet(
                lenenc_str(b"def")
                + lenenc_str(b"db")
                + lenenc_str(b"t")
                + lenenc_str(b"t")
                + lenenc_str(name)
                + lenenc_str(name)
                + b"\x0c"
                + struct.pack("<HIBHB", 45, 255, field_type, 0, 0)
                + b"\x00\x00"
            )
        self.eof(status)
        for row in rows:
            self.packet(b"".join(b"\xfb" if value is None else lenenc_str(value) for value in row))
        self.eof(status)

    def handshake(self, method=b"mysql_native_password", capabilities=SERVER_CAPABILITIES, version=b"8.0.36", status=STATUS_AUTOCOMMIT):
        self.sequence = 0
        self.packet(
            b"\x0a"
            + version
            + b"\x00"
            + struct.pack("<I", 42)
            + SCRAMBLE[:8]
            + b"\x00"
            + struct.pack("<H", capabilities & 0xFFFF)
            + bytes([45])
            + struct.pack("<H", status)
            + struct.pack("<H", capabilities >> 16)
            + bytes([len(SCRAMBLE) + 1])
            + b"\x00" * 10
            + SCRAMBLE[8:]
            + b"\x00"
            + method
            + b"\x00"
        )
        # The response of the client to the handshake.
        self.sequence += 1


SQL_MODE = b"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"

QUERY_COLUMNS = [
    (b"id", TYPE_LONGLONG),
    (b"tiny", TYPE_TINY),
    (b"name", TYPE_VAR_STRING),
    (b"price", TYPE_NEWDECIMAL),
    (b"ratio", TYPE_DOUBLE),
    (b"f", TYPE_FLOAT),
    (b"d", TYPE_DATE),
    (b"dt", TYPE_DATETIME),
    (b"ts", TYPE_TIMESTAMP),
    (b"tm", TYPE_TIME),
    (b"y", TYPE_YEAR),
    (b"b", TYPE_BIT),
    (b"j", TYPE_JSON),
    (b"e", TYPE_ENUM),
    (b"blob", TYPE_BLOB),
    (b"g", TYPE_GEOMETRY),
    (b"n", TYPE_NULL),
    (b"s", TYPE_STRING),
]

QUERY_ROWS = [
    [b"1", b"-128", b"hello", b"12345.67", b"0.5", b"-1.5e10", b"2020-01-01", b"2020-01-01 12:34:56", b"1970-01-01 00:00:01", b"-838:59:59", b"2155", b"\x01", b'{"a": [1, 2]}', b"red", b"\x00\xff\x00", b"\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40", None, b""],
    [b"18446744073709551615", b"+1", b"\xd0\xbc\xd0\xb8\xd1\x80", b"-0.000001", b"inf", b"nan", b"0000-00-00", b"0000-00-00 00:00:00", b"9999-12-31 23:59:59", b"00:00:00", b"0", b"\x00", b"null", b"", b"", None, None, None],
    [None] * len(QUERY_COLUMNS),
]


def open_session(stream, after_auth=None, sql_mode=SQL_MODE, status=STATUS_AUTOCOMMIT):
    """What follows the authentication: `SET NAMES`, the check of `sql_mode`."""
    if after_auth:
        after_auth(stream)
    stream.start_command()
    stream.ok(status)
    stream.start_command()
    stream.result_set([(b"@@sql_mode", TYPE_VAR_STRING)], [[sql_mode]], status)


def query_and_ping(stream, columns=QUERY_COLUMNS, rows=QUERY_ROWS):
    stream.start_command()
    stream.result_set(columns, rows)
    stream.start_command()
    stream.ok()


def mysql_session(options, method=b"mysql_native_password", authentication=None, capabilities=SERVER_CAPABILITIES, query=query_and_ping, **kwargs):
    stream = Stream()
    stream.handshake(method=method, capabilities=capabilities)
    if authentication:
        authentication(stream)
    else:
        stream.ok()
    if options & OPTION_COMPRESSION and capabilities & CLIENT_COMPRESS:
        stream.compressed = True
    open_session(stream, **kwargs)
    if query:
        query(stream)
    return bytes([options]) + stream.data


def auth_switch(method, data=SCRAMBLE):
    def run(stream):
        stream.packet(b"\xfe" + method + b"\x00" + data + b"\x00")
        stream.sequence += 1
        if method == b"caching_sha2_password":
            stream.packet(b"\x01\x03")
        stream.ok()

    return run


def caching_sha2_full_authentication(over_tcp):
    def run(stream):
        stream.packet(b"\x01\x04")
        stream.sequence += 1
        if over_tcp:
            # The client asks for the public key, and sends the password encrypted with it.
            stream.packet(b"\x01" + RSA_PUBLIC_KEY)
            stream.sequence += 1
        stream.ok()

    return run


def sha256_authentication(key):
    def run(stream):
        stream.packet(b"\x01" + key)
        stream.sequence += 1
        stream.ok()

    return run


def init_db(stream):
    stream.start_command()
    stream.ok()


def multiple_results(stream):
    stream.start_command()
    stream.result_set([(b"a", TYPE_LONG)], [[b"1"], [b"2"]], STATUS_AUTOCOMMIT | STATUS_MORE_RESULTS)
    stream.result_set([(b"b", TYPE_VAR_STRING)], [[b"x"]], STATUS_AUTOCOMMIT | STATUS_MORE_RESULTS)
    stream.ok()
    stream.start_command()
    stream.ok()


def query_error(stream):
    stream.start_command()
    stream.error(1146, b"Table 'db.t' doesn't exist", b"#42S02")
    stream.start_command()
    stream.ok()


def error_in_rows(stream):
    stream.start_command()
    stream.packet(lenenc_int(1))
    stream.packet(lenenc_str(b"def") + lenenc_str(b"db") + lenenc_str(b"t") + lenenc_str(b"t") + lenenc_str(b"a") + lenenc_str(b"a") + b"\x0c" + struct.pack("<HIBHB", 45, 11, TYPE_LONG, 0, 0) + b"\x00\x00")
    stream.eof()
    stream.packet(lenenc_str(b"1"))
    stream.error(1317, b"Query execution was interrupted", b"#70100")


def ok_with_info(stream):
    stream.start_command()
    stream.ok(affected_rows=300, insert_id=0x1234567890)
    stream.start_command()
    stream.ok()


def mysql_seeds():
    seeds = {}
    for options in range(8):
        seeds[f"native_{options}"] = mysql_session(options)
    seeds["caching_sha2_fast"] = mysql_session(0, method=b"caching_sha2_password", authentication=lambda s: (s.packet(b"\x01\x03"), s.ok()))
    seeds["caching_sha2_full_unix"] = mysql_session(0, method=b"caching_sha2_password", authentication=caching_sha2_full_authentication(False))
    seeds["caching_sha2_full_tcp"] = mysql_session(OPTION_TCP, method=b"caching_sha2_password", authentication=caching_sha2_full_authentication(True))
    seeds["caching_sha2_full_tcp_compressed"] = mysql_session(OPTION_TCP | OPTION_COMPRESSION, method=b"caching_sha2_password", authentication=caching_sha2_full_authentication(True))
    seeds["sha256_rsa_key"] = mysql_session(OPTION_TCP, method=b"sha256_password", authentication=sha256_authentication(RSA_PUBLIC_KEY))
    seeds["sha256_ed25519_key"] = mysql_session(OPTION_TCP, method=b"sha256_password", authentication=sha256_authentication(ED25519_PUBLIC_KEY))
    seeds["switch_to_caching_sha2"] = mysql_session(OPTION_TCP, authentication=auth_switch(b"caching_sha2_password"))
    seeds["switch_to_native"] = mysql_session(0, method=b"caching_sha2_password", authentication=auth_switch(b"mysql_native_password"))
    seeds["switch_to_unknown"] = mysql_session(0, authentication=auth_switch(b"auth_gssapi_client"))
    seeds["switch_to_old_password"] = mysql_session(0, authentication=lambda s: s.packet(b"\xfe"))
    seeds["unknown_method_in_handshake"] = mysql_session(0, method=b"client_ed25519", authentication=auth_switch(b"mysql_native_password"))
    seeds["access_denied"] = mysql_session(0, authentication=lambda s: s.error(1045, b"Access denied for user 'user'@'localhost' (using password: YES)", b"#28000"), query=None)
    seeds["init_db"] = mysql_session(0, capabilities=SERVER_CAPABILITIES & ~CLIENT_CONNECT_WITH_DB, after_auth=init_db)
    seeds["init_db_compressed"] = mysql_session(OPTION_COMPRESSION, capabilities=SERVER_CAPABILITIES & ~CLIENT_CONNECT_WITH_DB, after_auth=init_db)
    seeds["no_compression_on_server"] = mysql_session(OPTION_COMPRESSION, capabilities=SERVER_CAPABILITIES & ~CLIENT_COMPRESS)
    seeds["no_backslash_escapes"] = no_backslash_escapes_session()
    seeds["no_backslash_escapes_in_status"] = mysql_session(0, status=STATUS_AUTOCOMMIT | STATUS_NO_BACKSLASH_ESCAPES)
    seeds["multiple_results"] = mysql_session(0, query=multiple_results)
    seeds["multiple_results_compressed"] = mysql_session(OPTION_COMPRESSION, query=multiple_results)
    seeds["query_error"] = mysql_session(0, query=query_error)
    seeds["error_in_rows"] = mysql_session(OPTION_TCP, query=error_in_rows)
    seeds["ok_with_info"] = mysql_session(0, query=ok_with_info)
    seeds["empty_result"] = mysql_session(0, query=lambda s: query_and_ping(s, rows=[]))
    seeds["local_infile"] = mysql_session(0, query=lambda s: (s.start_command(), s.packet(b"\xfb/etc/passwd")))

    # An error instead of the handshake, without the SQL state, as servers send it before the handshake.
    error_stream = Stream()
    error_stream.error(1040, b"Too many connections", b"")
    seeds["error_before_handshake"] = bytes([0]) + error_stream.data

    old_stream = Stream()
    old_stream.handshake(capabilities=SERVER_CAPABILITIES & ~CLIENT_PROTOCOL_41)
    seeds["protocol_40"] = bytes([0]) + old_stream.data

    mariadb = Stream()
    mariadb.handshake(version=b"5.5.5-10.11.6-MariaDB-0+deb12u1", capabilities=(SERVER_CAPABILITIES & ~1) | (1 << 11))
    seeds["ssl_requested"] = bytes([OPTION_TCP]) + mariadb.data + b"\x16\x03\x03\x00\x05\x02\x00\x00\x01\x00"

    return seeds


def no_backslash_escapes_session():
    stream = Stream()
    stream.handshake()
    stream.ok()
    stream.start_command()
    stream.ok()
    stream.start_command()
    stream.result_set([(b"@@sql_mode", TYPE_VAR_STRING)], [[b"NO_BACKSLASH_ESCAPES,STRICT_TRANS_TABLES"]])
    stream.start_command()
    stream.ok()
    stream.start_command()
    stream.result_set([(b"@@sql_mode", TYPE_VAR_STRING)], [[b"STRICT_TRANS_TABLES"]])
    query_and_ping(stream)
    return bytes([0]) + stream.data


# ---------------------------------------------------------------- Output


def mongodb_seeds():
    bodies = {
        "hello": hello_reply(),
        "hello_replica_set": REPLICA_SET_HELLO,
        "hello_mongos": MONGOS_HELLO,
        "find": FIND_REPLY,
        "get_more": GET_MORE_REPLY,
        "error": ERROR_REPLY,
        "sasl_start": SASL_START_REPLY,
        "sasl_continue": SASL_CONTINUE_REPLY,
        "kill_cursors": KILL_CURSORS_REPLY,
    }

    replies = {}
    for name, body in bodies.items():
        replies[f"msg_{name}"] = bytes([OP_MSG]) + op_msg(body)
    replies["reply_hello"] = bytes([OP_REPLY]) + op_reply(hello_reply())
    replies["reply_error"] = bytes([OP_REPLY]) + op_reply(document(e_string("$err", "not master"), e_int32("code", 10107)), flags=2)
    replies["msg_checksum"] = bytes([OP_MSG]) + op_msg(FIND_REPLY, checksum=True)
    replies["msg_sequence"] = bytes([OP_MSG]) + op_msg(document(e_double("ok", 1.0)), sequences=[("documents", [document(e_int32("a", 1)), document(e_int32("a", 2))])])
    sequence = cstring("documents") + document()
    replies["msg_sequence_first"] = bytes([OP_MSG]) + struct.pack("<I", 0) + b"\x01" + struct.pack("<i", len(sequence) + 4) + sequence + b"\x00" + document(e_double("ok", 1.0))
    replies["msg_more_to_come"] = bytes([OP_MSG]) + op_msg(document(e_double("ok", 1.0)), flags=2)
    replies["msg_unknown_flag"] = bytes([OP_MSG]) + op_msg(document(e_double("ok", 1.0)), flags=1 << 16)
    replies["compressed_noop_msg"] = bytes([OP_COMPRESSED]) + op_compressed(2013, op_msg(GET_MORE_REPLY), 0)
    replies["compressed_noop_reply"] = bytes([OP_COMPRESSED]) + op_compressed(1, op_reply(hello_reply()), 0)
    if zstandard is not None:
        replies["compressed_zstd_msg"] = bytes([OP_COMPRESSED]) + op_compressed(2013, op_msg(FIND_REPLY), 3)
        replies["compressed_zstd_reply"] = bytes([OP_COMPRESSED]) + op_compressed(1, op_reply(REPLICA_SET_HELLO), 3)
    else:
        print("The module `zstandard` is not installed: the seeds with zstd are not written", file=sys.stderr)
    replies["compressed_snappy"] = bytes([OP_COMPRESSED]) + op_compressed(2013, op_msg(ERROR_REPLY), 1)

    documents = {f"body_{name}": body for name, body in bodies.items()}
    documents["all_types"] = ALL_TYPES
    documents["empty"] = document()
    documents["nested_100"] = nested(100)
    documents["nested_250"] = nested(250)
    documents["code_w_scope_nested"] = document(e_code_w_scope("c", "f()", document(e_code_w_scope("d", "g()", document(e_regex("r", "", ""))))))
    documents["decimals"] = document(*[e_decimal128(str(i), value) for i, value in enumerate(DECIMALS)])
    documents["long_name"] = document(e_int32("n" * 300, 1))
    documents["duplicate_names"] = document(e_int32("ok", 0), e_int32("ok", 1))
    documents["array_holes"] = document(e_array("a", document(e_int32("5", 1), e_int32("x", 2))))
    return replies, documents


def write_corpus(directory, seeds, readme):
    os.makedirs(directory, exist_ok=True)
    for name, data in seeds.items():
        with open(os.path.join(directory, name), "wb") as f:
            f.write(data)
    with open(os.path.join(directory, "README"), "w") as f:
        f.write(readme + "\n")


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
    replies, documents = mongodb_seeds()
    source = "Generated by tests/fuzz/tools/generate_mongodb_mysql_client_seeds.py"
    write_corpus(os.path.join(root, "mongodb_reply_fuzzer.in"), replies, f"{source}: replies of MongoDB servers after the 16-byte header, with a byte of the operation in front.")
    write_corpus(os.path.join(root, "bson_fuzzer.in"), documents, f"{source}: BSON documents.")
    write_corpus(os.path.join(root, "mysql_client_fuzzer.in"), mysql_seeds(), f"{source}: whole sessions of MySQL servers, with a byte of options in front.")


if __name__ == "__main__":
    main()
