#!/usr/bin/env python3
"""A fake MongoDB deployment for the tests of the MongoDB client of ClickHouse.

It speaks enough of the wire protocol for the `mongodb` table function and the dictionary source:
the handshake (the legacy `OP_QUERY` form and `OP_MSG`), the SCRAM-SHA-1 and SCRAM-SHA-256 authentication,
and the `find`, `getMore` and `killCursors` commands.

The collection name of the `find` command selects the reply, see `find`. Some collections make the server
misbehave in a way that a real server never does: this is what the tests of malformed replies need.
The filter of `find` is applied only to the collections of `FILTERED_COLLECTIONS`, the other ones are returned whole.

Every command other than the handshake and the authentication is appended to the log file as a line of JSON,
together with the role of the server that received it, so that a test can show what the client has sent.
The identifier of the logical session of a command is random, so the log has a placeholder instead of it.
As a real server does, the deployment refuses to continue or to close a cursor from another session.

The application name of the connection string (`appName`) selects a handshake that a real server never makes,
see `hello`.

Usage: fake_mongodb_server.py --port-file FILE --log FILE
           [--topology standalone|replica_set|two_primaries|removed_member|sharded] [--auth] [--host ADDRESS]
           [--ports PORT,...] [--log-connections]

The servers listen on free ports that the kernel selects, or on the given ones, and the ports are written
to the port file, one per line:
- standalone: the server;
- replica_set: the primary, the secondary;
- two_primaries: a former primary that still says that it is the primary, and the primary that was elected after it;
- removed_member: the primary, and a server that was removed from the replica set and still says that it is a secondary;
- sharded: the router.
"""

import argparse
import base64
import decimal
import hashlib
import hmac
import json
import math
import os
import socketserver
import struct
import sys
import threading
import time
from fractions import Fraction

OP_REPLY = 1
OP_QUERY = 2004
OP_MSG = 2013

# What `find` returns when it has sent the reply itself and the connection goes on.
SENT = object()

# The users of the server: name -> (password, mechanisms, whether the server honours `skipEmptyExchange`).
USERS = {
    "user": ("password", ["SCRAM-SHA-1", "SCRAM-SHA-256"], True),
    "old_user": ("old password", ["SCRAM-SHA-1"], True),
    "three_steps": ("password", ["SCRAM-SHA-256"], False),
    "unicode_user": ("pässwörd пароль", ["SCRAM-SHA-256"], True),
    "a=b,c": ("password", ["SCRAM-SHA-256"], True),
    # The server answers this user with a message that is too long for an authentication conversation.
    "long_payload": ("password", ["SCRAM-SHA-256"], True),
}
# The users that are kept outside of the server, for the PLAIN mechanism: name -> password.
EXTERNAL_USERS = {"ldap_user": "ldap password"}
SCRAM_SALT = b"0123456789abcdef"
SCRAM_ITERATIONS = 4096


# BSON values that have no counterpart among the types of Python.
class ObjectId:
    def __init__(self, data):
        self.data = data


class Binary:
    def __init__(self, data, subtype=0):
        self.data = data
        self.subtype = subtype


class DateTime:
    def __init__(self, milliseconds):
        self.milliseconds = milliseconds


class Int64:
    def __init__(self, value):
        self.value = value


class Decimal128:
    EXPONENT_BIAS = 6176

    def __init__(self, low, high):
        self.low = low
        self.high = high

    @staticmethod
    def parse(text):
        """From the text of a number with at most 33 digits, `NaN`, `Infinity` or `-Infinity`."""
        sign, digits, exponent = decimal.Decimal(text).as_tuple()
        if exponent == "n":
            return Decimal128(0, 0x1F << 58)
        if exponent == "F":
            return Decimal128(0, (sign << 63) | (0x1E << 58))
        significand = int("".join(map(str, digits)))
        biased_exponent = exponent + Decimal128.EXPONENT_BIAS
        return Decimal128(significand & ((1 << 64) - 1), (sign << 63) | (biased_exponent << 49) | (significand >> 64))

    def as_fraction(self):
        """The exact value, or nothing if it is not finite."""
        if (self.high >> 59) & 0xF == 0xF:
            return None
        significand = ((self.high & ((1 << 49) - 1)) << 64) | self.low
        exponent = ((self.high >> 49) & 0x3FFF) - Decimal128.EXPONENT_BIAS
        return (-1 if self.high >> 63 else 1) * significand * Fraction(10) ** exponent


class Timestamp:
    def __init__(self, seconds, increment):
        self.seconds = seconds
        self.increment = increment


class Regex:
    def __init__(self, pattern, options):
        self.pattern = pattern
        self.options = options


class Raw:
    """An element with the given type byte and payload, to send what the encoder would not produce."""

    def __init__(self, kind, payload):
        self.kind = kind
        self.payload = payload


class Other:
    """A value of a type that needs no payload: undefined, the minimum key, the maximum key."""

    def __init__(self, kind):
        self.kind = kind


class Pairs:
    """A document as a list of names and values, which can repeat a name, unlike a dictionary."""

    def __init__(self, *pairs):
        self.pairs = pairs

    def items(self):
        return self.pairs


def cstring(value):
    return value.encode() + b"\0"


def encode_string(value):
    data = value.encode() + b"\0"
    return struct.pack("<i", len(data)) + data


def encode_element(name, value):
    if isinstance(value, Raw):
        kind, payload = value.kind, value.payload
    elif isinstance(value, Other):
        kind, payload = value.kind, b""
    elif isinstance(value, bool):
        kind, payload = 0x08, bytes([value])
    elif isinstance(value, float):
        kind, payload = 0x01, struct.pack("<d", value)
    elif isinstance(value, str):
        kind, payload = 0x02, encode_string(value)
    elif isinstance(value, (dict, Pairs)):
        kind, payload = 0x03, encode_document(value)
    elif isinstance(value, list):
        kind, payload = 0x04, encode_document({str(i): item for i, item in enumerate(value)})
    elif isinstance(value, bytes):
        kind, payload = 0x05, struct.pack("<i", len(value)) + b"\0" + value
    elif isinstance(value, Binary):
        kind, payload = 0x05, struct.pack("<i", len(value.data)) + bytes([value.subtype]) + value.data
    elif isinstance(value, ObjectId):
        kind, payload = 0x07, value.data
    elif isinstance(value, DateTime):
        kind, payload = 0x09, struct.pack("<q", value.milliseconds)
    elif value is None:
        kind, payload = 0x0A, b""
    elif isinstance(value, Regex):
        kind, payload = 0x0B, cstring(value.pattern) + cstring(value.options)
    elif isinstance(value, Timestamp):
        kind, payload = 0x11, struct.pack("<II", value.increment, value.seconds)
    elif isinstance(value, Int64):
        kind, payload = 0x12, struct.pack("<q", value.value)
    elif isinstance(value, Decimal128):
        kind, payload = 0x13, struct.pack("<QQ", value.low, value.high)
    elif isinstance(value, int):
        kind, payload = 0x10, struct.pack("<i", value)
    else:
        raise TypeError(f"Cannot encode {value!r}")
    return bytes([kind]) + cstring(name) + payload


def encode_document(document):
    body = b"".join(encode_element(name, value) for name, value in document.items())
    return struct.pack("<i", len(body) + 5) + body + b"\0"


def decode_document(data, is_array=False):
    """Decodes a document into the types of JSON. What JSON does not have is written in the MongoDB Extended JSON."""
    (size,) = struct.unpack_from("<i", data)
    assert size == len(data) and data[-1] == 0, "malformed document"
    result = [] if is_array else {}
    pos = 4
    while pos < size - 1:
        kind = data[pos]
        name_end = data.index(b"\0", pos + 1)
        name = data[pos + 1 : name_end].decode()
        pos = name_end + 1
        if kind == 0x01:
            (value,) = struct.unpack_from("<d", data, pos)
            pos += 8
        elif kind == 0x02:
            (length,) = struct.unpack_from("<i", data, pos)
            value = data[pos + 4 : pos + 4 + length - 1].decode()
            pos += 4 + length
        elif kind in (0x03, 0x04):
            (length,) = struct.unpack_from("<i", data, pos)
            value = decode_document(data[pos : pos + length], is_array=(kind == 0x04))
            pos += length
        elif kind == 0x05:
            (length,) = struct.unpack_from("<i", data, pos)
            value = {
                "$binary": base64.b64encode(data[pos + 5 : pos + 5 + length]).decode(),
                "$type": "%02x" % data[pos + 4],
            }
            pos += 5 + length
        elif kind == 0x07:
            value = {"$oid": data[pos : pos + 12].hex()}
            pos += 12
        elif kind == 0x08:
            value = data[pos] != 0
            pos += 1
        elif kind == 0x09:
            value = {"$date": struct.unpack_from("<q", data, pos)[0]}
            pos += 8
        elif kind == 0x0A:
            value = None
        elif kind == 0x10:
            (value,) = struct.unpack_from("<i", data, pos)
            pos += 4
        elif kind == 0x12:
            value = {"$numberLong": str(struct.unpack_from("<q", data, pos)[0])}
            pos += 8
        else:
            raise ValueError(f"Cannot decode the type 0x{kind:02x}")
        if is_array:
            result.append(value)
        else:
            result[name] = value
    return result


def binary_payload(data, offset):
    """The bytes of a binary element that starts at the offset of its value."""
    (length,) = struct.unpack_from("<i", data, offset)
    return data[offset + 5 : offset + 5 + length]


def find_binary(document_bytes, wanted_name):
    """The bytes of a top-level binary element of an encoded document."""
    pos = 4
    while pos < len(document_bytes) - 1:
        kind = document_bytes[pos]
        name_end = document_bytes.index(b"\0", pos + 1)
        name = document_bytes[pos + 1 : name_end].decode()
        pos = name_end + 1
        if name == wanted_name:
            assert kind == 0x05, "the payload is not binary"
            return binary_payload(document_bytes, pos)
        pos += element_size(kind, document_bytes, pos)
    return None


def element_size(kind, data, pos):
    if kind in (0x01, 0x09, 0x11, 0x12):
        return 8
    if kind in (0x02, 0x0D, 0x0E):
        return 4 + struct.unpack_from("<i", data, pos)[0]
    if kind in (0x03, 0x04):
        return struct.unpack_from("<i", data, pos)[0]
    if kind == 0x05:
        return 5 + struct.unpack_from("<i", data, pos)[0]
    if kind == 0x07:
        return 12
    if kind == 0x08:
        return 1
    if kind in (0x06, 0x0A, 0x7F, 0xFF):
        return 0
    if kind == 0x10:
        return 4
    if kind == 0x13:
        return 16
    raise ValueError(f"Cannot skip the type 0x{kind:02x}")


def scram_keys(mechanism, user, password):
    if mechanism == "SCRAM-SHA-1":
        hash_name = "sha1"
        # The password of SCRAM-SHA-1 is the digest of an older mechanism.
        prepared = hashlib.md5(f"{user}:mongo:{password}".encode()).hexdigest().encode()
    else:
        hash_name = "sha256"
        # The passwords of the users of this server do not change under SASLprep.
        prepared = password.encode()
    salted = hashlib.pbkdf2_hmac(hash_name, prepared, SCRAM_SALT, SCRAM_ITERATIONS)
    client_key = hmac.new(salted, b"Client Key", hash_name).digest()
    stored_key = hashlib.new(hash_name, client_key).digest()
    server_key = hmac.new(salted, b"Server Key", hash_name).digest()
    return hash_name, client_key, stored_key, server_key


OID = ObjectId(bytes.fromhex("67bf6cc44ebc466d33d42fb2"))
PADDING = "p" * 1000000

# The code, and the variables that it uses: both follow the size of the whole value.
CODE = "function() { return \"x\"; }"
SCOPE = {"x": 1, "price": Decimal128.parse("80.00")}
CODE_WITH_SCOPE = encode_string(CODE) + encode_document(SCOPE)

# The types that have no counterpart in JSON.
RARE_TYPES = {
    "decimal": Decimal128.parse("80.00"),
    "large_decimal": Decimal128.parse("-1.2E+10"),
    "nan": Decimal128.parse("NaN"),
    "inf": Decimal128.parse("Infinity"),
    "minus_inf": Decimal128.parse("-Infinity"),
    "undefined": Other(0x06),
    "code": Raw(0x0D, encode_string(CODE)),
    "code_with_scope": Raw(0x0F, struct.pack("<i", len(CODE_WITH_SCOPE) + 4) + CODE_WITH_SCOPE),
    "min_key": Other(0xFF),
    "max_key": Other(0x7F),
    # Outside the range of `Float64` in both directions.
    "huge_decimal": Decimal128.parse("1E+400"),
    "tiny_decimal": Decimal128.parse("1E-400"),
}

# The elections that the primary and the former primary have won.
ELECTION_ID = ObjectId(bytes.fromhex("7fffffff0000000000000002"))
FORMER_ELECTION_ID = ObjectId(bytes.fromhex("7fffffff0000000000000001"))

# The documents of the collections that are returned as they are. The second value is the size of a batch.
COLLECTIONS = {
    "types": (
        [
            {
                "_id": OID,
                "double": 1.5,
                "string": "hello",
                "document": {"a": 1, "b": [1.5, "x", None, True], "c": {"d": Int64(-5)}},
                "array": [1, 2, 3],
                "nested_array": [[1, 2], [], [3]],
                "strings": ["a", OID, 7, 2.5, False],
                "binary": b"\x00\x01binary\xff",
                "uuid": Binary(bytes.fromhex("f0e7773691d148ce8f0115123ca1c7ed"), 4),
                "bool": True,
                "date": DateTime(1577836800123),
                "nothing": None,
                "int32": -7,
                "int64": Int64(4000000000),
                # 1.50
                "decimal": Decimal128(150, 0x303C000000000000),
                "timestamp": Timestamp(1577836800, 3),
                "regex": Regex("^a.*", "i"),
                "undefined": Other(0x06),
                "number_as_string": "42",
            },
            # A repeated name: the first value is taken.
            Pairs(("_id", OID), ("int32", 1), ("int32", 2), ("string", None), ("string", "ignored")),
            # Missing and null fields get the default values, numbers are converted to the type of the column.
            {"_id": OID, "double": 2, "int32": 3.0, "int64": True, "bool": 0, "string": 5, "array": [None, 4.0, "5"]},
        ],
        100,
    ),
    # BSON dates are milliseconds since the epoch: 2020-01-01 00:00:00.123, 1969-12-31 23:59:58.5,
    # and 2290-01-01, which does not fit into DateTime64(9).
    "dates": (
        [
            {
                "x": DateTime(1577836800123),
                "n": DateTime(-1500),
                "a": [DateTime(1577836800123), None, DateTime(-1500)],
                "nested": [[DateTime(1577836800123)], []],
                "far": DateTime(10098259200000),
            }
        ],
        100,
    ),
    "numbers": ([{"x": i, "s": f"row {i}"} for i in range(10)], 3),
    "empty": ([], 100),
    # A number that no integer type can hold.
    "out_of_range": ([{"x": 1e300}], 100),
    # A datetime with milliseconds, as a value and in an array.
    "dates_ms": ([{"dt": DateTime(1704067200123), "a": [DateTime(1704067200123)]}], 100),
    # Three batches of 8 MB each. The documents share the string, so that the fixture takes no memory.
    "large_batches": ([{"x": i, "padding": PADDING} for i in range(24)], 8),
    # Numbers that only the wide integer types can hold.
    "large_double": ([{"x": 1e30, "y": -1e30, "a": [1e30, 2.5]}], 100),
    "rare_types": (
        [
            {
                **RARE_TYPES,
                "document": RARE_TYPES,
                "array": list(RARE_TYPES.values()),
                "decimals": [Decimal128.parse("1.50"), None, 3, 2.5, "4.56", Decimal128.parse("0E+10")],
                "nested_decimals": [[Decimal128.parse("1.50"), Int64(-2)], [], [Decimal128.parse("0.019")]],
            }
        ],
        100,
    ),
    # The numbers and the other values that a `Decimal` column can hold, some with digits below its scale.
    "decimals": (
        [
            {"id": 1, "price": Decimal128.parse("80.00")},
            {"id": 2, "price": 80},
            {"id": 3, "price": 80.0},
            {"id": 4, "price": Decimal128.parse("1.239")},
            {"id": 5, "price": 1.231},
            {"id": 6, "price": Decimal128.parse("-1.239")},
            {"id": 7, "price": Int64(7)},
            {"id": 8, "price": "80.005"},
            {"id": 9, "price": None},
            {"id": 10},
            {"id": 11, "price": True},
            {"id": 12, "price": Decimal128.parse("1.2E+6")},
            {"id": 13, "price": 0.29},
            {"id": 14, "price": Decimal128.parse("0.29")},
        ],
        100,
    ),
    # The values that a `Decimal(9, 2)` column cannot hold.
    "decimal_errors": (
        [
            {
                "nan": Decimal128.parse("NaN"),
                "inf": Decimal128.parse("-Infinity"),
                "large": Decimal128.parse("1E+30"),
                "large_double": 1e30,
                "text": "abc",
                "suffix": "1.5 USD",
                "dash": "-",
                "point": ".",
                "points": "1.234.567",
                "exponent": "e5",
                "doc": {"a": 1},
                "array": [1, Decimal128.parse("1E+30")],
            }
        ],
        100,
    ),
    "dictionary": ([{"id": i, "key": f"k{i}", "value": f"value {i}", "number": i * 10} for i in range(5)], 2),
    # Documents with nested documents. The first one is the document of https://github.com/ClickHouse/ClickHouse/issues/51929
    "restaurants": (
        [
            {
                "id": 1,
                "name": "Riviera Caterer",
                "address": {
                    "building": "2780",
                    "coord": [-73.98241999999999, 40.579505],
                    "street": "Stillwell Avenue",
                    "zipcode": "11224",
                },
                "grades": [
                    {"date": DateTime(1402358400000), "grade": "A", "score": 5},
                    {"date": DateTime(1370390400000), "grade": "B", "score": 7},
                ],
                "borough": "Brooklyn",
                "cuisine": "American",
                "restaurant_id": "40356018",
            },
            {"id": 2, "name": "No address"},
            {"id": 3, "name": "Null address", "address": None, "grades": None},
            # A null, a missing, an unknown and a repeated field, and another order of the fields.
            {
                "id": 4,
                "name": "Morris Park Bake Shop",
                "address": Pairs(
                    ("street", None), ("floor", 2), ("coord", [None, 40.8]), ("building", "1007"), ("building", "ignored")
                ),
                "grades": [None, {}, {"score": 2, "inspector": "x"}],
            },
            {"id": 5, "name": "Wendy's", "address": {"zipcode": "11225", "building": "469"}, "grades": []},
        ],
        2,
    ),
    # Strings, and values that are not strings, for the columns that are parsed from text.
    "texts": (
        [
            {
                "id": 1,
                "lc": "a",
                "alc": ["a"],
                "fs": "ab",
                "ip": "9.0.0.1",
                "n_ip": "9.0.0.1",
                "ip6": "::1",
                "e": "b",
                "m": {"a": 1, "b": 2},
                "j": {"a": 1, "b": 2},
            },
            {
                "id": 2,
                "lc": 9,
                "alc": [],
                "fs": "abc",
                "ip": "10.0.0.1",
                "ip6": "2001:db8::1",
                "e": "a",
                "m": {},
                "j": {},
            },
            {"id": 3, "lc": 10, "alc": ["b", None, 9], "fs": "", "ip": "10.0.0.2", "ip6": "::ffff:1.2.3.4", "m": {"a": None}},
            {"id": 4, "lc": None, "alc": None, "fs": None, "ip": None, "ip6": None, "e": None, "m": None},
            {"id": 5},
        ],
        2,
    ),
    "nested": (
        [
            {
                "json": {
                    "int32": 1,
                    "int64": Int64(4000000000),
                    "double": 1.5,
                    "bool": True,
                    "string": "x",
                    "date": DateTime(1577836800123),
                    "old_date": DateTime(-1500),
                    "far_date": DateTime(10098259200000),
                    "timestamp": Timestamp(1577836800, 3),
                    "nothing": None,
                    "array": [1, 2],
                    "documents": [{"a": 1}, {"a": 2}],
                    "document": {"a": {"b": "c"}},
                },
                "us_date": {"text": "01/02/2020 10:00:00", "date": DateTime(1577836800123)},
                "json_array": [{"a": 1}, None, {}],
                "repeated": Pairs(("a", 1), ("a", 2)),
                "tuples": {"b": {"d": [1, 2], "c": "x"}, "a": 1},
                "tuple_matrix": [[{"a": 1}, {"b": "x"}], [], None],
                "positions": [1, None, "x"],
                "points": [[1.5, 2.5], None],
                "map_of_arrays": {"x": [1, 2], "y": [], "z": None},
                "map_of_documents": {"x": {"a": 1}, "y": {"b": "z"}},
                "maps": [{"a": 1, "b": 2}, {}, None],
                "wide": "-12345678901234567890123456789012345678901234567890",
                "string": "hello",
                "number": 5,
                "array": [1, 2],
                "wrong_element": [{"a": 1, "b": 2}, {"a": 3, "b": {}}],
                "wrong_value": {"a": 1, "b": []},
            }
        ],
        100,
    ),
}

# The collections whose filter is applied, as a real server does it. The filters of the other collections are only logged.
# A dictionary with the `DIRECT` layout asks the source for certain keys and expects only those back, and a filter of
# a `Decimal` column must not lose rows.
FILTERED_COLLECTIONS = ("decimals", "dictionary", "restaurants", "texts")


class BadValue(Exception):
    """A filter that a real server refuses."""


def filter_value(value):
    """A value of a filter as the documents of `COLLECTIONS` have it: `decode_document` writes a 64-bit integer
    in the MongoDB Extended JSON."""
    if isinstance(value, dict) and list(value) == ["$numberLong"]:
        return int(value["$numberLong"])
    return value


def exact_number(value):
    """The exact value of a finite number of any type, or nothing for everything else. A boolean is not a number."""
    if isinstance(value, Decimal128):
        return value.as_fraction()
    if isinstance(value, Int64):
        return Fraction(value.value)
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        return Fraction(value)
    return None


def bson_type(value):
    """The `$type` name of a value of a document."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int" if -(2**31) <= value < 2**31 else "long"
    for kind, name in (
        (float, "double"),
        (str, "string"),
        (dict, "object"),
        (list, "array"),
        (Int64, "long"),
        (Decimal128, "decimal"),
        (ObjectId, "objectId"),
        (Binary, "binData"),
        (DateTime, "date"),
        (Timestamp, "timestamp"),
        (Regex, "regex"),
    ):
        if isinstance(value, kind):
            return name
    raise BadValue(f"$type is not known for {type(value).__name__}")


def same_value(left, right):
    """The equality of a filter: numbers of different types are equal, and a boolean is not a number."""
    numbers = exact_number(left), exact_number(right)
    if None not in numbers:
        return numbers[0] == numbers[1]
    return isinstance(left, bool) == isinstance(right, bool) and left == right


def matches(document, query_filter):
    """Whether a document satisfies a filter of `find`. It knows what the dictionary source sends: the equality,
    `$in`, `$and` and `$or`, what the filters of a `Decimal` column need: `$eq`, `$lt`, `$gt` and `$not`, and the
    `$lte`, `$gte`, `$type` and `$exists` of the filters of an integer column. The comparisons with a number match only numbers, which are compared exactly.
    Every part of the filter is looked at, so that another operator is always noticed."""
    results = [matches_condition(document, name, condition) for name, condition in query_filter.items()]
    return all(results)


def matches_condition(document, name, condition):
    if name in ("$and", "$or"):
        if not condition:
            raise BadValue(f"{name} must be a nonempty array")
        results = [matches(document, item) for item in condition]
        return all(results) if name == "$and" else any(results)
    if name.startswith("$"):
        raise BadValue(f"unknown top level operator: {name}")
    value = document.get(name)
    condition = filter_value(condition)
    if not (isinstance(condition, dict) and next(iter(condition), "").startswith("$")):
        return same_value(value, condition)
    results = []
    for operator, operand in condition.items():
        if operator == "$in":
            results.append(any(same_value(value, filter_value(item)) for item in operand))
        elif operator == "$eq":
            results.append(same_value(value, filter_value(operand)))
        elif operator == "$type":
            names = operand if isinstance(operand, list) else [operand]
            results.append(name in document and bson_type(value) in names)
        elif operator == "$exists":
            results.append((name in document) == bool(operand))
        elif operator == "$not":
            results.append(not matches_condition(document, name, operand))
        elif operator in ("$lt", "$gt", "$lte", "$gte"):
            left, right = exact_number(value), exact_number(filter_value(operand))
            if right is None:
                raise BadValue(f"{operator} is known only for numbers")
            compare = {
                "$lt": lambda a, b: a < b,
                "$gt": lambda a, b: a > b,
                "$lte": lambda a, b: a <= b,
                "$gte": lambda a, b: a >= b,
            }[operator]
            results.append(left is not None and compare(left, right))
        else:
            raise BadValue(f"unknown operator: {operator}")
    return all(results)


class Deployment:
    def __init__(self, arguments):
        self.arguments = arguments
        self.lock = threading.Lock()
        self.cursors = {}
        self.last_cursor_id = 1000
        self.servers = []
        self.handshakes = 0
        self.handshakes_of_applications = {}

    def log(self, role, command):
        with self.lock:
            with open(self.arguments.log, "a") as f:
                f.write(json.dumps({"server": role, "command": command}) + "\n")

    def new_cursor(self, collection, documents, position, session):
        """A cursor keeps the documents of its `find`, so that `getMore` continues a filtered result."""
        with self.lock:
            self.last_cursor_id += 1
            self.cursors[self.last_cursor_id] = (collection, documents, position, session)
            return self.last_cursor_id


class Handler(socketserver.StreamRequestHandler):
    def setup(self):
        super().setup()
        self.deployment = self.server.deployment
        self.role = self.server.role
        self.authenticated = False
        self.conversation = None
        # The first session of this connection, and the session of the command that is being run.
        self.first_session = None
        self.session = None
        if self.deployment.arguments.log_connections:
            self.deployment.log(self.role, {"connected": True})

    def read_exactly(self, size):
        data = self.rfile.read(size)
        if len(data) != size:
            raise ConnectionError("the client has closed the connection")
        return data

    def handle(self):
        try:
            while True:
                header = self.rfile.read(16)
                if len(header) < 16:
                    return
                length, request_id, _, operation = struct.unpack("<iiii", header)
                body = self.read_exactly(length - 16)
                if operation == OP_QUERY:
                    # The flags, the collection, the numbers of documents to skip and to return, the query.
                    command_bytes = body[body.index(b"\0", 4) + 9 :]
                else:
                    assert operation == OP_MSG and body[4] == 0, (operation, body[:5])
                    command_bytes = body[5:]
                    (command_size,) = struct.unpack_from("<i", command_bytes)
                    command_bytes = command_bytes[:command_size]

                reply = self.run(command_bytes, request_id, operation)
                if reply is None:
                    return
                if reply is not SENT:
                    self.send(reply, request_id, operation)
        except ConnectionError:
            pass

    def send(self, reply, request_id, operation, response_to=None, flags=0):
        document = encode_document(reply)
        if operation == OP_QUERY:
            # The flags, the cursor, the position in the cursor, the number of documents.
            payload = struct.pack("<iqii", 0, 0, 0, 1) + document
            reply_operation = OP_REPLY
        else:
            payload = struct.pack("<I", flags) + b"\0" + document
            reply_operation = OP_MSG
        if response_to is None:
            response_to = request_id
        self.wfile.write(struct.pack("<iiii", 16 + len(payload), request_id + 1, response_to, reply_operation) + payload)
        self.wfile.flush()

    def hello(self, command):
        topology = self.deployment.arguments.topology
        reply = {
            "helloOk": True,
            "maxBsonObjectSize": 16 * 1024 * 1024,
            "maxMessageSizeBytes": 48000000,
            "maxWriteBatchSize": 100000,
            "minWireVersion": 0,
            "maxWireVersion": 21,
            "logicalSessionTimeoutMinutes": 30,
        }
        is_primary = self.role not in ("secondary", "removed")
        reply["ismaster"] = is_primary
        reply["isWritablePrimary"] = is_primary
        if topology in ("replica_set", "two_primaries", "removed_member"):
            hosts = [f"127.0.0.1:{server.server_address[1]}" for server in self.deployment.servers]
            own_address = hosts[self.deployment.servers.index(self.server)]
            if topology == "removed_member" and is_primary:
                # The other server is not in the configuration anymore, although it has not noticed it.
                hosts = [own_address]
            reply["setName"] = "rs"
            reply["setVersion"] = 1
            reply["secondary"] = not is_primary
            reply["hosts"] = hosts
            # Each of the two primaries knows only about itself.
            reply["primary"] = own_address if topology == "two_primaries" else hosts[0]
            reply["me"] = own_address
            if is_primary:
                reply["electionId"] = FORMER_ELECTION_ID if self.role == "former_primary" else ELECTION_ID
            reply["tags"] = {"role": self.role}
            # The secondary lags behind the primary by 100 seconds.
            reply["lastWrite"] = {"lastWriteDate": DateTime(1577836800000 - (0 if is_primary else 100000))}
        elif topology == "sharded":
            reply["msg"] = "isdbgrid"

        if command.get("loadBalanced"):
            # A load balancer: it tells which service is behind it, and does not tell that it has sessions.
            reply["serviceId"] = OID
            del reply["logicalSessionTimeoutMinutes"]

        application = command.get("client", {}).get("application", {}).get("name", "")
        port = self.server.server_address[1]
        if application.startswith("election"):
            # A replica set that has no primary when it is asked for the first time by this application, and has it later.
            with self.deployment.lock:
                count = self.deployment.handshakes_of_applications.get(application, 0) + 1
                self.deployment.handshakes_of_applications[application] = count
            address = f"127.0.0.1:{port}"
            reply.update({"setName": "rs", "hosts": [address], "me": address})
            if count == 1:
                reply.update({"ismaster": False, "isWritablePrimary": False, "secondary": True})
            else:
                reply.update({"secondary": False, "primary": address})
        elif application == "fractional_version":
            # A number of the protocol that is not an integer.
            reply["maxWireVersion"] = 21.5
        elif application == "ok_is_a_string":
            # A handshake whose flag of success is not a flag.
            reply["ok"] = "yes"
            return reply
        elif application == "no_sessions":
            # A server without logical sessions.
            del reply["logicalSessionTimeoutMinutes"]
        elif application == "old_wire":
            # A server older than MongoDB 6.0, where the versions of the configuration are compared before the elections.
            reply["maxWireVersion"] = 13
        elif application == "long_host_name":
            # A member of a replica set that names a member by a name that no host has.
            reply.update({"ismaster": False, "isWritablePrimary": False, "secondary": True, "setName": "rs"})
            reply["hosts"] = ["a" * 2000 + ":27017"]
        elif application == "many_tags":
            # A member of a replica set with more tags than anyone gives.
            reply.update({"ismaster": False, "isWritablePrimary": False, "secondary": True, "setName": "rs"})
            reply["tags"] = {f"tag{i}": "value" for i in range(200)}
        elif application == "many_members":
            # A member of a replica set that names more members than a replica set can have.
            reply.update({"ismaster": False, "isWritablePrimary": False, "secondary": True, "setName": "rs"})
            reply["hosts"] = [f"127.1.{i // 250}.{i % 250 + 1}:{port}" for i in range(1000)]
        elif application == "endless_discovery":
            # A secondary that names a primary at yet another address, which is this server again.
            with self.deployment.lock:
                self.deployment.handshakes += 1
                i = self.deployment.handshakes
            next_address = f"127.2.{i // 250}.{i % 250 + 1}:{port}"
            reply.update({"ismaster": False, "isWritablePrimary": False, "secondary": True, "setName": "rs"})
            reply["hosts"] = [next_address]
            reply["primary"] = next_address

        if "saslSupportedMechs" in command:
            user = command["saslSupportedMechs"].split(".", 1)[1]
            if user in USERS:
                reply["saslSupportedMechs"] = USERS[user][1]
        reply["ok"] = 1.0
        return reply

    def sasl_start(self, command, command_bytes):
        mechanism = command["mechanism"]
        if mechanism == "PLAIN":
            # The authorization identity (empty), the user, the password.
            # As a real server, this one has the mechanism only on the `$external` database.
            _, user, password = find_binary(command_bytes, "payload").decode().split("\0")
            if command.get("$db") != "$external" or EXTERNAL_USERS.get(user) != password:
                return {"ok": 0.0, "errmsg": "Authentication failed.", "code": 18, "codeName": "AuthenticationFailed"}
            self.authenticated = True
            self.deployment.log(self.role, {"authenticated": user, "mechanism": mechanism, "database": command["$db"]})
            return {"conversationId": 1, "done": True, "payload": b"", "ok": 1.0}

        client_first = find_binary(command_bytes, "payload").decode()
        assert client_first.startswith("n,,"), client_first
        client_first_bare = client_first[3:]
        attributes = dict(item.split("=", 1) for item in client_first_bare.split(","))
        user = attributes["n"].replace("=2C", ",").replace("=3D", "=")
        if user not in USERS or mechanism not in USERS[user][1]:
            return {"ok": 0.0, "errmsg": "Authentication failed.", "code": 18, "codeName": "AuthenticationFailed"}

        nonce = attributes["r"] + "ServerNonce"
        if user == "long_payload":
            nonce += "x" * 10000
        server_first = f"r={nonce},s={base64.b64encode(SCRAM_SALT).decode()},i={SCRAM_ITERATIONS}"
        skip_empty_exchange = USERS[user][2] and command.get("options", {}).get("skipEmptyExchange", False)
        self.conversation = (mechanism, user, client_first_bare, server_first, nonce, skip_empty_exchange)
        return {"conversationId": 1, "done": False, "payload": server_first.encode(), "ok": 1.0}

    def sasl_continue(self, command_bytes):
        if self.conversation is None:
            return {"ok": 0.0, "errmsg": "No SASL session state found", "code": 17}

        client_final = find_binary(command_bytes, "payload").decode()
        mechanism, user, client_first_bare, server_first, nonce, skip_empty_exchange = self.conversation
        if client_final == "":
            # The empty exchange after the proof of the server.
            self.authenticated = True
            return {"conversationId": 1, "done": True, "payload": b"", "ok": 1.0}

        without_proof, proof = client_final.rsplit(",p=", 1)
        assert without_proof == f"c=biws,r={nonce}", without_proof
        hash_name, client_key, stored_key, server_key = scram_keys(mechanism, user, USERS[user][0])
        auth_message = f"{client_first_bare},{server_first},{without_proof}".encode()
        signature = hmac.new(stored_key, auth_message, hash_name).digest()
        expected_proof = bytes(a ^ b for a, b in zip(client_key, signature))
        if base64.b64decode(proof) != expected_proof:
            return {"ok": 0.0, "errmsg": "Authentication failed.", "code": 18, "codeName": "AuthenticationFailed"}

        server_signature = hmac.new(server_key, auth_message, hash_name).digest()
        self.authenticated = skip_empty_exchange
        self.deployment.log(self.role, {"authenticated": user, "mechanism": mechanism})
        return {
            "conversationId": 1,
            "done": skip_empty_exchange,
            "payload": ("v=" + base64.b64encode(server_signature).decode()).encode(),
            "ok": 1.0,
        }

    def cursor_reply(self, collection, documents, position, batch_name):
        batch_size = COLLECTIONS[collection][1]
        batch = documents[position : position + batch_size]
        position += len(batch)
        cursor_id = self.deployment.new_cursor(collection, documents, position, self.session) if position < len(documents) else 0
        return {"cursor": {"id": Int64(cursor_id), "ns": f"db.{collection}", batch_name: batch}, "ok": 1.0}

    def find(self, collection, query_filter, request_id, operation):
        if collection in COLLECTIONS:
            documents = COLLECTIONS[collection][0]
            if collection in FILTERED_COLLECTIONS:
                try:
                    documents = [document for document in documents if matches(document, query_filter)]
                except BadValue as e:
                    return {"ok": 0.0, "errmsg": str(e), "code": 2, "codeName": "BadValue"}
            return self.cursor_reply(collection, documents, 0, "firstBatch")

        valid = encode_document({"x": 1})

        def cursor(batch, cursor_id=0):
            return {"cursor": {"id": Int64(cursor_id), "ns": f"db.{collection}", "firstBatch": batch}, "ok": 1.0}

        if collection == "slow_reply":
            # A reply that comes in pieces: every piece comes soon after the previous one,
            # and the whole reply takes 1.8 seconds.
            payload = struct.pack("<I", 0) + b"\0" + encode_document(cursor([{"x": 1}]))
            message = struct.pack("<iiii", 16 + len(payload), request_id + 1, request_id, OP_MSG) + payload
            for begin, end in ((0, 20), (20, 30), (30, 40), (40, len(message))):
                if begin:
                    time.sleep(0.6)
                self.wfile.write(message[begin:end])
                self.wfile.flush()
            return SENT
        if collection == "ok_is_a_string":
            # A reply that looks like a success to someone who takes any value for a flag.
            return {"cursor": {"id": Int64(0), "ns": f"db.{collection}", "firstBatch": []}, "ok": "yes", "errmsg": "access denied"}
        if collection == "server_error":
            return {"ok": 0.0, "errmsg": "something has failed", "code": 2, "codeName": "BadValue"}
        if collection == "malformed_document":
            # The embedded document claims to be shorter than the minimum.
            return cursor([Raw(0x03, valid), Raw(0x03, b"\x04\x00\x00\x00")])
        if collection == "unterminated_document":
            return cursor([Raw(0x03, b"\x05\x00\x00\x00\x01")])
        if collection == "not_a_document":
            return cursor([Raw(0x03, valid), 5])
        if collection == "malformed_field":
            # A string whose length points past the end of the document.
            return cursor([Raw(0x03, struct.pack("<i", 16) + b"\x02x\x00" + struct.pack("<i", 100) + b"abc\x00\x00")])
        if collection == "deeply_nested":
            # A real server does not store documents with more than 100 levels of nesting.
            document = {}
            for _ in range(300):
                document = {"a": document}
            return cursor([{"x": document}])
        if collection == "no_cursor":
            return {"ok": 1.0}
        if collection == "empty_batches":
            # A cursor that stays open and has nothing to return.
            return cursor([], self.deployment.new_cursor("empty", [], 0, self.session))
        if collection == "unknown_flag":
            # A flag from the lower 16 bits, which a client must understand to accept the message.
            self.send(cursor([]), request_id, operation, flags=1 << 5)
            return None
        if collection == "wrong_response_to":
            self.send(cursor([]), request_id, operation, response_to=request_id + 100)
            return None
        if collection == "huge_message":
            self.wfile.write(struct.pack("<iiii", 0x7FFFFFFF, request_id + 1, request_id, OP_MSG))
            self.wfile.flush()
            return None
        if collection == "negative_size":
            self.wfile.write(struct.pack("<iiii", -1, request_id + 1, request_id, OP_MSG))
            self.wfile.flush()
            return None
        if collection == "large_announced_message":
            # A size that the server is allowed to announce, without the message itself.
            self.wfile.write(struct.pack("<iiii", 40000000, request_id + 1, request_id, OP_MSG))
            self.wfile.flush()
            return None
        if collection == "truncated_message":
            self.wfile.write(struct.pack("<iiii", 1000, request_id + 1, request_id, OP_MSG) + b"\0" * 10)
            self.wfile.flush()
            return None
        if collection == "unknown_operation":
            self.wfile.write(struct.pack("<iiii", 20, request_id + 1, request_id, 12345) + b"\0" * 4)
            self.wfile.flush()
            return None
        if collection == "no_body":
            self.wfile.write(struct.pack("<iiii", 20, request_id + 1, request_id, OP_MSG) + b"\0" * 4)
            self.wfile.flush()
            return None
        return {"ok": 0.0, "errmsg": f"Unknown collection {collection}", "code": 26, "codeName": "NamespaceNotFound"}

    def take_session(self, lsid):
        """Returns the identifier of a session and what the log shows instead of it."""
        identifier = lsid.get("id") if isinstance(lsid, dict) else None
        is_uuid = (
            isinstance(identifier, dict)
            and identifier.get("$type") == "04"
            and len(base64.b64decode(identifier.get("$binary", ""))) == 16
        )
        if not is_uuid:
            # Shown as it is, to tell what is wrong with it.
            return None, lsid
        session = identifier["$binary"]
        if self.first_session is None:
            self.first_session = session
        return session, {"id": "<session>" if session == self.first_session else "<another session>"}

    def run(self, command_bytes, request_id, operation):
        command = decode_document(command_bytes)
        name = next(iter(command))

        if name in ("hello", "isMaster", "ismaster"):
            return self.hello(command)
        if name == "saslStart":
            return self.sasl_start(command, command_bytes)
        if name == "saslContinue":
            return self.sasl_continue(command_bytes)

        self.session = None
        if "lsid" in command:
            self.session, command["lsid"] = self.take_session(command["lsid"])
        if name == "endSessions":
            command[name] = [self.take_session(lsid)[1] for lsid in command[name]]

        self.deployment.log(self.role, command)

        if self.deployment.arguments.auth and not self.authenticated:
            return {"ok": 0.0, "errmsg": f"command {name} requires authentication", "code": 13, "codeName": "Unauthorized"}

        if name == "find":
            return self.find(command[name], command.get("filter", {}), request_id, operation)
        if name == "getMore":
            cursor_id = int(command[name]["$numberLong"])
            with self.deployment.lock:
                collection, documents, position, session = self.deployment.cursors[cursor_id]
                if session == self.session:
                    del self.deployment.cursors[cursor_id]
            if session != self.session:
                return self.another_session(name, cursor_id)
            return self.cursor_reply(collection, documents, position, "nextBatch")
        if name == "killCursors":
            with self.deployment.lock:
                for cursor in command["cursors"]:
                    cursor_id = int(cursor["$numberLong"])
                    if cursor_id in self.deployment.cursors and self.deployment.cursors[cursor_id][3] != self.session:
                        return self.another_session(name, cursor_id)
                    self.deployment.cursors.pop(cursor_id, None)
            return {"ok": 1.0}
        if name in ("ping", "endSessions"):
            return {"ok": 1.0}
        return {"ok": 0.0, "errmsg": f"no such command: '{name}'", "code": 59, "codeName": "CommandNotFound"}


    @staticmethod
    def another_session(name, cursor_id):
        return {
            "ok": 0.0,
            "errmsg": f"Cannot run {name} on cursor {cursor_id}, which was created in another session or without a session",
            "code": 13,
            "codeName": "Unauthorized",
        }


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port-file", required=True)
    parser.add_argument("--log", required=True)
    parser.add_argument(
        "--topology", default="standalone", choices=["standalone", "replica_set", "two_primaries", "removed_member", "sharded"]
    )
    parser.add_argument("--auth", action="store_true")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--ports", default="", help="the ports of the servers instead of free ones, separated by commas")
    parser.add_argument("--log-connections", action="store_true", help="write every accepted connection to the log")
    arguments = parser.parse_args()

    # For the encoding of a deeply nested document.
    sys.setrecursionlimit(10000)

    deployment = Deployment(arguments)
    roles = {
        "standalone": ["standalone"],
        "replica_set": ["primary", "secondary"],
        "two_primaries": ["former_primary", "primary"],
        "removed_member": ["primary", "removed"],
        "sharded": ["mongos"],
    }[arguments.topology]
    ports = [int(port) for port in arguments.ports.split(",")] if arguments.ports else [0] * len(roles)
    assert len(ports) == len(roles), "the number of ports differs from the number of servers"
    for role, port in zip(roles, ports):
        server = Server((arguments.host, port), Handler)
        server.deployment = deployment
        server.role = role
        deployment.servers.append(server)

    # The sockets listen at this point. The rename makes the port file appear with its full content.
    with open(arguments.port_file + ".tmp", "w") as f:
        for server in deployment.servers:
            f.write(f"{server.server_address[1]}\n")
    os.rename(arguments.port_file + ".tmp", arguments.port_file)

    threads = [threading.Thread(target=server.serve_forever, daemon=True) for server in deployment.servers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


if __name__ == "__main__":
    main()
