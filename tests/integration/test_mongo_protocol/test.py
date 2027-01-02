# -*- coding: utf-8 -*-

import datetime
import logging
import os
import socket
import struct
import threading
import time

import bson
import pymongo
import pytest

from pymongo.write_concern import WriteConcern

from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
cluster.add_instance(
    "node",
    main_configs=[
        "configs/mongo.xml",
        "configs/log.xml",
        "configs/users.xml",
        "configs/remote_servers.xml",
    ],
    user_configs=["configs/default_password.xml", "configs/single_session_user.xml"],
    env_variables={"UBSAN_OPTIONS": "print_stacktrace=1"},
)

server_port = 27017

OP_MSG = 2013


def wait_for(condition, timeout=60):
    """An update is a mutation, which is asynchronous, so the new value is awaited rather than
    read straight back."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(1)
    return condition()


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # Wait for the Mongo handler to start.
        # Cluster.start waits until port 9000 becomes accessible.
        # Server opens the Mongo compatibility port a bit later.
        cluster.instances["node"].wait_for_log_line("Mongo compatibility protocol")
        cluster.instances["node"].wait_for_log_line(
            "Mongo endpoint with a default session user"
        )
        yield cluster
    except Exception as ex:
        logging.exception(ex)
        raise ex
    finally:
        cluster.shutdown()


def make_client(user="default", password="123", database="default"):
    node = cluster.instances["node"]
    return pymongo.MongoClient(
        f"mongodb://{user}:{password}@{node.ip_address}:{server_port}/{database}?authMechanism=PLAIN"
    )


def encode_op_msg(command, request_id=1):
    """Encodes a command document as a single OP_MSG frame with one body section."""
    body = b"\x00" + bson.encode(command)
    payload = struct.pack("<I", 0) + body  # flag bits, then the sections
    length = 16 + len(payload)
    header = struct.pack("<iiii", length, request_id, 0, OP_MSG)
    return header + payload


def read_op_msg(sock):
    """Reads exactly one reply frame and returns its body document."""
    header = b""
    while len(header) < 16:
        chunk = sock.recv(16 - len(header))
        assert chunk, "connection closed while reading a reply header"
        header += chunk
    length = struct.unpack("<i", header[:4])[0]
    payload = b""
    while len(payload) < length - 16:
        chunk = sock.recv(length - 16 - len(payload))
        assert chunk, "connection closed while reading a reply body"
        payload += chunk
    # 4 bytes of flag bits, then the section kind byte, then the document.
    return bson.decode(payload[5:])


def connect_raw(port=server_port):
    node = cluster.instances["node"]
    sock = socket.create_connection((node.ip_address, port), timeout=30)
    sock.settimeout(30)
    return sock


def without_ids(documents):
    """The documents without their object ids. A collection of documents returns the `_id` of every
    document it reads, as MongoDB does; a test that is about the fields the document holds compares
    them without an id nobody chose."""
    return [
        {name: value for name, value in document.items() if name != "_id"}
        for document in documents
    ]


def test_count_query(started_cluster):
    client = make_client()
    db = client["db"]
    collection = db["count"]

    collection.drop()
    documents = [
        {"name": "Bob Johnson", "age": 32, "city": 1},
        {"name": "Charlie Brown", "age": 24, "city": 2},
        {"name": "David Williams", "age": 40, "city": 3},
    ]
    collection.insert_many(documents)

    assert collection.estimated_document_count() == 3

    collection.delete_many({"age": 24})

    assert collection.estimated_document_count() == 2


def test_find_query(started_cluster):
    client = make_client()
    db = client["db"]
    collection = db["find"]

    collection.drop()
    documents = [
        {"name": "Bob Johnson", "age": 32, "city": "New York"},
        {"name": "Charlie Brown", "age": 24, "city": "Los Angeles"},
        {"name": "David Williams", "age": 40, "city": "Chicago"},
    ]
    collection.insert_many(documents)

    find_docs = [doc for doc in collection.find({})]
    find_docs = sorted(find_docs, key=lambda x: x["age"])

    assert without_ids(find_docs) == [
        {"name": "Charlie Brown", "age": 24, "city": "Los Angeles"},
        {"name": "Bob Johnson", "age": 32, "city": "New York"},
        {"name": "David Williams", "age": 40, "city": "Chicago"},
    ]

    # Every document is read back with the object id the insert gave it.
    assert all(isinstance(doc["_id"], str) and doc["_id"] for doc in find_docs)

    find_docs = [doc for doc in collection.find({}).limit(2)]
    assert len(find_docs) == 2

    find_docs = [doc for doc in collection.find({"age": 24})]
    assert without_ids(find_docs) == [
        {"name": "Charlie Brown", "age": 24, "city": "Los Angeles"},
    ]

    # An inclusion projection keeps `_id` unless it excludes it, as MongoDB does. A string that
    # starts with `$` is a field path, and any other string is a literal.
    find_docs = [doc for doc in collection.find(projection={"abacaba": "$name"})]
    assert all("_id" in doc for doc in find_docs)
    find_docs = sorted(without_ids(find_docs), key=lambda x: x["abacaba"])
    assert find_docs == [
        {"abacaba": "Bob Johnson"},
        {"abacaba": "Charlie Brown"},
        {"abacaba": "David Williams"},
    ]
    find_docs = [doc for doc in collection.find(projection={"_id": 0, "label": "name"})]
    assert find_docs == [{"label": "name"}] * 3

    find_docs = [doc for doc in collection.find().sort("city", 1)]
    assert without_ids(find_docs) == [
        {"name": "David Williams", "age": 40, "city": "Chicago"},
        {"name": "Charlie Brown", "age": 24, "city": "Los Angeles"},
        {"name": "Bob Johnson", "age": 32, "city": "New York"},
    ]


def test_index(started_cluster):
    """An index is created on a column, and a field of a collection of documents is a path of the
    document rather than a column, so an index over one is an error - and the reads it would have
    sped up answer the same without it."""
    client = make_client()
    db = client["db"]
    collection = db["index"]

    collection.drop()
    documents = [
        {"name": "Bob Johnson", "age": 32, "city": "New York"},
        {"name": "Charlie Brown", "age": 24, "city": "Los Angeles"},
        {"name": "David Williams", "age": 40, "city": "Chicago"},
    ]
    collection.insert_many(documents)

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index("age")
    assert "not a column of the collection" in str(error.value)

    find_docs = [doc for doc in collection.find({})]
    find_docs = sorted(find_docs, key=lambda x: x["age"])

    assert without_ids(find_docs) == [
        {"name": "Charlie Brown", "age": 24, "city": "Los Angeles"},
        {"name": "Bob Johnson", "age": 32, "city": "New York"},
        {"name": "David Williams", "age": 40, "city": "Chicago"},
    ]


def test_authentication_user_differs_from_database(started_cluster):
    """The user name comes from the `PLAIN` payload, not from the authentication database."""
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS mongo_user", password="123")
    node.query(
        "CREATE USER mongo_user IDENTIFIED WITH plaintext_password BY 'mongo_pass'", password="123"
    )
    node.query("GRANT CURRENT GRANTS ON *.* TO mongo_user", password="123")

    # The authentication database `admin` is neither the user name nor an existing database.
    client = make_client(user="mongo_user", password="mongo_pass", database="admin")
    collection = client["db_auth"]["users"]
    collection.drop()
    collection.insert_many([{"id": 1}])
    assert without_ids(collection.find({})) == [{"id": 1}]

    # A wrong password must be rejected rather than accepted because `$db` happens to match.
    bad_client = make_client(user="mongo_user", password="wrong", database="admin")
    with pytest.raises(pymongo.errors.PyMongoError):
        bad_client["db_auth"]["users"].insert_many([{"id": 2}])

    node.query("DROP USER mongo_user", password="123")


def test_same_collection_in_two_databases(started_cluster):
    """Two Mongo databases with the same collection name must not share a table."""
    client = make_client()
    first = client["db_first"]["shared"]
    second = client["db_second"]["shared"]

    first.drop()
    second.drop()

    first.insert_many([{"id": 1, "value": "first"}])
    second.insert_many([{"id": 2, "value": "second"}])

    assert without_ids(first.find({})) == [{"id": 1, "value": "first"}]
    assert without_ids(second.find({})) == [{"id": 2, "value": "second"}]

    assert first.estimated_document_count() == 1
    assert second.estimated_document_count() == 1

    # Dropping one of them must leave the other one alone.
    first.drop()
    assert second.estimated_document_count() == 1
    assert without_ids(second.find({})) == [{"id": 2, "value": "second"}]


def test_insert_special_values(started_cluster):
    """Values are never concatenated into the query text, so quotes are inserted verbatim."""
    client = make_client()
    collection = client["db"]["special_values"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "name": "O'Reilly"},
            {"id": 2, "name": "a'); DROP TABLE db.special_values; --"},
            {"id": 3, "name": 'back\\slash and "quotes"'},
        ]
    )

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == [
        {"id": 1, "name": "O'Reilly"},
        {"id": 2, "name": "a'); DROP TABLE db.special_values; --"},
        {"id": 3, "name": 'back\\slash and "quotes"'},
    ]


def test_insert_arrays(started_cluster):
    client = make_client()
    collection = client["db"]["arrays"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "tags": ["a", "b", "c"]},
            {"id": 2, "tags": []},
        ]
    )

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == [
        {"id": 1, "tags": ["a", "b", "c"]},
        {"id": 2, "tags": []},
    ]


def test_insert_heterogeneous_documents(started_cluster):
    """A collection keeps whole documents, so there is no schema for a later document to contradict:
    a document may leave out a field another one has, and may hold a field no document before it
    had."""
    client = make_client()
    collection = client["db"]["heterogeneous"]

    collection.drop()
    # The second document has no `b`, and it stays a document without one.
    collection.insert_many([{"a": 1, "b": 2}, {"a": 3}])

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["a"])
    assert without_ids(found) == [{"a": 1, "b": 2}, {"a": 3}]

    # A field no document had before is written as well.
    collection.insert_many([{"a": 4, "new_field": 5}])

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["a"])
    assert without_ids(found) == [
        {"a": 1, "b": 2},
        {"a": 3},
        {"a": 4, "new_field": 5},
    ]

    # A field a document does not have holds no value, which is what `$exists` answers.
    found = sorted((doc for doc in collection.find({"b": {"$exists": True}})), key=lambda x: x["a"])
    assert without_ids(found) == [{"a": 1, "b": 2}]


def test_create_collection(started_cluster):
    client = make_client()
    db = client["db_create"]
    db.drop_collection("explicit")

    db.create_collection("explicit")
    assert "explicit" in db.list_collection_names()

    # A collection created explicitly keeps whole documents, exactly like one created by the first
    # insert into it, so it starts out empty and holds whatever the documents that arrive say.
    assert [doc for doc in db["explicit"].find({})] == []

    db["explicit"].insert_many([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}])
    found = sorted((doc for doc in db["explicit"].find({})), key=lambda x: x["a"])
    assert without_ids(found) == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]

    assert without_ids(db["explicit"].find({"a": 2})) == [{"a": 2, "b": "y"}]

    db.drop_collection("explicit")
    assert "explicit" not in db.list_collection_names()


def test_create_collection_rejects_unsupported_options(started_cluster):
    """A plain `MergeTree` collection must not acknowledge Mongo collection semantics it cannot provide."""
    client = make_client()
    db = client["db_create"]
    db.drop_collection("capped")

    with pytest.raises(pymongo.errors.OperationFailure, match="not supported"):
        db.command("create", "capped", capped=True)
    assert "capped" not in db.list_collection_names()


def test_schemaful_json_id_shape_is_not_document_collection(started_cluster):
    """A user table with the document collection's columns stays a schemaful table."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["schemaful_json_id"]

    collection.drop()
    node.query(
        "CREATE TABLE db.schemaful_json_id (_id String, json JSON) ENGINE = MergeTree ORDER BY _id",
        password="123",
    )
    node.query(
        'INSERT INTO db.schemaful_json_id FORMAT JSONEachRow\n{"_id":"external", "json":{"field":1}}',
        password="123",
    )

    assert list(collection.find({})) == [{"_id": "external", "json": {"field": 1}}]

    collection.drop()


def test_ordered_insert_keeps_the_successful_prefix(started_cluster):
    """A later bad document in an ordered insert reports a write error without rolling back the prefix."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["ordered_insert_prefix"]

    collection.drop()
    node.query("CREATE TABLE db.ordered_insert_prefix (id Int64) ENGINE = MergeTree ORDER BY id", password="123")

    with pytest.raises(pymongo.errors.BulkWriteError):
        collection.insert_many([{"id": 1}, {"id": "not an integer"}])
    assert list(collection.find({}, {"_id": 0})) == [{"id": 1}]

    collection.drop()


def test_increment_update(started_cluster):
    """An update of a collection of documents rewrites the document rather than the columns of a
    row, which is not supported yet: it is refused with an error, and the documents are left as
    they were. The same update of a table created in ClickHouse works - `test_update_operators`
    covers it."""
    client = make_client()
    collection = client["db"]["increment"]

    collection.drop()
    collection.insert_many([{"id": 1, "counter": 10}, {"id": 2, "counter": 20}])

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.update_many({"id": 1}, {"$inc": {"counter": 5}})
    assert "is not supported yet" in str(error.value)

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == [{"id": 1, "counter": 10}, {"id": 2, "counter": 20}]


def test_two_frames_in_one_packet(started_cluster):
    """Two messages sent in a single write must be answered as two separate messages."""
    sock = connect_raw()
    try:
        first = encode_op_msg({"isMaster": 1, "$db": "admin"}, request_id=1)
        second = encode_op_msg({"isMaster": 1, "$db": "admin"}, request_id=2)
        sock.sendall(first + second)

        assert read_op_msg(sock)["ok"] == 1.0
        assert read_op_msg(sock)["ok"] == 1.0
    finally:
        sock.close()


def test_frame_split_across_packets(started_cluster):
    """A message split across two writes must be reassembled instead of truncated."""
    sock = connect_raw()
    try:
        frame = encode_op_msg({"isMaster": 1, "$db": "admin"})
        sock.sendall(frame[:10])
        time.sleep(0.5)
        sock.sendall(frame[10:])

        assert read_op_msg(sock)["ok"] == 1.0
    finally:
        sock.close()


def encode_op_msg_with_sequence(command, identifier, documents, request_id=1):
    """Encodes a command as one OP_MSG frame: a body section and one document sequence section."""
    body = b"\x00" + bson.encode(command)
    sequence_payload = identifier.encode() + b"\x00" + b"".join(bson.encode(document) for document in documents)
    sequence = b"\x01" + struct.pack("<i", 4 + len(sequence_payload)) + sequence_payload
    payload = struct.pack("<I", 0) + body + sequence
    header = struct.pack("<iiii", 16 + len(payload), request_id, 0, OP_MSG)
    return header + payload


def test_the_statements_of_a_write_in_the_command_body(started_cluster):
    """`OP_MSG` lets a client send the statements of a write either as a document sequence or as an
    array field of the command body; both are the same command. A document sequence that names
    another field than the one of the command is refused rather than executed."""
    node = cluster.instances["node"]
    database = make_client()["db"]
    database["body_only"].drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.body_only (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )

    # `Database.command` sends the whole command as one body section.
    reply = database.command("insert", "body_only", documents=[{"id": 1, "value": 1}, {"id": 2, "value": 2}])
    assert reply["ok"] == 1.0 and reply["n"] == 2

    reply = database.command("update", "body_only", updates=[{"q": {"id": 1}, "u": {"$set": {"value": 10}}, "multi": True}])
    assert reply["ok"] == 1.0

    reply = database.command("delete", "body_only", deletes=[{"q": {"id": 2}, "limit": 0}])
    assert reply["ok"] == 1.0

    assert node.query("SELECT id, value FROM db.body_only ORDER BY id", password="123") == "1\t10\n"

    sock = connect_raw()
    try:
        # A command that runs a query is refused before a login, so the connection logs in first.
        sock.sendall(
            encode_op_msg(
                {
                    "saslStart": 1,
                    "mechanism": "PLAIN",
                    "payload": bson.Binary(b"\x00default\x00123"),
                    "$db": "admin",
                }
            )
        )
        assert read_op_msg(sock)["ok"] == 1.0

        # A sequence named after another field of the command.
        sock.sendall(
            encode_op_msg_with_sequence(
                {"insert": "body_only", "$db": "db"}, "deletes", [{"id": 3, "value": 3}]
            )
        )
        reply = read_op_msg(sock)
        assert reply["ok"] == 0.0
        assert "must be named 'documents', not 'deletes'" in reply["errmsg"]

        # The statements sent both in the body and as a sequence.
        sock.sendall(
            encode_op_msg_with_sequence(
                {"insert": "body_only", "documents": [{"id": 4, "value": 4}], "$db": "db"},
                "documents",
                [{"id": 5, "value": 5}],
            )
        )
        reply = read_op_msg(sock)
        assert reply["ok"] == 0.0
        assert "both in the command body and as a document sequence" in reply["errmsg"]
    finally:
        sock.close()

    assert node.query("SELECT id, value FROM db.body_only ORDER BY id", password="123") == "1\t10\n"
    node.query("DROP TABLE db.body_only", password="123")


@pytest.mark.parametrize(
    "message_length",
    [
        0,  # shorter than the header
        15,  # still shorter than the header
        0x7FFFFFFF,  # larger than the advertised maximum message size
    ],
)
def test_invalid_message_length(started_cluster, message_length):
    """An out of range message length must be rejected without an unbounded allocation."""
    sock = connect_raw()
    try:
        sock.sendall(struct.pack("<iiii", message_length, 1, 0, OP_MSG))
        # The server closes the connection instead of trying to read the declared length.
        sock.settimeout(30)
        assert sock.recv(1) == b""
    finally:
        sock.close()

    # The server is still healthy and answers on a new connection.
    assert cluster.instances["node"].query("SELECT 1", password="123").strip() == "1"


@pytest.mark.parametrize("document_length", [0, 4, 0x7FFFFFFF])
def test_invalid_bson_length(started_cluster, document_length):
    """A BSON length that does not fit the frame must be rejected, not trusted."""
    sock = connect_raw()
    try:
        body = b"\x00" + struct.pack("<i", document_length) + b"\x00" * 8
        payload = struct.pack("<I", 0) + body
        sock.sendall(struct.pack("<iiii", 16 + len(payload), 1, 0, OP_MSG) + payload)
        sock.settimeout(30)
        # Either an error document or a closed connection is fine; a hang or a crash is not.
        sock.recv(4096)
    finally:
        sock.close()

    assert cluster.instances["node"].query("SELECT 1", password="123").strip() == "1"


def test_delete_one_is_rejected(started_cluster):
    """`delete_one` (limit: 1) cannot be expressed as a ClickHouse mutation, so it must be
    rejected instead of being silently widened into `deleteMany`."""
    client = make_client()
    collection = client["db"]["delete_one_rejected"]

    collection.drop()
    collection.insert_many([{"id": 1}, {"id": 2}])

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.delete_one({"id": 1})

    # Nothing was deleted: the unsupported shape must not delete every matching row.
    assert collection.estimated_document_count() == 2


def test_bulk_delete_executes_every_spec(started_cluster):
    """A `delete` command may carry several delete specs; all of them must be executed."""
    client = make_client()
    collection = client["db"]["bulk_delete"]

    collection.drop()
    collection.insert_many([{"id": 1}, {"id": 2}, {"id": 3}])

    collection.bulk_write([pymongo.DeleteMany({"id": 1}), pymongo.DeleteMany({"id": 2})])

    # A mutation is asynchronous, so the reply carries no count of its own -
    # `test_mutation_replies_report_unknown_counts` is about that. What every spec did is what
    # the collection holds afterwards.
    assert wait_for(lambda: collection.estimated_document_count() == 1)
    assert [document["id"] for document in collection.find({})] == [3]


def test_mutation_replies_report_unknown_counts(started_cluster):
    """An asynchronous ClickHouse mutation cannot report its exact affected-row count when it
    is acknowledged."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["mutation_reply_counts"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.mutation_reply_counts (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "value": 1}, {"id": 2, "value": 2}])

    result = collection.update_many({"id": {"$gte": 1}}, {"$inc": {"value": 1}})
    assert result.matched_count == 0
    assert result.modified_count == 0
    assert wait_for(lambda: collection.find_one({"id": 1})["value"] == 2)

    result = collection.delete_many({"id": {"$gte": 1}})
    assert result.deleted_count == 0
    assert wait_for(lambda: collection.estimated_document_count() == 0)


def test_ordered_bulk_mutation_reports_the_successful_prefix(started_cluster):
    """A failure in a later bulk spec leaves the preceding mutation acknowledged rather than
    turning the whole command into a retry-unsafe error."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["ordered_bulk_mutation_prefix"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.ordered_bulk_mutation_prefix (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "value": 1}, {"id": 2, "value": 2}])

    with pytest.raises(pymongo.errors.BulkWriteError) as error:
        collection.bulk_write(
            [
                pymongo.UpdateMany({"id": 1}, {"$inc": {"value": 1}}),
                pymongo.UpdateMany({"id": 2}, {"$set": {"unknown_column": 1}}),
            ]
        )
    # The count of a mutation is not known when it is acknowledged, so what says that the first
    # spec ran is the value it wrote.
    assert error.value.details["writeErrors"][0]["index"] == 1
    assert wait_for(lambda: collection.find_one({"id": 1})["value"] == 2)

    with pytest.raises(pymongo.errors.BulkWriteError) as error:
        collection.bulk_write(
            [
                pymongo.DeleteMany({"id": 1}),
                pymongo.DeleteMany({"unknown_column": 1}),
            ]
        )
    assert error.value.details["writeErrors"][0]["index"] == 1
    assert wait_for(lambda: collection.estimated_document_count() == 1)


def test_a_bulk_command_with_an_unsupported_shape_writes_nothing(started_cluster):
    """A shape this endpoint does not implement - `updateOne`, `upsert`, `deleteOne` - is a fault
    of the whole command, so a valid statement before it in the same bulk command must not have
    been written either: a partial write of a refused command is not safe to retry."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["bulk_unsupported_shape"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.bulk_unsupported_shape (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "value": 1}, {"id": 2, "value": 2}])

    for refused in (
        pymongo.UpdateOne({"id": 2}, {"$set": {"value": 0}}),
        pymongo.UpdateMany({"id": 2}, {"$set": {"value": 0}}, upsert=True),
    ):
        with pytest.raises(pymongo.errors.PyMongoError):
            collection.bulk_write([pymongo.UpdateMany({"id": 1}, {"$inc": {"value": 1}}), refused])

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.bulk_write([pymongo.DeleteMany({"id": 1}), pymongo.DeleteOne({"id": 2})])

    # An acknowledged write is synchronous here, so what the first statement would have written
    # is visible right away if it ran.
    found = sorted(collection.find({}), key=lambda document: document["id"])
    assert without_ids(found) == [{"id": 1, "value": 1}, {"id": 2, "value": 2}]

    # The same statements, unordered, are refused the same way: the shape is checked before the
    # order of the statements matters.
    with pytest.raises(pymongo.errors.PyMongoError):
        collection.bulk_write(
            [pymongo.UpdateMany({"id": 1}, {"$inc": {"value": 1}}), pymongo.UpdateOne({"id": 2}, {"$set": {"value": 0}})],
            ordered=False,
        )
    found = sorted(collection.find({}), key=lambda document: document["id"])
    assert without_ids(found) == [{"id": 1, "value": 1}, {"id": 2, "value": 2}]


def test_a_namespace_dropped_after_its_probe_is_still_missing(started_cluster):
    """The commands that read a missing collection as empty, or write to it as matching nothing,
    probe for it first; a `drop` of another session between the probe and the statement must
    not turn that promise into a plain error. The failpoint holds every command after its probe,
    the collection (or the database) is dropped meanwhile, and the command then runs its
    statement over a namespace that is gone."""
    node = cluster.instances["node"]
    client = make_client()

    def while_dropped(action, drop_query):
        node.query("SYSTEM ENABLE FAILPOINT mongo_pause_after_namespace_probe", password="123")
        try:
            outcome = {}

            def run():
                try:
                    outcome["result"] = action()
                except Exception as e:  # pylint: disable=broad-except
                    outcome["error"] = e

            thread = threading.Thread(target=run)
            thread.start()
            # The command is held after its probe, and this returns once it is there.
            node.query("SYSTEM WAIT FAILPOINT mongo_pause_after_namespace_probe PAUSE", password="123")
            node.query(drop_query, password="123")
        finally:
            node.query("SYSTEM DISABLE FAILPOINT mongo_pause_after_namespace_probe", password="123")
        thread.join(timeout=60)
        assert not thread.is_alive()
        if "error" in outcome:
            raise outcome["error"]
        return outcome["result"]

    def fresh_collection(name):
        node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
        node.query(f"DROP TABLE IF EXISTS db.{name}", password="123")
        node.query(
            f"CREATE TABLE db.{name} (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
            password="123",
        )
        collection = client["db"][name]
        collection.insert_many([{"id": 1, "value": 1}, {"id": 2, "value": 2}])
        return collection

    drop = "DROP TABLE db.dropped_after_probe"

    collection = fresh_collection("dropped_after_probe")
    assert while_dropped(lambda: list(collection.find({})), drop) == []

    collection = fresh_collection("dropped_after_probe")
    assert while_dropped(lambda: collection.count_documents({}), drop) == 0

    collection = fresh_collection("dropped_after_probe")
    assert while_dropped(lambda: collection.distinct("id"), drop) == []

    collection = fresh_collection("dropped_after_probe")
    assert while_dropped(lambda: list(collection.aggregate([{"$match": {"id": 1}}])), drop) == []

    collection = fresh_collection("dropped_after_probe")
    result = while_dropped(lambda: collection.update_many({"id": 1}, {"$set": {"value": 0}}), drop)
    assert result.acknowledged and result.matched_count == 0

    collection = fresh_collection("dropped_after_probe")
    result = while_dropped(lambda: collection.delete_many({"id": 1}), drop)
    assert result.acknowledged and result.deleted_count == 0

    node.query("CREATE DATABASE IF NOT EXISTS dropped_db_after_probe", password="123")
    node.query(
        "CREATE TABLE dropped_db_after_probe.coll (id Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    assert (
        while_dropped(
            lambda: client["dropped_db_after_probe"].list_collection_names(),
            "DROP DATABASE dropped_db_after_probe",
        )
        == []
    )

    # An error of the same code about another table is still an error: a view over a table that
    # is gone exists itself, so the command it names is not read as empty.
    node.query("DROP TABLE IF EXISTS db.view_base", password="123")
    node.query("DROP TABLE IF EXISTS db.view_over_dropped", password="123")
    node.query("CREATE TABLE db.view_base (id Int64) ENGINE = MergeTree ORDER BY id", password="123")
    node.query("CREATE VIEW db.view_over_dropped AS SELECT * FROM db.view_base", password="123")
    node.query("DROP TABLE db.view_base", password="123")
    with pytest.raises(pymongo.errors.PyMongoError):
        list(client["db"]["view_over_dropped"].find({}))
    node.query("DROP TABLE db.view_over_dropped", password="123")


def test_update_one_and_upsert_are_rejected(started_cluster):
    """`update_one` (multi: false) and `upsert: true` cannot be expressed as a ClickHouse
    mutation, so they must be rejected instead of being silently widened or dropped."""
    client = make_client()
    collection = client["db"]["update_one_rejected"]

    collection.drop()
    collection.insert_many([{"id": 1, "counter": 10}, {"id": 2, "counter": 20}])

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.update_one({"id": 1}, {"$set": {"counter": 0}})

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.update_many({"id": 1}, {"$set": {"counter": 0}}, upsert=True)

    # Nothing was updated by the rejected commands.
    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == [{"id": 1, "counter": 10}, {"id": 2, "counter": 20}]


def test_find_by_bool_and_double(started_cluster):
    """Filters and comparison operators must cover every scalar type the insert path can
    create a column from, not only int and String."""
    client = make_client()
    collection = client["db"]["scalar_types"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "active": True, "score": 1.5},
            {"id": 2, "active": False, "score": 2.5},
        ]
    )

    assert [doc["id"] for doc in collection.find({"active": True})] == [1]
    assert [doc["id"] for doc in collection.find({"score": 2.5})] == [2]
    assert [doc["id"] for doc in collection.find({"score": {"$gt": 2.0}})] == [2]
    assert [doc["id"] for doc in collection.find({"active": {"$ne": True}})] == [2]


def test_unknown_operator_is_an_error(started_cluster):
    """An unsupported operator object must produce a controlled Mongo error, not a null
    AST inside the wire handlers."""
    client = make_client()
    collection = client["db"]["unknown_operator"]

    collection.drop()
    collection.insert_many([{"id": 1}, {"id": 2}])

    # `$typo` is not an operator at all, so it stays unsupported however much of the Mongo
    # surface is implemented, unlike the `$in` and `$mod` this test used before.
    with pytest.raises(pymongo.errors.PyMongoError):
        [doc for doc in collection.find({"id": {"$typo": 1}})]

    # The server is still healthy after the rejected query.
    assert [doc["id"] for doc in collection.find({"id": 1})] == [1]


def test_aggregate(started_cluster):
    """An aggregation pipeline becomes a chain of `SELECT`s, so the stages that fill a clause
    already filled by an earlier one have to continue on top of a subquery.

    The accumulators read a number, and a path of a stored document is a `Dynamic` value whose type
    is a property of the row - `test_accumulators_over_a_document_collection_are_an_error` covers
    what such a collection answers - so the table here is one created in ClickHouse."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["aggregate"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.aggregate (id Int64, city String, score Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [
            {"id": 1, "city": "berlin", "score": 10},
            {"id": 2, "city": "berlin", "score": 20},
            {"id": 3, "city": "paris", "score": 30},
            {"id": 4, "city": "paris", "score": 40},
            {"id": 5, "city": "rome", "score": 50},
        ]
    )

    assert list(collection.aggregate([{"$group": {"_id": None, "c": {"$sum": 1}, "s": {"$sum": "$score"}}}])) == [
        {"_id": None, "c": 5, "s": 150}
    ]

    assert list(
        collection.aggregate(
            [
                {"$match": {"city": {"$ne": "rome"}}},
                {"$group": {"_id": "$city", "c": {"$sum": 1}, "a": {"$avg": "$score"}}},
                {"$sort": {"_id": 1}},
            ]
        )
    ) == [{"_id": "berlin", "c": 2, "a": 15.0}, {"_id": "paris", "c": 2, "a": 35.0}]

    # A `$match` after a `$group` filters the groups rather than the documents.
    assert list(
        collection.aggregate(
            [
                {"$group": {"_id": "$city", "c": {"$sum": 1}}},
                {"$match": {"c": {"$gt": 1}}},
                {"$sort": {"_id": 1}},
            ]
        )
    ) == [{"_id": "berlin", "c": 2}, {"_id": "paris", "c": 2}]

    assert list(collection.aggregate([{"$match": {"score": {"$gte": 30}}}, {"$count": "c"}])) == [{"c": 3}]

    # `$skip` before `$limit` is a `LIMIT ... OFFSET ...`, the other order is not.
    assert [doc["score"] for doc in collection.aggregate([{"$sort": {"score": 1}}, {"$skip": 1}, {"$limit": 2}])] == [20, 30]
    assert [doc["score"] for doc in collection.aggregate([{"$sort": {"score": 1}}, {"$limit": 2}, {"$skip": 1}])] == [20]

    with pytest.raises(pymongo.errors.PyMongoError):
        list(collection.aggregate([{"$unwind": "$city"}]))

    # The server is still healthy after the rejected pipeline.
    assert list(collection.aggregate([{"$match": {"id": 1}}, {"$count": "c"}])) == [{"c": 1}]


def test_distinct(started_cluster):
    """`distinct` is a `$group` on the field, and it takes a filter like a `find` does."""
    client = make_client()
    collection = client["db"]["distinct_values"]

    collection.drop()
    collection.insert_many(
        [{"id": 1, "city": "berlin"}, {"id": 2, "city": "berlin"}, {"id": 3, "city": "paris"}]
    )

    assert sorted(collection.distinct("city")) == ["berlin", "paris"]
    assert sorted(collection.distinct("city", {"id": {"$gte": 3}})) == ["paris"]
    assert sorted(collection.distinct("id")) == [1, 2, 3]


def test_server_commands(started_cluster):
    """The commands a driver or a shell sends without touching a collection. They have to answer,
    because a client that cannot ping or read the version of the server does not get as far as a
    query."""
    client = make_client()
    database = client["db"]

    assert database.command("ping")["ok"] == 1
    assert database.command("buildInfo")["version"]
    assert len(database.command("buildInfo")["versionArray"]) == 4
    assert database.command("connectionStatus")["ok"] == 1

    # There are no server side cursors: the whole result is returned in the first batch.
    killed = database.command("killCursors", "any_collection", cursors=[])
    assert killed["cursorsKilled"] == []
    assert killed["ok"] == 1
    # Every requested id is one the server does not know, and a malformed request is refused.
    killed = database.command("killCursors", "any_collection", cursors=[bson.Int64(123), bson.Int64(456)])
    assert killed["cursorsNotFound"] == [123, 456]
    assert killed["cursorsKilled"] == []
    for malformed in [{"cursors": "oops"}, {}]:
        with pytest.raises(pymongo.errors.OperationFailure):
            database.command("killCursors", "any_collection", **malformed)
    with pytest.raises(pymongo.errors.OperationFailure):
        database.command("killCursors", "", cursors=[])
    assert database.command("endSessions", [])["ok"] == 1


def test_drop_database(started_cluster):
    """A `dropDatabase` of a database that does not exist is a success in Mongo, so it stays one
    here as well."""
    client = make_client()
    client["dropped_db"]["users"].insert_one({"id": 1})
    assert "dropped_db" in client.list_database_names()

    assert client["dropped_db"].command("dropDatabase")["ok"] == 1
    assert "dropped_db" not in client.list_database_names()
    assert client["dropped_db"].command("dropDatabase")["ok"] == 1


def test_unwind_and_the_other_stages(started_cluster):
    """`$unwind` is an `ARRAY JOIN`, which drops a document whose array is empty unless the stage
    asks to keep it. It walks an array, which a path of a stored document is only for some of its
    rows, so the table is one created in ClickHouse - a collection of documents answers the error
    `test_unwind_of_a_document_collection_is_an_error` pins."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["unwound"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.unwound (id Int64, tags Array(String)) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "tags": ["red", "green"]}, {"id": 2, "tags": []}])

    assert [(d["id"], d["tags"]) for d in collection.aggregate([{"$unwind": "$tags"}, {"$sort": {"id": 1, "tags": 1}}])] == [
        (1, "green"),
        (1, "red"),
    ]
    assert [
        (d["id"], d["tags"])
        for d in collection.aggregate(
            [{"$unwind": {"path": "$tags", "preserveNullAndEmptyArrays": True}}, {"$sort": {"id": 1, "tags": 1}}]
        )
    ] == [(1, "green"), (1, "red"), (2, None)]
    assert [
        d["position"]
        for d in collection.aggregate(
            [{"$unwind": {"path": "$tags", "includeArrayIndex": "position"}}, {"$sort": {"position": 1}}]
        )
    ] == [0, 1]
    # A document kept although its array held nothing has no element and no position of one.
    assert [
        (d["id"], d["tags"], d["position"])
        for d in collection.aggregate(
            [
                {
                    "$unwind": {
                        "path": "$tags",
                        "preserveNullAndEmptyArrays": True,
                        "includeArrayIndex": "position",
                    }
                },
                {"$sort": {"id": 1, "tags": 1}},
            ]
        )
    ] == [(1, "green", 1), (1, "red", 0), (2, None, None)]

    assert list(collection.aggregate([{"$unwind": "$tags"}, {"$sortByCount": "$tags"}])) == [
        {"_id": "green", "count": 1},
        {"_id": "red", "count": 1},
    ]
    assert list(collection.aggregate([{"$match": {"id": 1}}, {"$unset": "tags"}])) == [{"id": 1}]
    assert list(collection.aggregate([{"$sample": {"size": 1}}, {"$count": "c"}])) == [{"c": 1}]


def test_update_operators(started_cluster):
    """The update operators all become the assignments of one `ALTER TABLE ... UPDATE`, so a
    statement that both sets and increments is a single mutation. An update writes columns, so it
    is a table created in ClickHouse that it is tested over - `test_increment_update` covers what a
    collection of documents answers instead."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["updated"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.updated (id Int64, name String, age Int64, tags Array(String)) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "name": "alpha", "age": 30, "tags": ["red"]}])

    collection.update_many({"id": 1}, {"$set": {"name": "beta"}, "$inc": {"age": 5}})
    assert wait_for(lambda: collection.find_one({"id": 1})["age"] == 35)
    assert collection.find_one({"id": 1})["name"] == "beta"

    collection.update_many({"id": 1}, {"$mul": {"age": 2}})
    assert wait_for(lambda: collection.find_one({"id": 1})["age"] == 70)

    collection.update_many({"id": 1}, {"$push": {"tags": "green"}})
    assert wait_for(lambda: collection.find_one({"id": 1})["tags"] == ["red", "green"])

    collection.update_many({"id": 1}, {"$addToSet": {"tags": "green"}})
    assert collection.find_one({"id": 1})["tags"] == ["red", "green"]

    collection.update_many({"id": 1}, {"$pull": {"tags": "red"}})
    assert wait_for(lambda: collection.find_one({"id": 1})["tags"] == ["green"])

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.update_many({"id": 1}, {"$bit": {"age": {"and": 1}}})


def test_update_by_a_nested_field(started_cluster):
    """The filter of an `update` names a nested field the same way the filter of a `find` does: as a
    dotted path. An update writes columns, so the table is one created in ClickHouse, whose nested
    field is the column `profile.name`."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["nested_update"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.nested_update (id Int64, `profile.name` String, flag Int64) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [
            {"id": 1, "profile": {"name": "alpha"}, "flag": 0},
            {"id": 2, "profile": {"name": "beta"}, "flag": 0},
        ]
    )

    assert [doc["id"] for doc in collection.find({"profile.name": "alpha"})] == [1]

    collection.update_many({"profile.name": "alpha"}, {"$set": {"flag": 1}})
    assert wait_for(lambda: sorted(doc["flag"] for doc in collection.find({})) == [0, 1])

    collection.update_many({"profile.name": "beta"}, {"$set": {"flag": 2}})
    assert wait_for(lambda: sorted(doc["flag"] for doc in collection.find({})) == [1, 2])


def test_heterogeneous_array_insert(started_cluster):
    """Array schema inference must scan the whole array: a heterogeneous array becomes
    `Array(Dynamic)` instead of failing to insert the very document it was inferred from."""
    client = make_client()
    collection = client["db"]["hetero_array"]

    collection.drop()
    collection.insert_many([{"id": 1, "a": [1, "x"]}])

    assert collection.estimated_document_count() == 1


def test_find_skip(started_cluster):
    """`skip` is ordinary driver pagination, so it must offset the result rather than be
    silently ignored and return the first page again."""
    client = make_client()
    collection = client["db"]["skip"]

    collection.drop()
    collection.insert_many([{"id": i} for i in range(1, 11)])

    assert [doc["id"] for doc in collection.find({}).sort("id", 1).skip(7)] == [8, 9, 10]
    assert [doc["id"] for doc in collection.find({}).sort("id", 1).skip(2).limit(3)] == [
        3,
        4,
        5,
    ]
    assert [doc["id"] for doc in collection.find({"id": {"$gt": 5}}).sort("id", -1).skip(1).limit(2)] == [9, 8]


def test_count_with_query(started_cluster):
    """The `count` command carries a `query` filter and the `limit` and `skip` bounds, which
    take the same path as a `find` instead of counting the whole collection."""
    client = make_client()
    db = client["db"]
    collection = db["count_query"]

    collection.drop()
    collection.insert_many([{"id": i, "kind": "even" if i % 2 == 0 else "odd"} for i in range(1, 8)])

    assert db.command({"count": "count_query"})["n"] == 7
    assert db.command({"count": "count_query", "query": {"kind": "odd"}})["n"] == 4
    assert db.command({"count": "count_query", "query": {"id": {"$gt": 5}}})["n"] == 2
    assert db.command({"count": "count_query", "query": {"kind": "odd"}, "limit": 2})["n"] == 2
    assert db.command({"count": "count_query", "query": {"kind": "odd"}, "skip": 3})["n"] == 1


def test_insert_int64(started_cluster):
    """A value outside the 32-bit range is a BSON `int64`, whose column must be a valid
    ClickHouse type rather than the unregistered alias `long`."""
    client = make_client()
    collection = client["db"]["int64"]

    collection.drop()
    collection.insert_many([{"id": 1, "big": 2147483648}])

    assert without_ids(collection.find({})) == [{"id": 1, "big": 2147483648}]
    assert [doc["id"] for doc in collection.find({"big": {"$gt": 2}})] == [1]


def test_insert_datetime(started_cluster):
    """A driver sends a `datetime` as a BSON date, which arrives as the Extended JSON wrapper
    `{"$date": ...}`: it is one value of one field, not a subdocument to descend into."""
    import datetime

    client = make_client()
    collection = client["db"]["dates"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "when": datetime.datetime(2020, 5, 17, 10, 30, 0)},
            {"id": 2, "when": datetime.datetime(2021, 6, 18, 11, 45, 30, 123000)},
        ]
    )

    # The `DateTime64` column comes back as a BSON date, so the round trip returns exactly
    # the inserted values.
    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == [
        {"id": 1, "when": datetime.datetime(2020, 5, 17, 10, 30, 0)},
        {"id": 2, "when": datetime.datetime(2021, 6, 18, 11, 45, 30, 123000)},
    ]

    assert [doc["id"] for doc in collection.find({"when": {"$gt": datetime.datetime(2021, 1, 1)}})] == [2]


def test_insert_unsupported_bson_type(started_cluster):
    """A BSON type with no ClickHouse counterpart is rejected explicitly instead of silently
    becoming bogus `<field>.$<wrapper>` columns."""
    client = make_client()
    collection = client["db"]["unsupported_bson"]

    collection.drop()
    with pytest.raises(pymongo.errors.PyMongoError):
        collection.insert_many([{"id": 1, "raw": bson.Binary(b"\x00\x01")}])

    # The rejected insert must not have created the collection with rewritten field names.
    assert "unsupported_bson" not in client["db"].list_collection_names()


def test_aggregate_match_subdocument(started_cluster):
    """A `$match` uses the query syntax, so a dotted path names a nested field exactly like in the
    filter of a `find` - including when the `$match` comes from the `query` of a `distinct`.

    An embedded document as the value of a field asks for the documents whose field is exactly that
    document, which the nested fields stored as paths or columns cannot answer: it is refused rather
    than answered as the dotted filter, which also matches the document that has an `age`."""
    client = make_client()
    collection = client["db"]["match_subdocument"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "profile": {"name": "alpha"}},
            {"id": 2, "profile": {"name": "beta"}},
            {"id": 3, "profile": {"name": "alpha", "age": 30}},
        ]
    )

    assert [doc["id"] for doc in collection.aggregate([{"$match": {"profile.name": "alpha"}}, {"$sort": {"id": 1}}, {"$project": {"id": 1}}])] == [1, 3]

    assert collection.distinct("id", {"profile.name": "alpha"}) == [1, 3]

    embedded = {"profile": {"name": "alpha"}}
    for request in [
        lambda: list(collection.find(embedded)),
        lambda: list(collection.find({"$or": [{"id": 2}, embedded]})),
        lambda: list(collection.aggregate([{"$match": embedded}])),
        lambda: collection.distinct("id", embedded),
        lambda: collection.delete_many(embedded),
    ]:
        with pytest.raises(pymongo.errors.OperationFailure) as error:
            request()
        assert "embedded document" in str(error.value)

    assert sorted(doc["id"] for doc in collection.find({})) == [1, 2, 3]


def test_readback_preserves_document_shape(started_cluster):
    """What a driver reads back must have the shape and the types of what it inserted: a nested
    document comes back as a nested document rather than literal dotted keys, and a date as a
    BSON date rather than a string - for a `find`, an `aggregate` and a `distinct` alike."""
    import copy
    import datetime

    client = make_client()
    collection = client["db"]["readback_shape"]

    documents = [
        {"id": 1, "profile": {"name": "alpha", "age": 30}, "when": datetime.datetime(2021, 6, 1, 12, 0, 0)},
        {"id": 2, "profile": {"name": "beta", "age": 40}, "when": datetime.datetime(2022, 7, 2, 13, 30, 0)},
    ]

    collection.drop()
    # `insert_many` adds a client-generated `_id` to the documents it is given, which the server
    # does not store, so it must not reach the expected value.
    collection.insert_many(copy.deepcopy(documents))

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == documents

    # An empty projection asks for the whole document.
    found = sorted((doc for doc in collection.find({}, {})), key=lambda x: x["id"])
    assert without_ids(found) == documents

    # A projection of a nested field keeps its document shape.
    assert without_ids(collection.find({"id": 1}, {"profile.name": 1})) == [{"profile": {"name": "alpha"}}]

    # A value a projection or a pipeline computes is returned with the type its JSON carries: the
    # documents a `find` reads as they are stored are the ones that keep their dates. A date there
    # is the ISO 8601 text of the instant, in UTC.
    assert without_ids(collection.aggregate([{"$match": {"id": 2}}, {"$project": {"when": 1}}])) == [
        {"when": "2022-07-02T13:30:00.000000000Z"}
    ]

    assert collection.distinct("when") == [
        "2021-06-01T12:00:00.000000000Z",
        "2022-07-02T13:30:00.000000000Z",
    ]


def test_union_with_nested_match(started_cluster):
    """The `$match` stages inside the pipeline of a `$unionWith` use the same query syntax as the
    outer ones, so their dotted paths name the nested fields the same way."""
    client = make_client()
    collection = client["db"]["union_nested_match"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "profile": {"name": "alpha"}},
            {"id": 2, "profile": {"name": "beta"}},
        ]
    )

    other = client["db"]["union_nested_match_other"]
    other.drop()
    other.insert_many(
        [
            {"id": 3, "profile": {"name": "alpha"}},
            {"id": 4, "profile": {"name": "beta"}},
        ]
    )

    result = collection.aggregate(
        [
            {"$match": {"profile.name": "alpha"}},
            {
                "$unionWith": {
                    "coll": "union_nested_match_other",
                    "pipeline": [{"$match": {"profile.name": "alpha"}}],
                }
            },
            {"$sort": {"id": 1}},
            {"$project": {"id": 1}},
        ]
    )
    assert [doc["id"] for doc in result] == [1, 3]


def test_dollar_field_path_is_an_error(started_cluster):
    """`$` by itself is not a valid field path, so it must be a controlled Mongo error rather
    than an abort on an empty identifier."""
    client = make_client()
    collection = client["db"]["dollar_path"]

    collection.drop()
    collection.insert_many([{"id": 1}, {"id": 2}])

    with pytest.raises(pymongo.errors.PyMongoError):
        list(collection.aggregate([{"$group": {"_id": "$", "c": {"$sum": 1}}}]))

    with pytest.raises(pymongo.errors.PyMongoError):
        list(collection.aggregate([{"$unwind": "$"}]))

    # The server is still healthy after the rejected pipelines.
    assert sorted(doc["id"] for doc in collection.find({})) == [1, 2]


def test_insert_decimal_round_trip(started_cluster):
    """A BSON decimal128 arrives as `{"$numberDecimal": ...}` and becomes a `Decimal128`
    column of the scale of the value, and the reply encodes the column back as a BSON
    decimal128 - not as a double, which could not hold all of its digits."""
    from bson.decimal128 import Decimal128

    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["decimals"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.decimals (id Int64, price Decimal128(10)) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [
            {"id": 1, "price": Decimal128("12345678901234567890.1234567890")},
            {"id": 2, "price": Decimal128("-0.0000000001")},
        ]
    )

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert [type(doc["price"]) for doc in found] == [Decimal128, Decimal128]
    assert without_ids(found) == [
        {"id": 1, "price": Decimal128("12345678901234567890.1234567890")},
        {"id": 2, "price": Decimal128("-0.0000000001")},
    ]

    distinct = collection.distinct("price")
    assert all(type(value) is Decimal128 for value in distinct)
    assert sorted(distinct, key=lambda value: value.to_decimal()) == [
        Decimal128("-0.0000000001"),
        Decimal128("12345678901234567890.1234567890"),
    ]


def test_insert_arrays_of_bson_scalars(started_cluster):
    """An array of BSON-only scalars - dates, ObjectIds, decimals - is inserted through the same
    wrapper conversion as a scalar field, and an array of subdocuments may contain them too."""
    import datetime

    from bson.decimal128 import Decimal128
    from bson.objectid import ObjectId

    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["wrapper_arrays"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.wrapper_arrays (id Int64, dates Array(DateTime64(3, 'UTC')), "
        "ids Array(String), prices Array(Decimal128(10))) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    oid = ObjectId("64c1f00000000000000000aa")
    collection.insert_many(
        [
            {
                "id": 1,
                "dates": [datetime.datetime(2020, 5, 17, 10, 30, 0), datetime.datetime(2021, 6, 18, 11, 45, 30)],
                "ids": [oid],
                "prices": [Decimal128("1.5000000000"), Decimal128("-2.2500000000")],
            }
        ]
    )

    found = list(collection.find({}, {"_id": 0}))
    assert found == [
        {
            "id": 1,
            "dates": [datetime.datetime(2020, 5, 17, 10, 30, 0), datetime.datetime(2021, 6, 18, 11, 45, 30)],
            "ids": [str(oid)],
            "prices": [Decimal128("1.5000000000"), Decimal128("-2.2500000000")],
        }
    ]

    # A subdocument inside an array keeps its shape; the wrapper inside it becomes the value it
    # wraps, kept structurally by the `JSON` column the array of subdocuments lands in.
    events = client["db"]["wrapper_array_subdocs"]
    events.drop()
    events.insert_many([{"id": 1, "events": [{"name": "start", "at": datetime.datetime(2020, 1, 1, 0, 0, 0)}]}])
    found = list(events.find({}, {"_id": 0}))
    assert found[0]["id"] == 1
    assert found[0]["events"][0]["name"] == "start"
    # The date inside the subdocument of the array reads back as the BSON date it was written as.
    assert found[0]["events"][0]["at"] == datetime.datetime(2020, 1, 1, 0, 0, 0)


def test_find_projection_excludes_id(started_cluster):
    """`{"name": 1, "_id": 0}` is the usual way to ask for "only these fields", so an inclusion
    projection accepts an exclusion of `_id` - and only of `_id`."""
    client = make_client()
    collection = client["db"]["projection_id"]

    collection.drop()
    collection.insert_many([{"id": 1, "name": "alpha", "age": 30}, {"id": 2, "name": "beta", "age": 40}])

    found = sorted((doc for doc in collection.find({}, {"name": 1, "_id": 0})), key=lambda x: x["name"])
    assert found == [{"name": "alpha"}, {"name": "beta"}]

    with pytest.raises(pymongo.errors.PyMongoError):
        list(collection.find({}, {"name": 1, "age": 0}))


def test_insert_explicit_null(started_cluster):
    """An explicit `null` is a real Mongo value, not an omitted field: over a table created in
    ClickHouse, whose column holds it, it survives the round trip rather than being erased.

    A collection of documents keeps the documents in a `JSON` column, which has no path that holds
    nothing but a `null`, so there the field is read back as one the document does not have - the
    documented limitation this also pins."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["nulls"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.nulls (id Int64, note Dynamic) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "note": None}, {"id": 2, "note": "set"}])

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert without_ids(found) == [{"id": 1, "note": None}, {"id": 2, "note": "set"}]

    only_null = client["db"]["only_null"]
    only_null.drop()
    only_null.insert_many([{"id": 1, "note": None}])
    assert without_ids(only_null.find({})) == [{"id": 1}]


def test_find_limit_zero_means_no_limit(started_cluster):
    """`limit: 0` means no limit in MongoDB, so it must return every matching document
    rather than an empty cursor. A negative limit reads as its absolute value."""
    client = make_client()
    collection = client["db"]["limit_zero"]

    collection.drop()
    collection.insert_many([{"id": i} for i in range(1, 6)])

    assert [doc["id"] for doc in collection.find({}).sort("id", 1).limit(0)] == [1, 2, 3, 4, 5]
    assert [doc["id"] for doc in collection.find({"id": {"$gt": 2}}).sort("id", 1).limit(0)] == [3, 4, 5]
    assert [doc["id"] for doc in collection.find({}).sort("id", 1).limit(-2)] == [1, 2]


def test_current_date_forms(started_cluster):
    """`$currentDate` accepts `true` and `{"$type": "date"}`. `{"$type": "timestamp"}` asks for
    the BSON timestamp, which does not exist here, and `false` is an error in MongoDB as well -
    neither may mutate the row."""
    import datetime

    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["current_date"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.current_date (id Int64, seen DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many([{"id": 1, "seen": datetime.datetime(2000, 1, 1)}])

    def seen(): return collection.find({})[0]["seen"]

    collection.update_many({"id": 1}, {"$currentDate": {"seen": True}})
    assert wait_for(lambda: seen() > datetime.datetime(2020, 1, 1))

    collection.update_many({"id": 1}, {"$set": {"seen": datetime.datetime(2000, 1, 1)}})
    wait_for(lambda: seen() == datetime.datetime(2000, 1, 1))
    collection.update_many({"id": 1}, {"$currentDate": {"seen": {"$type": "date"}}})
    assert wait_for(lambda: seen() > datetime.datetime(2020, 1, 1))

    collection.update_many({"id": 1}, {"$set": {"seen": datetime.datetime(2000, 1, 1)}})
    wait_for(lambda: seen() == datetime.datetime(2000, 1, 1))
    with pytest.raises(pymongo.errors.PyMongoError):
        collection.update_many({"id": 1}, {"$currentDate": {"seen": False}})
    with pytest.raises(pymongo.errors.PyMongoError):
        collection.update_many({"id": 1}, {"$currentDate": {"seen": {"$type": "timestamp"}}})
    # The rejected forms did not mutate the row.
    time.sleep(2)
    assert seen() == datetime.datetime(2000, 1, 1)


def test_oversized_result_is_an_error(started_cluster):
    """The reply to a `find` is a single BSON document and the cursor id is always 0, so a
    result that does not fit into the advertised `maxBsonObjectSize` must be a controlled
    error rather than an oversized reply the driver would refuse to read."""
    client = make_client()
    collection = client["db"]["oversized"]

    collection.drop()
    # Five documents of ~4 MiB each: each fits comfortably, together they exceed the 16 MiB
    # `maxBsonObjectSize` a single reply may hold.
    for i in range(5):
        collection.insert_many([{"id": i, "payload": "x" * (4 * 1024 * 1024)}])

    with pytest.raises(pymongo.errors.PyMongoError):
        list(collection.find({}))

    # A bounded ask still works.
    assert [doc["id"] for doc in collection.find({}, {"id": 1}).sort("id", 1)] == [0, 1, 2, 3, 4]
    assert len(list(collection.find({}).limit(2))) == 2


def test_oversized_reply_of_many_small_rows_is_an_error(started_cluster):
    """The size bound of a reply must hold for the document sent on the wire, not only for the
    sum of the embedded row documents: every row also costs an element header in the
    `firstBatch` array, and with many small rows those headers alone add megabytes."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.small_rows (a Int32) ENGINE = MergeTree ORDER BY a",
        password="123",
    )
    # 1.2 million rows of `{"a": <int32>}` embed as ~14.4 MB of row documents - under the
    # 16 MiB `maxBsonObjectSize` - but the array headers add ~10 MB more on the wire.
    node.query(
        "INSERT INTO db.small_rows SELECT number FROM numbers(1200000)", password="123"
    )

    client = make_client()
    collection = client["db"]["small_rows"]

    with pytest.raises(pymongo.errors.PyMongoError):
        list(collection.find({}))

    # A bounded ask still works.
    assert [doc["a"] for doc in collection.find({}).sort("a", 1).limit(3)] == [0, 1, 2]

    node.query("DROP TABLE db.small_rows", password="123")


def test_oversized_distinct_is_an_error(started_cluster):
    """The reply to `distinct` holds all the values in one document, so it has the same size
    bound as the reply to `find`."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.distinct_oversized (id Int32, s String) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    # 20 distinct strings of 1 MB each: any one value fits, together they exceed the 16 MiB
    # `maxBsonObjectSize` a single reply may hold.
    node.query(
        "INSERT INTO db.distinct_oversized SELECT number, repeat(char(65 + number), 1000000) FROM numbers(20)",
        password="123",
    )

    client = make_client()
    collection = client["db"]["distinct_oversized"]

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.distinct("s")

    # A bounded ask still works.
    assert collection.distinct("s", {"id": {"$lt": 2}}) == ["A" * 1000000, "B" * 1000000]

    node.query("DROP TABLE db.distinct_oversized", password="123")


def test_float_denormals_round_trip(started_cluster):
    """BSON doubles can hold `NaN` and the infinities, so a `Float32` / `Float64` column that
    contains them reads back as those values rather than as BSON `null`."""
    import math

    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.denormals (id Int32, f32 Float32, f64 Float64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "INSERT INTO db.denormals VALUES (1, nan, nan), (2, inf, inf), (3, -inf, -inf), (4, 1.5, 2.5)",
        password="123",
    )

    client = make_client()
    collection = client["db"]["denormals"]

    found = sorted((doc for doc in collection.find({})), key=lambda x: x["id"])
    assert len(found) == 4
    assert math.isnan(found[0]["f32"]) and math.isnan(found[0]["f64"])
    assert found[1]["f32"] == math.inf and found[1]["f64"] == math.inf
    assert found[2]["f32"] == -math.inf and found[2]["f64"] == -math.inf
    assert found[3]["f32"] == 1.5 and found[3]["f64"] == 2.5

    node.query("DROP TABLE db.denormals", password="123")


def test_insert_decimal_scale_is_preserved(started_cluster):
    """A `$numberDecimal` is stored with every digit it has: `0.00000000001` has eleven fractional
    digits, and a value far from the scales a fixed column would offer keeps them all.

    A collection of documents has no decimal among the types the `JSON` type infers, so the digits
    read back as the text of the number rather than as a `decimal128` - the documented limitation
    this also pins. What matters is that they are all still there."""
    from decimal import Decimal

    from bson.decimal128 import Decimal128

    client = make_client()

    eleven = client["db"]["decimal_scale_eleven"]
    eleven.drop()
    eleven.insert_one({"id": 1, "d": Decimal128("0.00000000001")})
    found = list(eleven.find({}))
    assert len(found) == 1 and Decimal(found[0]["d"]) == Decimal("0.00000000001")

    twenty = client["db"]["decimal_scale_twenty"]
    twenty.drop()
    twenty.insert_one({"id": 1, "d": Decimal128("1E-20")})
    found = list(twenty.find({}))
    assert len(found) == 1 and Decimal(found[0]["d"]) == Decimal("1E-20")

    arrays = client["db"]["decimal_scale_arrays"]
    arrays.drop()
    arrays.insert_one({"id": 1, "prices": [Decimal128("1.5"), Decimal128("1.25")]})
    found = list(arrays.find({}))
    assert len(found) == 1
    assert [Decimal(value) for value in found[0]["prices"]] == [Decimal("1.5"), Decimal("1.25")]


def test_insert_decimal_that_fits_no_decimal128_is_an_error(started_cluster):
    """Mongo's decimal128 is a floating point type with an exponent of its own, so some of its
    values fit no ClickHouse `Decimal128` of any scale. Such a value is rejected with an error
    rather than silently rounded."""
    from bson.decimal128 import Decimal128

    client = make_client()
    collection = client["db"]["decimal_rejects"]
    collection.drop()

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.insert_one({"id": 1, "d": Decimal128("1E+40")})
    with pytest.raises(pymongo.errors.PyMongoError):
        collection.insert_one({"id": 2, "d": Decimal128("NaN")})


def test_in_on_array_field_tests_the_elements(started_cluster):
    """Mongo applies `$in` to an array field by asking whether any element of it is among the
    candidates, and `$nin` is its negation. `$size` matches arrays only: a string of the right
    length is not a match.

    The elements of an array are compared, which a collection of documents cannot express - see
    `test_element_wise_match_over_a_document_collection_compares_the_value` - so the table is one
    created in ClickHouse."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["tagged"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.tagged (id Int64, name String, tags Array(String)) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [
            {"id": 1, "name": "alpha", "tags": ["red", "blue"]},
            {"id": 2, "name": "beta", "tags": ["green"]},
        ]
    )

    assert [doc["id"] for doc in collection.find({"tags": {"$in": ["red"]}})] == [1]
    assert [doc["id"] for doc in collection.find({"tags": {"$nin": ["red"]}})] == [2]
    assert [doc["id"] for doc in collection.find({"name": {"$in": ["alpha"]}})] == [1]
    assert [doc["id"] for doc in collection.find({"tags": {"$size": 2}})] == [1]
    assert [doc["id"] for doc in collection.find({"name": {"$size": 5}})] == []


def test_scalar_equality_matches_array_elements(started_cluster):
    """Mongo's scalar equality is also its canonical array membership form: `{tags: "red"}`
    and `{tags: {"$eq": "red"}}` must match a document whose `tags` array holds the value,
    and `$ne` is the negation. The table is one created in ClickHouse, whose column is an array -
    see `test_element_wise_match_over_a_document_collection_compares_the_value`."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["equality_on_arrays"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.equality_on_arrays (id Int64, name String, tags Array(String)) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [
            {"id": 1, "name": "alpha", "tags": ["red", "blue"]},
            {"id": 2, "name": "beta", "tags": ["green"]},
        ]
    )

    assert [doc["id"] for doc in collection.find({"tags": "red"})] == [1]
    assert [doc["id"] for doc in collection.find({"tags": {"$eq": "green"}})] == [2]
    assert [doc["id"] for doc in collection.find({"tags": {"$ne": "red"}})] == [2]
    # A scalar field keeps plain equality semantics through the same lowering.
    assert [doc["id"] for doc in collection.find({"name": "beta"})] == [2]
    assert [doc["id"] for doc in collection.find({"name": {"$ne": "beta"}})] == [1]


def test_connection_status_reports_the_authenticated_user(started_cluster):
    """`connectionStatus` must report the principal `saslStart` authenticated and its roles,
    not an anonymous connection: shells and tools use it to verify the login state."""
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS mongo_status_user", password="123")
    node.query("DROP ROLE IF EXISTS mongo_status_role", password="123")
    node.query("CREATE ROLE mongo_status_role", password="123")
    node.query(
        "CREATE USER mongo_status_user IDENTIFIED WITH plaintext_password BY 'mongo_pass'",
        password="123",
    )
    node.query("GRANT CURRENT GRANTS ON *.* TO mongo_status_user", password="123")
    node.query("GRANT mongo_status_role TO mongo_status_user", password="123")

    client = make_client(user="mongo_status_user", password="mongo_pass", database="admin")
    status = client["admin"].command("connectionStatus")
    assert status["ok"] == 1.0
    assert status["authInfo"]["authenticatedUsers"] == [
        {"user": "mongo_status_user", "db": "admin"}
    ]
    assert status["authInfo"]["authenticatedUserRoles"] == [
        {"role": "mongo_status_role", "db": "admin"}
    ]

    node.query("DROP USER mongo_status_user", password="123")
    node.query("DROP ROLE mongo_status_role", password="123")


def test_empty_user_name_is_the_default_session_user(started_cluster):
    """A `PLAIN` payload with an empty user name authenticates as the default session user: the
    `default_session_user` server setting on `mongo_port`, and the override of the `protocols`
    endpoint on the endpoint that sets one."""
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS mongo_anonymous_user", password="123")
    node.query("CREATE USER mongo_anonymous_user IDENTIFIED WITH no_password", password="123")

    def authenticated_users(port, password):
        with connect_raw(port) as sock:
            sock.sendall(
                encode_op_msg(
                    {
                        "saslStart": 1,
                        "mechanism": "PLAIN",
                        "payload": bson.Binary(b"\x00\x00" + password),
                        "$db": "admin",
                    },
                    request_id=1,
                )
            )
            reply = read_op_msg(sock)
            assert reply["ok"] == 1.0, reply
            sock.sendall(
                encode_op_msg({"connectionStatus": 1, "$db": "admin"}, request_id=2)
            )
            return [
                user["user"]
                for user in read_op_msg(sock)["authInfo"]["authenticatedUsers"]
            ]

    assert authenticated_users(server_port, b"123") == ["default"]
    assert authenticated_users(27018, b"") == ["mongo_anonymous_user"]

    node.query("DROP USER mongo_anonymous_user", password="123")


def test_create_of_an_existing_collection_is_an_error(started_cluster):
    """Mongo's `createCollection` is not idempotent: creating a namespace that already exists
    raises `NamespaceExists` (code 48), which callers rely on to detect that somebody else
    created the collection first."""
    client = make_client()
    database = client["db"]

    database["created_twice"].drop()
    database.command("create", "created_twice")

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        database.command("create", "created_twice")
    assert error.value.code == 48
    assert "already exists" in str(error.value)

    database["created_twice"].drop()


def test_a_collection_created_after_the_probe_of_create_is_an_error(started_cluster):
    """`create` probes for the collection first; another session creating it between the probe and
    the `CREATE TABLE` must still answer `NamespaceExists` (code 48) rather than a generic failure.
    The failpoint holds the command after its probe while the table is created meanwhile."""
    node = cluster.instances["node"]
    database = make_client()["db"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.created_after_probe", password="123")

    outcome = {}

    def run():
        try:
            outcome["result"] = database.command("create", "created_after_probe")
        except Exception as e:  # pylint: disable=broad-except
            outcome["error"] = e

    node.query("SYSTEM ENABLE FAILPOINT mongo_pause_after_namespace_probe", password="123")
    try:
        thread = threading.Thread(target=run)
        thread.start()
        # The command is held after its probe, which found no collection.
        node.query("SYSTEM WAIT FAILPOINT mongo_pause_after_namespace_probe PAUSE", password="123")
        node.query(
            "CREATE TABLE db.created_after_probe (id Int64) ENGINE = MergeTree ORDER BY id",
            password="123",
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT mongo_pause_after_namespace_probe", password="123")
    thread.join(timeout=60)
    assert not thread.is_alive()

    assert "result" not in outcome, outcome
    assert isinstance(outcome["error"], pymongo.errors.OperationFailure)
    assert outcome["error"].code == 48
    assert "already exists" in str(outcome["error"])

    node.query("DROP TABLE db.created_after_probe", password="123")


def test_missing_collection_reads_as_empty(started_cluster):
    """Mongo treats a collection that does not exist as empty on the read commands: `find`
    returns an empty cursor, `count` returns 0 and `distinct` returns no values, rather than
    a missing-table error. A malformed query is still an error."""
    client = make_client()
    database = client["db"]
    collection = database["never_created"]
    collection.drop()

    assert list(collection.find({})) == []
    assert collection.find_one({"id": 1}) is None
    assert database.command("count", "never_created")["n"] == 0
    assert collection.distinct("id") == []
    with pytest.raises(pymongo.errors.OperationFailure):
        collection.find_one({"id": {"$typo": 1}})


def test_distinct_on_an_array_field_returns_the_elements(started_cluster):
    """Mongo's `distinct` on an array field is element-wise: a document whose `tags` holds
    `["red", "blue"]` contributes the elements, not the array, and elements shared between
    documents are returned once. The values come back in ascending order. The table is one created
    in ClickHouse, whose column is an array."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["distinct_on_arrays"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.distinct_on_arrays (id Int64, name String, tags Array(String)) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [
            {"id": 1, "name": "alpha", "tags": ["red", "blue"]},
            {"id": 2, "name": "beta", "tags": ["green", "red"]},
        ]
    )

    assert collection.distinct("tags") == ["blue", "green", "red"]
    assert collection.distinct("tags", {"id": 2}) == ["green", "red"]
    # A scalar field keeps its per-document values through the same normalization.
    assert collection.distinct("name") == ["alpha", "beta"]


def test_mutations_on_a_missing_collection_are_noops(started_cluster):
    """Mongo treats a mutation of a namespace that does not exist the same way as a read of it:
    nothing matches, so `update_many` and `delete_many` report zero affected documents instead
    of a missing-table error. A malformed statement is still an error."""
    client = make_client()
    collection = client["db"]["never_created_mutations"]
    collection.drop()

    result = collection.update_many({"x": 1}, {"$set": {"y": 1}})
    assert result.matched_count == 0
    assert result.modified_count == 0

    assert collection.delete_many({"x": 1}).deleted_count == 0

    with pytest.raises(pymongo.errors.OperationFailure):
        collection.update_many({"x": 1}, {"$typo": {"y": 1}})
    with pytest.raises(pymongo.errors.OperationFailure):
        collection.delete_many({"x": {"$typo": 1}})


def test_oversized_incoming_document_is_an_error(started_cluster):
    """`maxBsonObjectSize` of the handshake promises the client that a document of more than
    16 MiB is refused. A message may hold several documents and may be much larger than one of
    them, so the limit of a message does not enforce it: the document itself is checked."""
    # The document is hand built rather than encoded by the driver, which refuses to send one
    # this large in the first place: an int32 length, one string element, the terminator.
    padding = 17 * 1024 * 1024
    element = (
        b"\x02" + b"pad\x00" + struct.pack("<i", padding + 1) + b"a" * padding + b"\x00"
    )
    document = struct.pack("<i", 4 + len(element) + 1) + element + b"\x00"
    payload = struct.pack("<I", 0) + b"\x00" + document

    sock = connect_raw()
    try:
        sock.sendall(struct.pack("<iiii", 16 + len(payload), 1, 0, OP_MSG) + payload)
        # Either an error document or a closed connection is fine; accepting it is not.
        reply = sock.recv(4096)
        if reply:
            assert b"larger than the maximum" in reply
    finally:
        sock.close()

    # The server is still healthy and answers on a new connection.
    assert cluster.instances["node"].query("SELECT 1", password="123").strip() == "1"


def test_large_uint64_round_trips_as_a_decimal(started_cluster):
    """BSON has no unsigned 64-bit integer, so a `UInt64` above the signed maximum cannot come
    back as an `int64`. A `double` would lose its low digits, so it comes back as a decimal128,
    which holds every `UInt64` exactly; the smaller values stay `int64`."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.uint64_values", password="123")
    node.query(
        "CREATE TABLE db.uint64_values (id UInt8, big UInt64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "INSERT INTO db.uint64_values VALUES (1, 42), (2, 18446744073709551615)",
        password="123",
    )

    client = make_client()
    collection = client["db"]["uint64_values"]

    documents = sorted(collection.find({}), key=lambda document: document["id"])
    assert documents[0]["big"] == 42
    assert isinstance(documents[0]["big"], int)
    assert documents[1]["big"] == bson.Decimal128("18446744073709551615")

    node.query("DROP TABLE db.uint64_values", password="123")


def test_wide_integers_keep_their_digits(started_cluster):
    """An integer wider than 64 bits is written by the output as a bare JSON number, which a double
    would round. It comes back as a decimal128 when that holds it exactly, and as the string of its
    digits otherwise; a large float in the same row is still a double, also in a `Dynamic` column."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.wide_integers", password="123")
    node.query(
        "CREATE TABLE db.wide_integers (id Int64, a Int128, b UInt128, c Int256, d UInt256, e Array(Int128), f Float64, "
        "g Dynamic, t Tuple(w Int128, d Dynamic)) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "INSERT INTO db.wide_integers VALUES (1, 18446744073709551617, 340282366920938463463374607431768211455, "
        "-18446744073709551617, 12, [18446744073709551617, 3], 1e20, 1e20::Float64, (toInt128('18446744073709551617'), 1e20::Float64))",
        password="123",
    )

    collection = make_client()["db"]["wide_integers"]
    document = collection.find_one({}, {"_id": 0})
    assert document["a"] == bson.Decimal128("18446744073709551617")
    assert document["b"] == "340282366920938463463374607431768211455"
    assert document["c"] == bson.Decimal128("-18446744073709551617")
    assert document["d"] == 12
    assert document["e"] == [bson.Decimal128("18446744073709551617"), 3]
    assert document["f"] == 1e20 and isinstance(document["f"], float)
    # A value of a column without a type of its own is not a wide integer because another column is.
    assert document["g"] == 1e20 and isinstance(document["g"], float)
    # The same inside a subdocument that holds a wide integer next to it.
    assert document["t"]["w"] == bson.Decimal128("18446744073709551617")
    assert document["t"]["d"] == 1e20 and isinstance(document["t"]["d"], float)
    assert collection.distinct("a") == [bson.Decimal128("18446744073709551617")]

    node.query("DROP TABLE db.wide_integers", password="123")


def test_written_and_read_values_are_kept(started_cluster):
    """A write keeps every field it is acknowledged for, and a read returns the instants it stores.

    An empty subdocument has no column to be written into, and a member of a nested object that
    its named tuple has no element for is not dropped. Two instants that the clocks set back read
    as the same local time are told apart. A union whose subdocuments name their fields in another
    order is refused rather than returned as arrays. A message that asks for no reply is refused
    by closing the connection, because every command here is answered."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    tables = ["kept_values", "kept_tuples", "kept_dates", "union_a", "union_b"]
    for table in tables:
        node.query(f"DROP TABLE IF EXISTS db.{table}", password="123")
    node.query("CREATE TABLE db.kept_values (id Int64) ENGINE = MergeTree ORDER BY id", password="123")
    node.query(
        "CREATE TABLE db.kept_tuples (id Int64, a Array(Tuple(known Int64))) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "CREATE TABLE db.kept_dates (id Int64, d DateTime('America/New_York')) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "CREATE TABLE db.union_a (profile Tuple(name String, city String)) ENGINE = MergeTree ORDER BY tuple()",
        password="123",
    )
    node.query(
        "CREATE TABLE db.union_b (profile Tuple(city String, name String)) ENGINE = MergeTree ORDER BY tuple()",
        password="123",
    )
    database = make_client()["db"]

    with pytest.raises(pymongo.errors.OperationFailure, match="empty document"):
        database["kept_values"].insert_one({"id": 1, "extra": {}})
    with pytest.raises(pymongo.errors.OperationFailure):
        database["kept_tuples"].insert_one({"id": 1, "a": [{"known": 1, "extra": 2}]})
    assert database["kept_values"].count_documents({}) == 0
    assert database["kept_tuples"].count_documents({}) == 0

    first = datetime.datetime(2026, 11, 1, 5, 30)
    second = datetime.datetime(2026, 11, 1, 6, 30)
    node.query(
        "INSERT INTO db.kept_dates VALUES (1, toDateTime('2026-11-01 05:30:00', 'UTC')), "
        "(2, toDateTime('2026-11-01 06:30:00', 'UTC'))",
        password="123",
    )
    dates = [document["d"] for document in database["kept_dates"].find({}, {"_id": 0}).sort("id", 1)]
    assert dates == [first, second]

    with pytest.raises(pymongo.errors.OperationFailure, match="same fields"):
        list(database["union_a"].aggregate([{"$unionWith": "union_b"}]))

    sock = connect_raw()
    try:
        message = bytearray(encode_op_msg({"ping": 1, "$db": "admin"}))
        message[16] |= 0x02  # `moreToCome`
        sock.sendall(bytes(message))
        assert sock.recv(16) == b""
    finally:
        sock.close()

    for table in tables:
        node.query(f"DROP TABLE db.{table}", password="123")


def test_update_operator_values_are_data(started_cluster):
    """An update statement carries data, not an aggregation pipeline: a string that starts with
    a dollar sign is stored as it is written rather than read as a field path, and a dotted name
    sets one field of a subdocument while assigning a whole subdocument, which would have to drop
    the fields it leaves out, is refused. An update writes columns, so the table is one created in
    ClickHouse - `test_increment_update` covers what a collection of documents answers."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["update_values"]

    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.update_values (id Int64, name String, other String, `profile.name` String, `profile.age` Int64) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_many(
        [{"id": 1, "name": "alpha", "other": "beta", "profile": {"name": "x", "age": 30}}]
    )

    collection.update_many({"id": 1}, {"$set": {"name": "$other"}})
    assert wait_for(lambda: collection.find_one({"id": 1})["name"] == "$other")

    collection.update_many({"id": 1}, {"$set": {"profile.name": "y"}})
    assert wait_for(
        lambda: collection.find_one({"id": 1})["profile"] == {"name": "y", "age": 30}
    )

    # Mongo replaces the whole subdocument here, dropping `age`, which only assigning `name`
    # would keep.
    with pytest.raises(pymongo.errors.OperationFailure, match="dotted names"):
        collection.update_many({"id": 1}, {"$set": {"profile": {"name": "beta"}}})
    assert collection.find_one({"id": 1})["profile"] == {"name": "y", "age": 30}


def test_aggregation_regex_options_are_applied(started_cluster):
    """`$regexMatch` and `$regexFind` take the options of the match as a sibling field of the
    pattern, so a case insensitive match must not be lowered as a case sensitive one."""
    client = make_client()
    collection = client["db"]["regex_options"]

    collection.drop()
    collection.insert_many([{"id": 1, "name": "Abc"}, {"id": 2, "name": "abc"}])

    pipeline = [
        {
            "$project": {
                "id": 1,
                "matched": {
                    "$regexMatch": {"input": "$name", "regex": "^a", "options": "i"}
                },
            }
        },
        {"$sort": {"id": 1}},
    ]
    assert [document["matched"] for document in collection.aggregate(pipeline)] == [
        True,
        True,
    ]


def test_aggregate_of_a_missing_collection_is_empty(started_cluster):
    """`aggregate` honors the same missing-namespace contract as the other read commands: a
    collection that does not exist is read as empty rather than as a missing-table error. A
    malformed pipeline is still an error, and a pipeline that unions another collection cannot
    be answered without the aggregated one, so it is rejected explicitly."""
    client = make_client()
    collection = client["db"]["never_created_aggregate"]
    collection.drop()

    assert list(collection.aggregate([])) == []
    assert list(collection.aggregate([{"$match": {"id": 1}}, {"$sort": {"id": 1}}])) == []

    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$typo": {}}]))

    other = client["db"]["never_created_aggregate_other"]
    other.drop()
    other.insert_many([{"id": 1}])
    with pytest.raises(pymongo.errors.OperationFailure) as error:
        list(collection.aggregate([{"$unionWith": {"coll": "never_created_aggregate_other"}}]))
    assert "does not exist" in str(error.value)

    other.drop()


def test_dialect_writes_the_embedded_documents_the_wire_path_creates(started_cluster):
    """An array of embedded documents is inferred as `Array(JSON)` by the wire insert path, and
    the same shape must be writable through `dialect = 'mongo'`: the elements of the array and
    the document `$push` appends become `JSON` values.

    The dialect addresses the columns of a table, so the collection is one created in ClickHouse -
    `test_dialect_over_a_document_collection_is_an_error` covers what it answers over a collection
    of documents."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["dialect_embedded_documents"]
    collection.drop()

    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.dialect_embedded_documents (id Int64, events Array(JSON)) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    collection.insert_one({"id": 1, "events": [{"name": "start"}]})

    dialect_settings = {"dialect": "mongo", "enable_mongo_dialect": 1}
    node.query(
        'db.dialect_embedded_documents.insertOne({"id": 2, "events": [{"name": "second"}]})',
        password="123",
        database="db",
        settings=dialect_settings,
    )
    node.query(
        'db.dialect_embedded_documents.updateMany({"id": 1}, {"$push": {"events": {"name": "stop"}}})',
        password="123",
        database="db",
        settings=dict(dialect_settings, mutations_sync=1),
    )

    documents = {document["id"]: document["events"] for document in collection.find({})}
    assert documents == {
        1: [{"name": "start"}, {"name": "stop"}],
        2: [{"name": "second"}],
    }

    collection.drop()


def test_create_index_rejects_unsupported_semantics(started_cluster):
    """`createIndexes` implements one thing: a single-field `bloom_filter` data skipping index.
    An index whose semantics the server cannot honor - `unique`, a compound key, a TTL, a
    special index type - must be an error rather than an acknowledged no-op, or duplicate
    writes would start succeeding after a migration that asked for a unique index.

    An index is created on a column, and a field of a collection of documents is a path rather than
    one, so the table is one created in ClickHouse."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["index_options"]
    collection.drop()
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.index_options (email String, a Int64, b Int64) ENGINE = MergeTree ORDER BY email",
        password="123",
    )
    collection.insert_one({"email": "a@b.c", "a": 1, "b": 2})

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index("email", unique=True)
    assert "unique" in str(error.value)

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index([("a", 1), ("b", 1)])
    assert "Compound indexes" in str(error.value)

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index([("email", "text")])
    assert "must be 1 or -1" in str(error.value)

    with pytest.raises(pymongo.errors.OperationFailure):
        collection.create_index("email", expireAfterSeconds=3600)

    collection.create_index([("email", -1)])

    collection.drop()


def test_find_sort_rejects_invalid_directions(started_cluster):
    """The direction of a `find` sort must be 1 or -1, as in MongoDB: `0`, another integer, a
    fraction or a string orders nothing and must be a controlled error rather than a silently
    accepted or an unvalidated value."""
    client = make_client()
    database = client["db"]
    collection = database["sort_directions"]
    collection.drop()
    collection.insert_many([{"id": 2}, {"id": 1}])

    for direction in (0, 5, 1.5, "asc"):
        with pytest.raises(pymongo.errors.OperationFailure) as error:
            database.command({"find": "sort_directions", "sort": {"id": direction}})
        assert "must be 1 or -1" in str(error.value)

    ids = [document["id"] for document in collection.find({}).sort("id", -1)]
    assert ids == [2, 1]

    collection.drop()


def test_find_and_count_bounds_must_be_whole_numbers(started_cluster):
    """The `limit` and the `skip` of a wire `find` or `count` must be whole numbers: a BSON
    double such as 1.5 used to be silently truncated to a bound the client never asked for.
    An integral double stays accepted, because the shell sends every number as a double."""
    client = make_client()
    database = client["db"]
    collection = database["whole_bounds"]
    collection.drop()
    collection.insert_many([{"id": i} for i in range(1, 6)])

    for command in (
        {"find": "whole_bounds", "limit": 1.5},
        {"find": "whole_bounds", "skip": 2.5},
        {"count": "whole_bounds", "limit": 1.5},
        {"count": "whole_bounds", "skip": 2.5},
        {"find": "whole_bounds", "limit": "3"},
        {"count": "whole_bounds", "skip": True},
    ):
        with pytest.raises(pymongo.errors.OperationFailure) as error:
            database.command(command)
        assert "must be a whole number" in str(error.value) or "must be a number" in str(error.value)

    assert database.command({"count": "whole_bounds", "limit": 2.0})["n"] == 2
    reply = database.command({"find": "whole_bounds", "limit": 2.0, "skip": 1.0, "sort": {"id": 1}})
    assert [document["id"] for document in reply["cursor"]["firstBatch"]] == [2, 3]

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        database.command({"find": "whole_bounds", "skip": -1})
    assert "must not be negative" in str(error.value)

    collection.drop()


def test_distinct_rejects_a_malformed_query(started_cluster):
    """The `query` of a `distinct` is a filter, so a value that is not a document is a malformed
    request, the way it is for a `find` and a `count`. Reading it as no filter at all would answer
    with the distinct values of the whole collection - a wider result than the one asked for."""
    client = make_client()
    database = client["db"]
    collection = database["distinct_query"]
    collection.drop()
    collection.insert_many([{"k": "a", "v": 1}, {"k": "b", "v": 2}])

    for query in (42, "a", [{"k": "a"}], True):
        with pytest.raises(pymongo.errors.OperationFailure) as error:
            database.command({"distinct": "distinct_query", "key": "k", "query": query})
        assert "must be a document" in str(error.value)

    # An absent and an empty `query` both mean the whole collection.
    assert sorted(database.command({"distinct": "distinct_query", "key": "k"})["values"]) == ["a", "b"]
    assert sorted(database.command({"distinct": "distinct_query", "key": "k", "query": {}})["values"]) == ["a", "b"]
    assert database.command({"distinct": "distinct_query", "key": "k", "query": {"v": 2}})["values"] == ["b"]

    collection.drop()


def test_handshake_local_time_is_a_date(started_cluster):
    """`localTime` of `isMaster`/`hello` is the time of the server, which is a BSON date: an
    integer of the same milliseconds is a different wire type, and a driver or a tool that reads
    the field expects to get a date out of it."""
    client = make_client()
    database = client["db"]

    for command in ("isMaster", "hello"):
        reply = database.command(command)
        local_time = reply["localTime"]
        assert isinstance(local_time, datetime.datetime), f"{command} returned {type(local_time)}"
        # A BSON date carries no zone, and the driver decodes it as a naive UTC value by default.
        if local_time.tzinfo is None:
            local_time = local_time.replace(tzinfo=datetime.timezone.utc)
        # The clocks of the server and of the test runner are the same clock here.
        assert abs((datetime.datetime.now(datetime.timezone.utc) - local_time).total_seconds()) < 600


def test_create_index_needs_the_field_to_be_a_column(started_cluster):
    """An index is a data skipping index over a column, so the field has to be one. In MongoDB an
    index may be created on a collection that does not exist yet - which creates it - and on a
    field no document has; here both have nothing to index, and the error says what to do instead
    rather than being the `UNKNOWN_TABLE`/`UNKNOWN_IDENTIFIER` of the DDL underneath."""
    client = make_client()
    database = client["db"]
    collection = database["index_pre_schema"]
    collection.drop()

    # The collection does not exist at all.
    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index("email")
    assert "does not exist" in str(error.value)

    # A collection of documents has no column to index, whichever field is asked for: the
    # documents it holds live in one `JSON` column, and a field of them is a path of it.
    database.create_collection("index_pre_schema")
    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index("email")
    assert "not a column" in str(error.value)

    collection.insert_one({"email": "a@b.c"})
    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index("email")
    assert "not a column" in str(error.value)

    collection.drop()

    # A table created in ClickHouse has columns, and a field that is one can be indexed.
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.index_pre_schema (email String) ENGINE = MergeTree ORDER BY email",
        password="123",
    )
    collection.insert_one({"email": "a@b.c"})
    collection.create_index("email")

    with pytest.raises(pymongo.errors.OperationFailure) as error:
        collection.create_index("nothing_has_this_field")
    assert "not a column" in str(error.value)

    collection.drop()


def test_accumulators_over_a_document_collection_are_an_error(started_cluster):
    """An accumulator reads a number, and a path of a stored document is a `Dynamic` value whose
    type is a property of the row rather than of the column, so `$sum` over one is a controlled
    error rather than a wrong number. Counting the documents does not read a path and works."""
    client = make_client()
    collection = client["db"]["document_accumulators"]

    collection.drop()
    collection.insert_many([{"id": 1, "score": 10}, {"id": 2, "score": 20}])

    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$group": {"_id": None, "s": {"$sum": "$score"}}}]))

    assert list(collection.aggregate([{"$group": {"_id": None, "c": {"$sum": 1}}}])) == [
        {"_id": None, "c": 2}
    ]

    # The server is still healthy after the rejected pipeline.
    assert sorted(document["id"] for document in collection.find({})) == [1, 2]

    collection.drop()


def test_unwind_of_a_document_collection_is_an_error(started_cluster):
    """`$unwind` walks an array, which a path of a stored document is only for some of its rows,
    so it is a controlled error over a collection of documents."""
    client = make_client()
    collection = client["db"]["document_unwind"]

    collection.drop()
    collection.insert_many([{"id": 1, "tags": ["red", "green"]}])

    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$unwind": "$tags"}]))

    assert [document["id"] for document in collection.find({})] == [1]

    collection.drop()


def test_element_wise_match_over_a_document_collection_compares_the_value(started_cluster):
    """Equality and `$in` over a collection of documents compare the value a field holds rather
    than the elements of an array it holds: the array functions ClickHouse would need for that do
    not accept the `Dynamic` value a path of a document is. A scalar field is unaffected; over a
    field that holds an array there is no such comparison, so it is an error."""
    client = make_client()
    collection = client["db"]["document_arrays"]

    collection.drop()
    collection.insert_many(
        [
            {"id": 1, "name": "alpha", "tags": ["red", "blue"]},
            {"id": 2, "name": "beta", "tags": ["green"]},
        ]
    )

    # A scalar field keeps plain equality, and `$in` compares the candidates one by one.
    assert [document["id"] for document in collection.find({"name": "beta"})] == [2]
    assert [document["id"] for document in collection.find({"name": {"$in": ["alpha"]}})] == [1]
    assert sorted(
        document["id"] for document in collection.find({"name": {"$in": ["alpha", "beta"]}})
    ) == [1, 2]
    assert [document["id"] for document in collection.find({"name": {"$nin": ["alpha"]}})] == [2]

    # An array field is compared as the value it holds, and comparing an array with a scalar has no
    # answer, so it is an error rather than a match of the elements MongoDB would report.
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.find({"tags": "green"}))
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.find({"tags": {"$in": ["green"]}}))

    collection.drop()


def test_size_over_a_document_collection_reads_the_array(started_cluster):
    """A path of a document is `Dynamic`, so `$size` checks the type of the value it holds rather
    than the type of the path: the array matches, and a negated `$size` in a delete keeps it."""
    collection = make_client()["db"]["document_sizes"]
    collection.drop()
    collection.insert_many([{"k": 1, "tags": [1, 2]}, {"k": 2, "tags": [1, 2, 3]}, {"k": 3, "tags": 5}, {"k": 4}])

    assert [document["k"] for document in collection.find({"tags": {"$size": 2}})] == [1]
    collection.delete_many({"tags": {"$not": {"$size": 2}}})
    assert [document["k"] for document in collection.find({})] == [1]

    collection.drop()


def test_dialect_over_a_document_collection_is_an_error(started_cluster):
    """The `mongo` dialect addresses the columns of a table, and a collection of documents has one
    column for all of them, so a statement of the dialect over such a collection is an error rather
    than a query about a column that is not there. The wire protocol is the way to read one."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["document_dialect"]

    collection.drop()
    collection.insert_many([{"id": 1, "name": "alpha"}])

    with pytest.raises(Exception):
        node.query(
            'db.document_dialect.find({"id": 1})',
            password="123",
            database="db",
            settings={"dialect": "mongo", "enable_mongo_dialect": 1},
        )

    assert [document["id"] for document in collection.find({})] == [1]

    collection.drop()


def test_a_column_named_like_the_document_alias_is_not_a_document(started_cluster):
    """The reply of a read of a collection of whole documents is built out of the document of each
    row, and what says that a result is of that shape is the rewrite of the query, not the name of
    a column: a table of ClickHouse that has a column named like the internal alias keeps its own
    columns."""
    node = cluster.instances["node"]
    client = make_client()
    collection = client["db"]["alias_named_column"]

    collection.drop()
    node.query(
        "CREATE TABLE db.alias_named_column (id Int64, __mongo_document String) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "INSERT INTO db.alias_named_column VALUES (1, 'not a document')",
        password="123",
    )

    assert list(collection.find({})) == [{"id": 1, "__mongo_document": "not a document"}]

    collection.drop()


def test_an_object_id_of_a_failed_document_stays_free(started_cluster):
    """An object id addresses a document that exists, so an unordered insert whose document fails
    leaves its id free: a later document of the same batch may use it."""
    client = make_client()
    collection = client["db"]["free_object_id"]

    collection.drop()
    # The first document fails to convert - `$bad` is no operator of a stored document - and the
    # third one, which is valid, takes the very id the failed one named.
    with pytest.raises(pymongo.errors.BulkWriteError):
        collection.insert_many(
            [
                {"_id": "x", "$bad": 1},
                {"_id": "y", "value": "second"},
                {"_id": "x", "value": "third"},
            ],
            ordered=False,
        )

    assert sorted(
        (document["_id"], document["value"]) for document in collection.find({})
    ) == [("x", "third"), ("y", "second")]

    collection.drop()


def test_two_documents_of_one_insert_with_the_same_object_id(started_cluster):
    """An object id addresses one document, so the second document of one `insert` command that
    names the id of the first is refused, and the first one is written."""
    client = make_client()
    collection = client["db"]["duplicate_object_id"]

    collection.drop()
    with pytest.raises(pymongo.errors.BulkWriteError) as error:
        collection.insert_many([{"_id": "x", "value": 1}, {"_id": "x", "value": 2}])
    write_errors = error.value.details["writeErrors"]
    assert [write_error["index"] for write_error in write_errors] == [1]
    assert "more than one document with the object id 'x'" in write_errors[0]["errmsg"]

    assert [(document["_id"], document["value"]) for document in collection.find({})] == [("x", 1)]

    collection.drop()


def test_a_write_concern_that_cannot_be_honoured_is_an_error(started_cluster):
    """A write goes to one table and is acknowledged when it is written. A write concern that asks
    for more than that must be an error rather than an `ok` for a weaker write than the client
    asked for."""
    collection = make_client()["db"]["write_concern"]
    collection.drop()

    # What the endpoint does satisfy is accepted.
    collection.with_options(
        write_concern=WriteConcern(w=1)
    ).insert_one({"id": 1})
    collection.with_options(
        write_concern=WriteConcern(w="majority")
    ).insert_one({"id": 2})

    with pytest.raises(pymongo.errors.PyMongoError):
        collection.with_options(
            write_concern=WriteConcern(w=2)
        ).insert_one({"id": 3})
    with pytest.raises(pymongo.errors.PyMongoError):
        collection.with_options(
            write_concern=WriteConcern(j=True)
        ).insert_one({"id": 4})

    assert sorted(document["id"] for document in collection.find({})) == [1, 2]

    collection.drop()


def test_an_update_option_that_is_not_implemented_is_an_error(started_cluster):
    """`arrayFilters` chooses which elements of an array a positional update writes and a
    `collation` changes which documents a filter matches. Neither is translated, so a command that
    asks for one is refused rather than answered with `ok` for a different write."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.update_options SYNC", password="123")
    node.query(
        "CREATE TABLE db.update_options (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query("INSERT INTO db.update_options VALUES (1, 1)", password="123")

    database = make_client()["db"]

    with pytest.raises(pymongo.errors.OperationFailure):
        database.command(
            {
                "update": "update_options",
                "updates": [
                    {
                        "q": {"id": 1},
                        "u": {"$set": {"value": 2}},
                        "multi": True,
                        "collation": {"locale": "en"},
                    }
                ],
            }
        )
    with pytest.raises(pymongo.errors.OperationFailure):
        database.command(
            {
                "update": "update_options",
                "updates": [
                    {
                        "q": {"id": 1},
                        "u": {"$set": {"value": 2}},
                        "multi": True,
                        "arrayFilters": [{"element.value": 1}],
                    }
                ],
            }
        )
    with pytest.raises(pymongo.errors.OperationFailure):
        database.command(
            {
                "delete": "update_options",
                "deletes": [{"q": {"id": 1}, "limit": 0, "collation": {"locale": "en"}}],
            }
        )

    # Nothing of the refused commands was written.
    assert node.query("SELECT value FROM db.update_options", password="123").strip() == "1"

    node.query("DROP TABLE db.update_options SYNC", password="123")


def test_date_to_string_milliseconds(started_cluster):
    """Mongo's `%L` is the milliseconds of a date, zero-padded to three digits. ClickHouse has no
    format token for it - `%f` is always the six digits of the microseconds - so it is formatted
    apart from the rest of the format."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.date_format SYNC", password="123")
    node.query(
        "CREATE TABLE db.date_format (id Int64, at DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "INSERT INTO db.date_format VALUES (1, '2026-08-20 12:34:56.789')",
        password="123",
    )

    collection = make_client()["db"]["date_format"]
    result = list(
        collection.aggregate(
            [
                {
                    "$project": {
                        "text": {
                            "$dateToString": {
                                "date": "$at",
                                "format": "%H:%M:%S.%L",
                                "timezone": "UTC",
                            }
                        }
                    }
                }
            ]
        )
    )
    assert without_ids(result) == [{"text": "12:34:56.789"}]

    node.query("DROP TABLE db.date_format SYNC", password="123")


def test_an_unacknowledged_write_concern_is_an_error(started_cluster):
    """`w: 0` asks for a write the client is not told about: it does not wait for a reply and no
    write error is reported. Every write of this endpoint runs the statement and answers with its
    result, so the weaker contract is refused rather than answered as the stronger one."""
    database = make_client()["db"]
    database.drop_collection("unacknowledged")

    with pytest.raises(pymongo.errors.OperationFailure):
        database.command(
            {
                "insert": "unacknowledged",
                "documents": [{"id": 1}],
                "writeConcern": {"w": 0},
            }
        )

    assert "unacknowledged" not in database.list_collection_names()


def test_a_write_concern_of_a_drop_or_an_index_is_checked(started_cluster):
    """`drop`, `dropDatabase` and `createIndexes` write as much as an `insert` does, so a write
    concern this server cannot honour has to be an error for them too, rather than an `ok` for a
    weaker write than the one asked for."""
    database = make_client()["db"]
    collection = database["write_concern_of_a_drop"]
    collection.drop()
    collection.insert_one({"id": 1})

    with pytest.raises(pymongo.errors.OperationFailure):
        database.command({"drop": "write_concern_of_a_drop", "writeConcern": {"w": 2}})
    with pytest.raises(pymongo.errors.OperationFailure):
        database.command(
            {
                "createIndexes": "write_concern_of_a_drop",
                "indexes": [{"key": {"id": 1}, "name": "id_1"}],
                "writeConcern": {"j": True},
            }
        )
    with pytest.raises(pymongo.errors.OperationFailure):
        make_client()["db_of_a_dropped_database"].command(
            {"dropDatabase": 1, "writeConcern": {"w": 0}}
        )

    # The refused commands changed nothing.
    assert [document["id"] for document in collection.find({})] == [1]

    # What the endpoint does satisfy is still accepted.
    database.command({"drop": "write_concern_of_a_drop", "writeConcern": {"w": 1}})
    assert "write_concern_of_a_drop" not in database.list_collection_names()


def test_a_read_command_option_that_is_not_implemented_is_an_error(started_cluster):
    """A `collation` decides which documents a filter matches and which values are the same one,
    and a `batchSize` bounds how many documents a batch carries while everything is answered in the
    first one. Neither is translated, so a read command that asks for one is refused rather than
    answered as a query that does not ask for it."""
    database = make_client()["db"]
    collection = database["read_options"]
    collection.drop()
    collection.insert_many([{"id": 1, "value": "a"}, {"id": 2, "value": "b"}])

    for command in [
        {"find": "read_options", "filter": {}, "collation": {"locale": "en"}},
        {"find": "read_options", "filter": {}, "batchSize": 1},
        {"count": "read_options", "query": {}, "collation": {"locale": "en"}},
        {"distinct": "read_options", "key": "value", "collation": {"locale": "en"}},
        {
            "aggregate": "read_options",
            "pipeline": [],
            "cursor": {},
            "collation": {"locale": "en"},
        },
        {"aggregate": "read_options", "pipeline": [], "cursor": {"batchSize": 1}},
        {"find": "read_options", "filter": {}, "maxTimeMS": 1000},
    ]:
        with pytest.raises(pymongo.errors.OperationFailure):
            database.command(command)

    # The same commands without the option they cannot honour are answered.
    assert database.command({"count": "read_options", "query": {}})["n"] == 2
    assert sorted(
        document["id"]
        for document in database.command({"find": "read_options", "filter": {}})[
            "cursor"
        ]["firstBatch"]
    ) == [1, 2]
    assert sorted(
        database.command({"distinct": "read_options", "key": "value"})["values"]
    ) == ["a", "b"]

    collection.drop()


def test_a_read_option_that_is_accepted_and_ignored(started_cluster):
    """A `hint` names the index to run a read with and an `allowDiskUse` allows an aggregation to
    spill: both ask for a way of running a command rather than for a different result, so they are
    accepted and ignored, and the command answers exactly what it answers without them."""
    database = make_client()["db"]
    collection = database["accepted_options"]
    collection.drop()
    collection.insert_many([{"id": 1, "value": "a"}, {"id": 2, "value": "b"}])

    plain_find = sorted(
        document["id"]
        for document in database.command({"find": "accepted_options", "filter": {}})["cursor"]["firstBatch"]
    )
    assert sorted(
        document["id"]
        for document in database.command({"find": "accepted_options", "filter": {}, "hint": {"id": 1}})["cursor"]["firstBatch"]
    ) == plain_find
    assert sorted(
        document["id"]
        for document in database.command({"find": "accepted_options", "filter": {}, "hint": "id_1"})["cursor"]["firstBatch"]
    ) == plain_find
    # `singleBatch` asks for the whole result in the first batch, which is how every reply is sent.
    assert sorted(
        document["id"]
        for document in database.command({"find": "accepted_options", "filter": {}, "singleBatch": True})["cursor"]["firstBatch"]
    ) == plain_find

    assert (
        database.command({"count": "accepted_options", "query": {}, "hint": {"id": 1}})["n"]
        == database.command({"count": "accepted_options", "query": {}})["n"]
    )
    assert sorted(database.command({"distinct": "accepted_options", "key": "value", "hint": {"id": 1}})["values"]) == sorted(
        database.command({"distinct": "accepted_options", "key": "value"})["values"]
    )

    plain_aggregate = sorted(
        document["id"]
        for document in database.command({"aggregate": "accepted_options", "pipeline": [], "cursor": {}})["cursor"]["firstBatch"]
    )
    assert sorted(
        document["id"]
        for document in database.command(
            {"aggregate": "accepted_options", "pipeline": [], "cursor": {}, "allowDiskUse": True, "hint": {"id": 1}}
        )["cursor"]["firstBatch"]
    ) == plain_aggregate

    # Ignored as they are, these options are still validated: a malformed value is an error rather
    # than being acknowledged.
    for command in [
        {"find": "accepted_options", "filter": {}, "singleBatch": "oops"},
        {"find": "accepted_options", "filter": {}, "hint": 1},
        {"count": "accepted_options", "query": {}, "hint": 1},
        {"distinct": "accepted_options", "key": "value", "hint": [1]},
        {"aggregate": "accepted_options", "pipeline": [], "cursor": {}, "allowDiskUse": "yes"},
        {"aggregate": "accepted_options", "pipeline": [], "cursor": {}, "hint": 1},
    ]:
        with pytest.raises(pymongo.errors.OperationFailure):
            database.command(command)

    collection.drop()


def test_read_concern_levels(started_cluster):
    """A read here sees everything that was written to the table, which is what `local`, `available`
    and `majority` ask for, so those are answered as a read without one. A `snapshot` and a
    `linearizable` read ask for a guarantee across the whole cluster that nothing gives here, and
    are refused rather than answered by a read of a different contract."""
    database = make_client()["db"]
    collection = database["read_concern"]
    collection.drop()
    collection.insert_many([{"id": 1}, {"id": 2}])

    for level in ["local", "available", "majority"]:
        assert (
            database.command(
                {"count": "read_concern", "query": {}, "readConcern": {"level": level}}
            )["n"]
            == 2
        )
        assert sorted(
            document["id"]
            for document in database.command(
                {"find": "read_concern", "filter": {}, "readConcern": {"level": level}}
            )["cursor"]["firstBatch"]
        ) == [1, 2]

        assert sorted(
            document["id"]
            for document in database.command(
                {
                    "aggregate": "read_concern",
                    "pipeline": [],
                    "cursor": {},
                    "readConcern": {"level": level},
                }
            )["cursor"]["firstBatch"]
        ) == [1, 2]

    for level in ["snapshot", "linearizable"]:
        for command in [
            {"find": "read_concern", "filter": {}, "readConcern": {"level": level}},
            {"count": "read_concern", "query": {}, "readConcern": {"level": level}},
            {
                "aggregate": "read_concern",
                "pipeline": [],
                "cursor": {},
                "readConcern": {"level": level},
            },
        ]:
            with pytest.raises(pymongo.errors.OperationFailure):
                database.command(command)

    collection.drop()


def test_a_projection_of_a_field_takes_the_fields_below_it(started_cluster):
    """A nested document of a table created in ClickHouse is a set of columns whose names are the
    dotted paths of its fields, and a reply rebuilds the document out of them. So a projection of
    the field they belong to is a projection of all of them, the way MongoDB answers with the whole
    subdocument, and an exclusion of it removes all of them."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.subtree", password="123")
    node.query(
        "CREATE TABLE db.subtree (id Int64, `profile.name` String, `profile.age` Int64, other String) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )

    collection = make_client()["db"]["subtree"]
    collection.insert_one(
        {"id": 1, "profile": {"name": "alpha", "age": 30}, "other": "x"}
    )

    assert list(collection.find({}, {"profile": 1})) == [
        {"profile": {"name": "alpha", "age": 30}}
    ]
    assert list(collection.find({}, {"profile": 0})) == [{"id": 1, "other": "x"}]
    assert list(collection.aggregate([{"$unset": "profile"}])) == [
        {"id": 1, "other": "x"}
    ]

    node.query("DROP TABLE db.subtree", password="123")


def test_a_column_and_its_dotted_subcolumn_keep_their_names(started_cluster):
    """The columns `a` and `a.b` of one result conflict as a document: `a` cannot be a value and a
    subdocument at once. Both keep their literal names, whatever the order of the columns, rather
    than a document with two `a` members."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.dotted_conflict", password="123")
    node.query(
        "CREATE TABLE db.dotted_conflict (id Int64, `a.b` String, a String) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query("INSERT INTO db.dotted_conflict VALUES (1, 'x', 'y')", password="123")

    collection = make_client()["db"]["dotted_conflict"]
    found = list(collection.find({}))
    assert found == [{"id": 1, "a.b": "x", "a": "y"}]
    assert list(found[0].keys()) == ["id", "a.b", "a"]

    node.query("DROP TABLE db.dotted_conflict", password="123")


def test_a_set_stage_replaces_the_whole_subdocument(started_cluster):
    """`$set` names a field, and a field is the whole subdocument it stands for: replacing
    `profile` with a document of one field leaves none of the fields the old one had, the same way
    `$project` and `$unset` treat a name as a subtree."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.set_subtree", password="123")
    node.query(
        "CREATE TABLE db.set_subtree (id Int64, `profile.name` String, `profile.age` Int64) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )

    collection = make_client()["db"]["set_subtree"]
    collection.insert_one({"id": 1, "profile": {"name": "alpha", "age": 30}})

    assert list(collection.aggregate([{"$set": {"profile": {"name": "beta"}}}])) == [
        {"id": 1, "profile": {"name": "beta"}}
    ]

    node.query("DROP TABLE db.set_subtree", password="123")


def test_an_acknowledged_write_is_visible_to_the_read_that_follows(started_cluster):
    """A write command answers when the write has been done, so the read that follows it sees it
    without waiting: an `update` is a mutation and a `delete` is a lightweight delete, and both are
    run to the end on this server before the reply is written."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.acknowledged", password="123")
    node.query(
        "CREATE TABLE db.acknowledged (id Int64, value Int64) ENGINE = MergeTree ORDER BY id",
        password="123",
    )

    collection = make_client()["db"]["acknowledged"]
    collection.insert_many([{"id": 1, "value": 1}, {"id": 2, "value": 2}])
    assert sorted(document["id"] for document in collection.find({})) == [1, 2]

    collection.update_many({"id": 1}, {"$set": {"value": 10}})
    assert collection.find_one({"id": 1})["value"] == 10

    collection.delete_many({"id": 2})
    assert sorted(document["id"] for document in collection.find({})) == [1]

    node.query("DROP TABLE db.acknowledged", password="123")


def test_an_exclusion_of_a_field_of_a_document_collection(started_cluster):
    """A collection created by this endpoint keeps whole documents in one column, and a path of a
    document cannot be left out of the value that column holds. Only `_id` is a column of its own,
    so only its exclusion is answered; removing any other field is an error rather than a reply
    that silently kept it."""
    client = make_client()
    collection = client["db"]["document_exclusion"]
    collection.drop()
    collection.insert_one({"id": 1, "profile": {"name": "alpha"}})

    assert list(collection.find({}, {"_id": 0})) == [{"id": 1, "profile": {"name": "alpha"}}]
    assert list(collection.aggregate([{"$project": {"_id": 0}}])) == [{"id": 1, "profile": {"name": "alpha"}}]

    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.find({}, {"profile": 0}))
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$unset": "profile"}]))

    # A later stage wraps the exclusion in a subquery, which must not hide it.
    assert list(collection.aggregate([{"$project": {"_id": 0}}, {"$match": {"id": 1}}])) == [
        {"id": 1, "profile": {"name": "alpha"}}
    ]
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$unset": "profile"}, {"$match": {"id": 1}}]))
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$project": {"profile": 0}}, {"$match": {"id": 1}}]))

    collection.drop()


def test_the_new_root_of_a_replace_root_must_hold_a_field(started_cluster):
    """A document of no fields is a row of no columns, which a query cannot produce, so an empty
    new root is refused rather than answered with a document that is not empty."""
    client = make_client()
    collection = client["db"]["replace_root_empty"]
    collection.drop()
    collection.insert_one({"id": 1, "name": "alpha"})

    assert list(collection.aggregate([{"$replaceRoot": {"newRoot": {"only": "$name"}}}])) == [{"only": "alpha"}]

    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$replaceRoot": {"newRoot": {}}}]))
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$replaceWith": {}}]))

    collection.drop()


def test_a_write_command_option_that_is_not_implemented_is_an_error(started_cluster):
    """`maxTimeMS` bounds how long a command may run and `commitQuorum` asks for acknowledgements
    the endpoint cannot give. A write command that asks for either is refused before anything is
    written, rather than acknowledged as a plain local write that ignored the contract."""
    database = make_client()["db"]
    collection = database["write_options"]
    collection.drop()
    database.create_collection("write_options")

    for command in [
        {"insert": "write_options", "documents": [{"id": 1}], "maxTimeMS": 1},
        {
            "update": "write_options",
            "updates": [{"q": {"id": 1}, "u": {"$set": {"id": 2}}}],
            "maxTimeMS": 1,
        },
        {
            "delete": "write_options",
            "deletes": [{"q": {"id": 1}, "limit": 0}],
            "maxTimeMS": 1,
        },
        {
            "createIndexes": "write_options",
            "indexes": [{"key": {"id": 1}, "name": "id_1"}],
            "commitQuorum": "majority",
        },
        {"drop": "write_options", "maxTimeMS": 1},
        {"create": "write_options_created", "maxTimeMS": 1},
    ]:
        with pytest.raises(pymongo.errors.OperationFailure):
            database.command(command)
    with pytest.raises(pymongo.errors.OperationFailure):
        make_client()["db_of_a_timed_drop"].command({"dropDatabase": 1, "maxTimeMS": 1})

    # The refused commands changed nothing.
    assert list(collection.find({})) == []
    assert "write_options" in database.list_collection_names()
    assert "write_options_created" not in database.list_collection_names()

    # `maxTimeMS: 0` is what a driver sends when no timeout is configured, and asks for nothing.
    database.command(
        {"insert": "write_options", "documents": [{"id": 1}], "maxTimeMS": 0}
    )
    assert [document["id"] for document in collection.find({})] == [1]

    collection.drop()


def test_list_command_options_are_honoured_or_refused(started_cluster):
    """`listCollections` and `listDatabases` must honour or refuse an option that changes their
    answer rather than drop it: `nameOnly` and an equality-on-`name` filter are honoured, any
    other `filter` is refused, and `authorizedCollections` / `authorizedDatabases` ask for the
    listing the authenticated user gets here anyway."""
    client = make_client()
    database = client["db"]
    collection = database["list_options"]
    collection.drop()
    database.create_collection("list_options")

    # pymongo's `list_collection_names` sends `nameOnly: true, authorizedCollections: true`.
    assert "list_options" in database.list_collection_names()

    # Without `nameOnly` a collection carries its options, id index and info; with it, the name
    # and the type alone.
    verbose = database.command({"listCollections": 1})["cursor"]["firstBatch"]
    entry = next(e for e in verbose if e["name"] == "list_options")
    assert entry["type"] == "collection"
    assert "options" in entry and "idIndex" in entry and "info" in entry

    names_only = database.command({"listCollections": 1, "nameOnly": True})["cursor"][
        "firstBatch"
    ]
    entry = next(e for e in names_only if e["name"] == "list_options")
    assert set(entry) == {"name", "type"}

    # A `filter` is honoured as an equality on `name` - which is how a driver itself probes for
    # one collection - and refused beyond that; `cursor` options are refused because everything
    # is answered in the first batch.
    assert (
        database.command({"listCollections": 1, "filter": {}, "cursor": {}})["ok"]
        == 1.0
    )
    filtered = database.command(
        {"listCollections": 1, "filter": {"name": "list_options"}}
    )["cursor"]["firstBatch"]
    assert [e["name"] for e in filtered] == ["list_options"]
    with pytest.raises(pymongo.errors.OperationFailure):
        database.command({"listCollections": 1, "filter": {"type": "view"}})
    with pytest.raises(pymongo.errors.OperationFailure):
        database.command({"listCollections": 1, "cursor": {"batchSize": 1}})

    # The same contract for `listDatabases`; pymongo's `list_database_names` sends
    # `nameOnly: true`.
    assert "db" in client.list_database_names()
    verbose = client["admin"].command({"listDatabases": 1})["databases"]
    assert set(next(d for d in verbose if d["name"] == "db")) == {"name", "empty"}
    # `empty` says whether a database holds any collection.
    assert next(d for d in verbose if d["name"] == "db")["empty"] is False
    node = cluster.instances["node"]
    node.query("DROP DATABASE IF EXISTS list_options_empty", password="123")
    node.query("CREATE DATABASE list_options_empty", password="123")
    verbose = client["admin"].command({"listDatabases": 1})["databases"]
    assert next(d for d in verbose if d["name"] == "list_options_empty")["empty"] is True
    node.query("DROP DATABASE list_options_empty", password="123")
    names_only = client["admin"].command({"listDatabases": 1, "nameOnly": True})[
        "databases"
    ]
    assert set(next(d for d in names_only if d["name"] == "db")) == {"name"}
    filtered = client["admin"].command({"listDatabases": 1, "filter": {"name": "db"}})[
        "databases"
    ]
    assert [d["name"] for d in filtered] == ["db"]
    with pytest.raises(pymongo.errors.OperationFailure):
        client["admin"].command(
            {"listDatabases": 1, "filter": {"sizeOnDisk": {"$gt": 0}}}
        )

    collection.drop()


def test_a_whole_float_is_a_bson_double(started_cluster):
    """The BSON type of a value follows the type of the column it comes from, not the JSON text of
    it: a `Float64` that holds `1.0` is written as `1` in JSON, and it still has to read back as a
    BSON double rather than as an integer."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query(
        "CREATE TABLE db.whole_floats (id Int32, f32 Float32, f64 Float64, i64 Int64) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query("INSERT INTO db.whole_floats VALUES (1, 1, 2, 3)", password="123")

    client = make_client()
    collection = client["db"]["whole_floats"]

    found = collection.find_one({})
    assert isinstance(found["f32"], float) and found["f32"] == 1.0
    assert isinstance(found["f64"], float) and found["f64"] == 2.0
    assert isinstance(found["i64"], int) and found["i64"] == 3

    node.query("DROP TABLE db.whole_floats", password="123")


def test_a_union_with_a_missing_collection_is_an_error(started_cluster):
    """A `$unionWith` of a collection that does not exist has nothing to read its arm from: the
    translated query still selects from that collection, so it is refused instead of failing later
    with an unknown table - or answering as if the union contributed nothing when it does exist."""
    client = make_client()
    collection = client["db"]["union_missing_arm"]

    collection.drop()
    collection.insert_many([{"id": 1}, {"id": 2}])
    client["db"]["union_missing_arm_other"].drop()

    with pytest.raises(pymongo.errors.OperationFailure):
        list(
            collection.aggregate(
                [{"$unionWith": {"coll": "union_missing_arm_other"}}]
            )
        )

    collection.drop()


def test_expr_keeps_the_documents_of_its_operators(started_cluster):
    """`$expr` holds an aggregation expression, whose documents are the arguments of its operators
    rather than nested fields of a filter: they reach the translation as they were sent, in a
    `find` and in a `$match`."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.expr_documents", password="123")
    node.query(
        "CREATE TABLE db.expr_documents (id Int64, when DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "INSERT INTO db.expr_documents VALUES (1, '2026-03-01 00:00:00'), (2, '2025-03-01 00:00:00')",
        password="123",
    )

    collection = make_client()["db"]["expr_documents"]
    condition = {"$expr": {"$eq": [{"$dateToString": {"date": "$when", "format": "%Y"}}, "2026"]}}
    assert [doc["id"] for doc in collection.find(condition)] == [1]
    assert [doc["id"] for doc in collection.aggregate([{"$match": condition}, {"$project": {"id": 1}}])] == [1]

    node.query("DROP TABLE db.expr_documents", password="123")


def test_a_projection_of_a_document_collection_reads_the_stored_field(started_cluster):
    """A computed field of a projection is computed from the document the stage receives, also when
    it replaces the field it reads."""
    collection = make_client()["db"]["projection_overwrite"]
    collection.drop()
    collection.insert_one({"value": 42})

    assert list(collection.aggregate([{"$project": {"_id": 0, "value": {"$toString": "$value"}}}])) == [{"value": "42"}]

    collection.drop()


def test_a_projected_json_field_does_not_capture_the_stored_document(started_cluster):
    """A field of the result named `json`, like the column a document collection keeps its documents
    in, does not change what a preceding `$match` reads: the filter is over the stored document."""
    collection = make_client()["db"]["projection_json_alias"]
    collection.drop()
    collection.insert_one({"a": 1})

    pipeline = [{"$match": {"a": 99}}, {"$project": {"_id": 0, "json": {"$literal": {"a": 99}}}}]
    assert list(collection.aggregate(pipeline)) == []

    pipeline = [{"$match": {"a": 1}}, {"$project": {"_id": 0, "json": {"$literal": {"a": 99}}}}]
    assert list(collection.aggregate(pipeline)) == [{"json": {"a": 99}}]

    # A projection of a stored field named `json` does not capture the filter either, also when it
    # is the rewrite of the projection that names the result after the field.
    collection.insert_one({"a": 2, "json": {"a": 99}})
    assert list(collection.find({"a": 99}, {"_id": 0, "json": 1})) == []
    assert list(collection.aggregate([{"$match": {"a": 99}}, {"$project": {"_id": 0, "json": "$json"}}])) == []
    assert list(collection.find({"a": 99}, {"_id": 0, "json.a": 1})) == []
    assert list(collection.find({"a": 2}, {"_id": 0, "json.a": 1})) == [{"json": {"a": 99}}]

    # The sort of a `find` orders the stored documents too, not by the paths of the projected `json`,
    # whose `a` here goes the other way than the stored `a`.
    collection.delete_many({})
    collection.insert_many([{"a": 1}, {"a": 2}])
    projection = {"_id": 0, "json": {"$cond": [{"$lt": ["$a", 2]}, {"$literal": {"a": 99}}, {"$literal": {"a": 0}}]}}
    assert list(collection.find({}, projection).sort("a", 1)) == [{"json": {"a": 99}}, {"json": {"a": 0}}]
    assert list(collection.find({}, projection).sort("a", -1)) == [{"json": {"a": 0}}, {"json": {"a": 99}}]

    collection.drop()


def test_distinct_of_arrays_in_a_document_collection(started_cluster):
    """`distinct` is element-wise over the arrays a document holds, also in a collection created by
    the endpoint, where the field is a path of the document column."""
    collection = make_client()["db"]["distinct_document_arrays"]
    collection.drop()
    collection.insert_many([{"tags": ["red", "blue"]}, {"tags": ["blue"]}, {"tags": "green"}])

    assert collection.distinct("tags") == ["blue", "green", "red"]

    collection.drop()


def test_the_formats_of_a_profile_do_not_change_the_replies(started_cluster):
    """The endpoint decodes the answers of the statements it runs itself, so the formats of the
    profile of the user - a `default_format`, or a `format` that overrides even an explicit `FORMAT`
    clause - must not change them."""
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS mongo_format_user", password="123")
    node.query(
        "CREATE USER mongo_format_user IDENTIFIED WITH plaintext_password BY 'mongo_pass' "
        "SETTINGS default_format = 'JSONEachRow', format = 'JSONEachRow'",
        password="123",
    )
    node.query("GRANT ALL ON db.* TO mongo_format_user", password="123")

    make_client()["db"]["profile_formats"].drop()
    make_client()["db"]["profile_formats"].insert_many([{"id": 1}, {"id": 2}])

    collection = make_client(user="mongo_format_user", password="mongo_pass", database="db")["db"]["profile_formats"]
    assert sorted(doc["id"] for doc in collection.find({})) == [1, 2]
    assert collection.count_documents({}) == 2

    collection.drop()
    node.query("DROP USER mongo_format_user", password="123")


def test_a_login_over_the_session_limit_closes_the_connection(started_cluster):
    """A login refused for `max_sessions_for_user` - after the password was accepted - closes the
    connection once it is answered, so no command can run in the session it left behind."""
    # The user is declared in `configs/single_session_user.xml`, with a profile that sets the limit.
    holder = make_client(user="mongo_limited_user", password="mongo_pass", database="db")
    holder["db"].command("ping")

    with connect_raw() as sock:
        sock.sendall(
            encode_op_msg(
                {
                    "saslStart": 1,
                    "mechanism": "PLAIN",
                    "payload": bson.Binary(b"\x00mongo_limited_user\x00mongo_pass"),
                    "$db": "admin",
                },
                request_id=1,
            )
        )
        assert read_op_msg(sock)["ok"] == 0.0
        try:
            sock.sendall(encode_op_msg({"find": "anything", "$db": "db"}, request_id=2))
            assert sock.recv(1) == b""
        except (ConnectionResetError, BrokenPipeError):
            pass

    holder.close()


def test_commands_before_login_impersonation_and_malformed_database_are_refused(started_cluster):
    """A command that runs a query is refused with an error saying that the connection has to
    authenticate first, rather than with an internal error; a `PLAIN` login that asks to act as
    another user is refused rather than silently bound to the user of the password; and the database
    of `listCollections` is not cut at a zero byte, which would list another database."""
    with connect_raw() as sock:
        sock.sendall(encode_op_msg({"find": "anything", "$db": "db"}, request_id=1))
        reply = read_op_msg(sock)
        assert reply["ok"] == 0.0
        assert "requires authentication" in reply["errmsg"]

    with connect_raw() as sock:
        sock.sendall(
            encode_op_msg(
                {
                    "saslStart": 1,
                    "mechanism": "PLAIN",
                    "payload": bson.Binary(b"somebody_else\x00default\x00123"),
                    "$db": "admin",
                },
                request_id=1,
            )
        )
        reply = read_op_msg(sock)
        assert reply["ok"] == 0.0
        assert "act as another user" in reply["errmsg"]

    with connect_raw() as sock:
        sock.sendall(
            encode_op_msg(
                {
                    "saslStart": 1,
                    "mechanism": "PLAIN",
                    "payload": bson.Binary(b"\x00default\x00123"),
                    "$db": "admin",
                },
                request_id=1,
            )
        )
        assert read_op_msg(sock)["ok"] == 1.0
        sock.sendall(encode_op_msg({"listCollections": 1, "$db": "db\x00junk"}, request_id=2))
        reply = read_op_msg(sock)
        assert reply["ok"] == 0.0
        assert "Invalid Mongo database name" in reply["errmsg"]


def test_a_message_of_many_empty_sections_is_refused(started_cluster):
    """A document sequence section may hold no documents, so the budget of the documents of a
    message does not bound the number of its sections; they have a budget of their own."""
    body = b"\x00" + bson.encode({"ping": 1, "$db": "admin"})
    empty_sequence = b"\x01" + struct.pack("<i", 5) + b"\x00"
    payload = struct.pack("<I", 0) + body + empty_sequence * 100000
    with connect_raw() as sock:
        sock.sendall(struct.pack("<iiii", 16 + len(payload), 1, 0, OP_MSG) + payload)
        try:
            reply = read_op_msg(sock)
            assert reply["ok"] == 0.0
            assert "sections" in reply["errmsg"]
        except (AssertionError, ConnectionResetError) as e:
            # A message that cannot be read may also end the connection.
            if isinstance(e, AssertionError) and "connection closed" not in str(e):
                raise


def test_a_login_through_a_proxy_is_checked_against_the_forwarded_address(started_cluster):
    """Behind a `PROXY` protocol layer with `auth_use_forwarded_address`, the host restriction of a
    user applies to the address the proxy forwards, not to the address of the proxy."""
    node = cluster.instances["node"]
    node.query("DROP USER IF EXISTS mongo_forwarded_user", password="123")
    node.query(
        "CREATE USER mongo_forwarded_user IDENTIFIED BY 'forwarded_pass' HOST IP '203.0.113.1'",
        password="123",
    )

    def login(forwarded_address):
        with connect_raw(27019) as sock:
            sock.sendall(f"PROXY TCP4 {forwarded_address} {node.ip_address} 40000 27019\r\n".encode())
            sock.sendall(
                encode_op_msg(
                    {
                        "saslStart": 1,
                        "mechanism": "PLAIN",
                        "payload": bson.Binary(b"\x00mongo_forwarded_user\x00forwarded_pass"),
                        "$db": "admin",
                    }
                )
            )
            return read_op_msg(sock)["ok"]

    assert login("203.0.113.1") == 1.0
    assert login("198.51.100.1") == 0.0

    node.query("DROP USER mongo_forwarded_user", password="123")


def test_equal_documents_are_all_inserted(started_cluster):
    """Each document of an insert is written on its own, and two equal ones are two equal blocks to
    a table without an `_id` column: the deduplication of inserted blocks must not drop the second
    one while it is acknowledged."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.equal_documents", password="123")
    node.query(
        "CREATE TABLE db.equal_documents (v Int64) ENGINE = MergeTree ORDER BY tuple() "
        "SETTINGS non_replicated_deduplication_window = 100",
        password="123",
    )

    result = make_client()["db"]["equal_documents"].insert_many([{"v": 7}, {"v": 7}])
    assert len(result.inserted_ids) == 2
    assert node.query("SELECT count() FROM db.equal_documents", password="123") == "2\n"

    node.query("DROP TABLE db.equal_documents", password="123")


def test_chosen_object_id_into_table_without_id_column(started_cluster):
    """A table created in ClickHouse without an `_id` column has nowhere to keep an object id: the
    `ObjectId` a driver generates is dropped, while an `_id` the application chose is refused
    instead of being acknowledged and lost."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.no_id_column", password="123")
    node.query("CREATE TABLE db.no_id_column (v Int64) ENGINE = MergeTree ORDER BY tuple()", password="123")

    collection = make_client()["db"]["no_id_column"]
    collection.insert_one({"v": 1})
    with pytest.raises(pymongo.errors.WriteError):
        collection.insert_one({"_id": "chosen", "v": 2})
    with pytest.raises(pymongo.errors.WriteError):
        collection.insert_one({"_id": 3, "v": 3})
    assert node.query("SELECT v FROM db.no_id_column ORDER BY v", password="123") == "1\n"

    node.query("DROP TABLE db.no_id_column", password="123")


def test_a_long_in_list_on_a_collection_of_documents(started_cluster):
    """`$in` over a path of a stored document is answered by one comparison per candidate, which
    are combined by one `or` rather than a chain as deep as there are candidates."""
    collection = make_client()["db"]["long_in_list"]
    collection.drop()
    collection.insert_one({"a": 1999})
    assert without_ids(collection.find({"a": {"$in": list(range(2000))}})) == [{"a": 1999}]
    collection.drop()


def test_an_incomplete_message_is_timed_out(started_cluster):
    """A peer that announces a message and does not send it must not hold the connection forever:
    the whole message has to arrive within `handshake_timeout_milliseconds` before a login."""
    with connect_raw() as sock:
        sock.sendall(struct.pack("<iiii", 48000000, 1, 0, OP_MSG))
        try:
            assert sock.recv(1) == b""
        except ConnectionResetError:
            pass


def test_an_insert_into_a_distributed_table_is_written_when_acknowledged(started_cluster):
    """An insert into a `Distributed` table is acknowledged once the remote shard has it, not when
    it is queued for a background send - which is stopped here, so a queued row would never come."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.distributed_writes", password="123")
    node.query("DROP TABLE IF EXISTS db.distributed_writes_local", password="123")
    node.query(
        "CREATE TABLE db.distributed_writes_local (id Int64, name String) ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query(
        "CREATE TABLE db.distributed_writes AS db.distributed_writes_local "
        "ENGINE = Distributed(mongo_remote_shard, db, distributed_writes_local)",
        password="123",
    )
    node.query("SYSTEM STOP DISTRIBUTED SENDS db.distributed_writes", password="123")

    collection = make_client()["db"]["distributed_writes"]
    collection.insert_one({"id": 1, "name": "written"})
    assert [doc["name"] for doc in collection.find({})] == ["written"]

    node.query("DROP TABLE db.distributed_writes", password="123")
    node.query("DROP TABLE db.distributed_writes_local", password="123")


def test_the_settings_of_a_profile_do_not_weaken_the_replies(started_cluster):
    """The representation of a `Map` and of a `NULL` member of a named tuple, the skipping of rows
    that fail to parse or of unavailable shards, and a limit of the result that stops a query without
    an error would each answer a read or a write with something other than what was asked: they are
    pinned for the statements of the endpoint, whatever the profile of the user says."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP USER IF EXISTS mongo_lenient_user", password="123")
    node.query(
        "CREATE USER mongo_lenient_user IDENTIFIED WITH plaintext_password BY 'mongo_pass' "
        "SETTINGS output_format_json_map_as_array_of_tuples = 1, output_format_json_skip_null_value_in_named_tuples = 1, "
        "input_format_allow_errors_num = 1, input_format_allow_errors_ratio = 1, skip_unavailable_shards = 1, "
        "max_result_rows = 2, result_overflow_mode = 'break', max_block_size = 1, "
        "output_format_float_precision = 1, output_format_trim_fixed_string = 1",
        password="123",
    )
    node.query("GRANT ALL ON db.* TO mongo_lenient_user", password="123")
    for table in ["profile_shapes", "profile_strict", "profile_rows", "profile_missing_shard"]:
        node.query(f"DROP TABLE IF EXISTS db.{table}", password="123")
    node.query(
        "CREATE TABLE db.profile_shapes (id Int64, m Map(String, Int64), t Tuple(a Nullable(Int64)), f Float64, s FixedString(4)) "
        "ENGINE = MergeTree ORDER BY id",
        password="123",
    )
    node.query("INSERT INTO db.profile_shapes VALUES (1, {'k': 7}, tuple(NULL), 1.25, 'ab')", password="123")
    node.query("CREATE TABLE db.profile_strict (id Int64) ENGINE = MergeTree ORDER BY id", password="123")
    node.query("CREATE TABLE db.profile_rows (id Int64) ENGINE = MergeTree ORDER BY id", password="123")
    node.query("INSERT INTO db.profile_rows SELECT number FROM numbers(5)", password="123")
    node.query(
        "CREATE TABLE db.profile_missing_shard (id Int64) ENGINE = Distributed(mongo_remote_shard, db, no_such_table)",
        password="123",
    )

    database = make_client(user="mongo_lenient_user", password="mongo_pass", database="db")["db"]
    assert list(database["profile_shapes"].find({}, {"_id": 0, "id": 0})) == [
        {"m": {"k": 7}, "t": {"a": None}, "f": 1.25, "s": "ab\x00\x00"}
    ]

    with pytest.raises(pymongo.errors.WriteError):
        database["profile_strict"].insert_one({"id": "oops"})
    assert node.query("SELECT count() FROM db.profile_strict", password="123") == "0\n"

    with pytest.raises(pymongo.errors.WriteError):
        database["profile_missing_shard"].insert_one({"id": 1})

    with pytest.raises(pymongo.errors.OperationFailure):
        list(database["profile_rows"].find({}))

    for table in ["profile_shapes", "profile_strict", "profile_rows", "profile_missing_shard"]:
        node.query(f"DROP TABLE db.{table}", password="123")
    node.query("DROP USER mongo_lenient_user", password="123")


def test_the_intermediate_limits_of_a_profile_do_not_cut_a_reply_short(started_cluster):
    """A `DISTINCT`, a `GROUP BY` or a sort that stops at a limit of the profile in the `break` mode
    would answer with a part of the result under cursor id `0`: overflowing them is an error."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP USER IF EXISTS mongo_intermediate_limits_user", password="123")
    node.query(
        "CREATE USER mongo_intermediate_limits_user IDENTIFIED WITH plaintext_password BY 'mongo_pass' "
        "SETTINGS max_rows_in_distinct = 1, distinct_overflow_mode = 'break', "
        "max_rows_to_group_by = 1, group_by_overflow_mode = 'any', "
        "max_rows_to_sort = 1, sort_overflow_mode = 'break', max_block_size = 1",
        password="123",
    )
    node.query("GRANT ALL ON db.* TO mongo_intermediate_limits_user", password="123")
    node.query("DROP TABLE IF EXISTS db.intermediate_limits", password="123")
    node.query("CREATE TABLE db.intermediate_limits (id Int64, k Int64) ENGINE = MergeTree ORDER BY id", password="123")
    node.query("INSERT INTO db.intermediate_limits SELECT number, number % 3 FROM numbers(6)", password="123")

    collection = make_client(user="mongo_intermediate_limits_user", password="mongo_pass", database="db")["db"][
        "intermediate_limits"
    ]
    with pytest.raises(pymongo.errors.OperationFailure):
        collection.distinct("k")
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.aggregate([{"$group": {"_id": "$k", "n": {"$sum": 1}}}]))
    with pytest.raises(pymongo.errors.OperationFailure):
        list(collection.find({}, {"_id": 0}).sort("k", -1))

    node.query("DROP TABLE db.intermediate_limits", password="123")
    node.query("DROP USER mongo_intermediate_limits_user", password="123")


def test_document_collection_reads(started_cluster):
    """A collection created by the endpoint: `null` equality matches a missing field and nothing
    else, a stage after a `$group` reads the documents the group built, an accumulator reads the
    object ids of the documents even where the group names its key `_id`, and an object id keeps
    every byte of it."""
    collection = make_client()["db"]["document_reads"]
    collection.drop()
    collection.insert_many(
        [{"_id": "x", "id": 1, "a": 1, "k": 1}, {"_id": "y", "id": 2, "k": 1}, {"_id": "z", "id": 3, "a": 2, "k": 2}]
    )

    def ids(query):
        return sorted(document["id"] for document in collection.find(query))

    assert ids({"a": {"$ne": None}}) == [1, 3]
    assert ids({"a": None}) == [2]
    assert ids({"a": {"$in": [None]}}) == [2]
    assert ids({"a": {"$nin": [None, 2]}}) == [1]

    assert list(collection.aggregate([{"$group": {"_id": "$k", "n": {"$sum": 1}}}, {"$sort": {"n": 1}}])) == [
        {"_id": 2, "n": 1},
        {"_id": 1, "n": 2},
    ]
    assert list(collection.aggregate([{"$project": {"_id": 0, "id": 1}}, {"$match": {"id": {"$gt": 1}}}, {"$sort": {"id": 1}}])) == [
        {"id": 2},
        {"id": 3},
    ]

    [group] = list(collection.aggregate([{"$group": {"_id": None, "ids": {"$push": "$_id"}}}]))
    assert group["_id"] is None and sorted(group["ids"]) == ["x", "y", "z"]

    # A `$match` on the object id fused with a `$group` that names its key `_id` reads the stored id.
    assert list(collection.aggregate([{"$match": {"_id": "x"}}, {"$group": {"_id": None, "n": {"$sum": 1}}}])) == [
        {"_id": None, "n": 1}
    ]
    assert list(
        collection.aggregate([{"$match": {"_id": {"$in": ["x", "z"]}}}, {"$group": {"_id": None, "n": {"$sum": 1}}}])
    ) == [{"_id": None, "n": 2}]

    # A stage after an exclusion of `_id` reads documents that no longer have it.
    assert list(collection.aggregate([{"$project": {"_id": 0}}, {"$match": {"k": 2}}])) == [{"id": 3, "a": 2, "k": 2}]
    # An inclusion after an exclusion of `_id` does not ask for the object id again.
    assert list(collection.aggregate([{"$project": {"_id": 0}}, {"$project": {"id": 1}}, {"$sort": {"id": 1}}])) == [
        {"id": 1},
        {"id": 2},
        {"id": 3},
    ]

    # `distinct` leaves out a document that has no value for the field.
    assert collection.distinct("a") == [1, 2]
    assert collection.distinct("no_such_field") == []

    # `$set` and `$addFields` cannot change a field inside the stored document.
    for stage in [{"$set": {"k": 3}}, {"$addFields": {"new_field": 1}}]:
        with pytest.raises(pymongo.errors.OperationFailure):
            list(collection.aggregate([stage]))

    # `$toDate` reads a number held by a path of a document as milliseconds.
    collection.insert_one({"_id": "ms", "id": 5, "ms": 1000})
    [converted] = list(collection.aggregate([{"$match": {"id": 5}}, {"$project": {"_id": 0, "d": {"$toDate": "$ms"}}}]))
    assert converted["d"] == datetime.datetime(1970, 1, 1, 0, 0, 1)

    collection.insert_one({"_id": "a\x00b", "id": 4})
    assert [document["_id"] for document in collection.find({"id": 4})] == ["a\x00b"]

    collection.drop()


def test_a_union_of_fields_in_another_order_is_refused(started_cluster):
    """`$unionWith` is a positional `UNION ALL`, so a collection whose fields are in another order
    than the ones of the pipeline would have its values returned under the wrong fields."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.union_xy", password="123")
    node.query("DROP TABLE IF EXISTS db.union_yx", password="123")
    node.query("CREATE TABLE db.union_xy (x Int64, y Int64) ENGINE = MergeTree ORDER BY x", password="123")
    node.query("CREATE TABLE db.union_yx (y Int64, x Int64) ENGINE = MergeTree ORDER BY x", password="123")
    node.query("INSERT INTO db.union_xy VALUES (1, 2)", password="123")
    node.query("INSERT INTO db.union_yx VALUES (3, 4)", password="123")

    database = make_client()["db"]
    with pytest.raises(pymongo.errors.OperationFailure, match="same fields in the same order"):
        list(database["union_xy"].aggregate([{"$project": {"_id": 0}}, {"$unionWith": "union_yx"}]))

    documents = database["union_xy"].aggregate(
        [{"$project": {"_id": 0, "x": 1, "y": 1}}, {"$unionWith": {"coll": "union_yx", "pipeline": [{"$project": {"_id": 0, "x": 1, "y": 1}}]}}]
    )
    assert sorted((document["x"], document["y"]) for document in documents) == [(1, 2), (4, 3)]

    node.query("DROP TABLE db.union_xy", password="123")
    node.query("DROP TABLE db.union_yx", password="123")


def test_a_union_of_fields_of_other_kinds_is_refused(started_cluster):
    """The common type of a `UNION ALL` would return the `true` of a boolean field united with an
    integer one as `1`; numbers of different types are one kind and are united."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    for table, column_type, value in [("union_bool", "Bool", "true"), ("union_int", "Int32", "2"), ("union_long", "Int64", "3")]:
        node.query(f"DROP TABLE IF EXISTS db.{table}", password="123")
        node.query(f"CREATE TABLE db.{table} (v {column_type}) ENGINE = MergeTree ORDER BY tuple()", password="123")
        node.query(f"INSERT INTO db.{table} VALUES ({value})", password="123")

    database = make_client()["db"]
    with pytest.raises(pymongo.errors.OperationFailure, match="value of another kind"):
        list(database["union_bool"].aggregate([{"$project": {"_id": 0, "v": 1}}, {"$unionWith": "union_int"}]))

    documents = database["union_int"].aggregate(
        [{"$project": {"_id": 0, "v": 1}}, {"$unionWith": {"coll": "union_long", "pipeline": [{"$project": {"_id": 0, "v": 1}}]}}]
    )
    assert sorted(document["v"] for document in documents) == [2, 3]

    for table in ["union_bool", "union_int", "union_long"]:
        node.query(f"DROP TABLE db.{table}", password="123")


def test_a_union_of_a_day_with_a_zoned_timestamp_is_refused(started_cluster):
    """A `Date` is returned as its midnight in UTC, while the common type of a `UNION ALL` with a
    `DateTime('Europe/Berlin')` would convert it to its midnight in Berlin, an hour earlier. With a
    UTC timestamp the instant is kept and the union is answered."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    for table, column_type, value in [
        ("union_day", "Date", "'2020-01-01'"),
        ("union_berlin", "DateTime('Europe/Berlin')", "'2020-01-02 00:00:00'"),
        ("union_utc", "DateTime('UTC')", "'2020-01-02 00:00:00'"),
    ]:
        node.query(f"DROP TABLE IF EXISTS db.{table}", password="123")
        node.query(f"CREATE TABLE db.{table} (v {column_type}) ENGINE = MergeTree ORDER BY tuple()", password="123")
        node.query(f"INSERT INTO db.{table} VALUES ({value})", password="123")

    database = make_client()["db"]
    with pytest.raises(pymongo.errors.OperationFailure, match="value of another kind"):
        list(database["union_day"].aggregate([{"$project": {"_id": 0, "v": 1}}, {"$unionWith": "union_berlin"}]))

    documents = database["union_day"].aggregate(
        [{"$project": {"_id": 0, "v": 1}}, {"$unionWith": {"coll": "union_utc", "pipeline": [{"$project": {"_id": 0, "v": 1}}]}}]
    )
    assert sorted(document["v"].isoformat() for document in documents) == ["2020-01-01T00:00:00", "2020-01-02T00:00:00"]

    for table in ["union_day", "union_berlin", "union_utc"]:
        node.query(f"DROP TABLE db.{table}", password="123")


def test_the_filter_of_a_find_reads_the_input(started_cluster):
    """A projection that computes a field under the name of a column does not change what the
    filter of the same `find` compares."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.find_scope", password="123")
    node.query("CREATE TABLE db.find_scope (a Int64) ENGINE = MergeTree ORDER BY a", password="123")
    node.query("INSERT INTO db.find_scope VALUES (1)", password="123")
    collection = make_client()["db"]["find_scope"]
    assert list(collection.find({"a": 99}, {"_id": 0, "a": {"$literal": 99}})) == []
    assert list(collection.find({"a": 1}, {"_id": 0, "a": {"$literal": 99}})) == [{"a": 99}]
    node.query("DROP TABLE db.find_scope", password="123")

    # The sort of a `find` orders the stored documents of a collection created by the endpoint, even
    # by a key named like a field the projection computes.
    documents = make_client()["db"]["find_sort_scope"]
    documents.drop()
    documents.insert_many([{"_id": "x", "a": 1, "b": 2}, {"_id": "y", "a": 2, "b": 1}])
    assert list(documents.find({}, {"_id": 0, "a": "$b"}).sort("a", 1).limit(1)) == [{"a": 2}]
    assert list(documents.find({}, {"_id": 0, "a": "$b"}).sort("a", -1).limit(1)) == [{"a": 1}]
    documents.drop()


def encode_op_query(full_collection_name, query, request_id=1):
    """Encodes a legacy OP_QUERY frame."""
    payload = (
        struct.pack("<i", 0)
        + full_collection_name.encode()
        + b"\x00"
        + struct.pack("<ii", 0, -1)
        + bson.encode(query)
    )
    return struct.pack("<iiii", 16 + len(payload), request_id, 0, 2004) + payload


def read_op_reply(sock):
    """Reads one OP_REPLY frame and returns its first document."""
    header = b""
    while len(header) < 16:
        chunk = sock.recv(16 - len(header))
        assert chunk, "connection closed while reading a reply header"
        header += chunk
    length = struct.unpack("<i", header[:4])[0]
    payload = b""
    while len(payload) < length - 16:
        chunk = sock.recv(length - 16 - len(payload))
        assert chunk, "connection closed while reading a reply body"
        payload += chunk
    # The response flags, the cursor id, the starting position and the number of documents.
    return bson.decode(payload[20:])


def test_raw_commands_cannot_address_another_namespace(started_cluster):
    """A zero byte in a name is refused rather than cutting the name there, and a command sent over
    `OP_QUERY` is answered only when it is a handshake."""
    client = make_client()
    client["raw_namespace"]["important"].drop()
    client["raw_namespace"]["important"].insert_one({"x": 1})

    with connect_raw() as sock:
        sock.sendall(encode_op_msg({"drop": "important\x00junk", "$db": "raw_namespace"}, request_id=1))
        assert read_op_msg(sock)["ok"] == 0.0
        sock.sendall(encode_op_msg({"dropDatabase": 1, "$db": "raw_namespace\x00junk"}, request_id=2))
        assert read_op_msg(sock)["ok"] == 0.0
    assert "important" in client["raw_namespace"].list_collection_names()

    with connect_raw() as sock:
        sock.sendall(encode_op_query("admin.$cmd", {"isMaster": 1}, request_id=1))
        assert read_op_reply(sock)["ok"] == 1.0
        sock.sendall(encode_op_query("admin.$cmd", {"$query": {"hello": 1}, "$readPreference": {"mode": "primary"}}, request_id=2))
        assert read_op_reply(sock)["ok"] == 1.0
        sock.sendall(encode_op_query("raw_namespace.$cmd", {"dropDatabase": 1}, request_id=3))
        assert read_op_reply(sock)["ok"] == 0.0
        sock.sendall(encode_op_query("raw_namespace.important", {"isMaster": 1}, request_id=4))
        assert read_op_reply(sock)["ok"] == 0.0
    assert "important" in client["raw_namespace"].list_collection_names()

    client.drop_database("raw_namespace")


def test_the_write_errors_of_a_reply_are_bounded(started_cluster):
    """An unordered insert whose documents all fail with a message that quotes a large object id
    still has a reply that fits into one BSON document, with an error for every failed document."""
    collection = make_client()["db"]["bounded_write_errors"]
    collection.drop()
    large_id = "x" * (1 << 20)

    with pytest.raises(pymongo.errors.BulkWriteError) as error:
        collection.insert_many([{"_id": large_id, "n": n} for n in range(20)], ordered=False)
    write_errors = error.value.details["writeErrors"]
    assert sorted(write_error["index"] for write_error in write_errors) == list(range(1, 20))
    assert all(len(write_error["errmsg"]) <= 1024 for write_error in write_errors)
    assert collection.count_documents({}) == 1

    collection.drop()


def test_a_message_over_the_write_batch_size_is_refused(started_cluster):
    """The frame limit does not bound the number of documents a message carries; the
    `maxWriteBatchSize` the server advertises does, before the documents are allocated."""
    with connect_raw() as sock:
        sock.sendall(
            encode_op_msg_with_sequence({"insert": "anything", "$db": "db"}, "documents", [{}] * 100001)
        )
        try:
            reply = read_op_msg(sock)
            assert reply["ok"] == 0.0
            assert "maxWriteBatchSize" in reply["errmsg"]
        except (AssertionError, ConnectionResetError) as e:
            # A message that cannot be read may also end the connection.
            if isinstance(e, AssertionError) and "connection closed" not in str(e):
                raise


def test_a_map_key_with_a_zero_byte_is_refused(started_cluster):
    """A key of a `Map` holding a zero byte cannot be a BSON field name. It is refused, rather than
    cut at the zero byte, which would answer a different key."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.nul_keys", password="123")
    node.query("CREATE TABLE db.nul_keys (m Map(String, Int64)) ENGINE = Memory", password="123")
    node.query("INSERT INTO db.nul_keys SELECT map(concat('a', char(0), 'b'), 1)", password="123")

    with pytest.raises(pymongo.errors.OperationFailure, match="zero bytes"):
        list(make_client()["db"]["nul_keys"].find({}, {"_id": 0}))

    node.query("DROP TABLE db.nul_keys", password="123")


def test_a_tuple_element_name_with_a_zero_byte_is_refused(started_cluster):
    """A name of an element of a named `Tuple` holding a zero byte cannot be a BSON field name
    either. It is refused, rather than looked up up to the zero byte, which matched no element and
    left the value out of the reply."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.nul_tuple", password="123")
    node.query(
        "CREATE TABLE db.nul_tuple ENGINE = Memory AS SELECT CAST(tuple(7), 'Tuple(`a\\0b` Int64)') AS t",
        password="123",
    )

    with pytest.raises(pymongo.errors.OperationFailure, match="zero bytes"):
        list(make_client()["db"]["nul_tuple"].find({}, {"_id": 0}))

    node.query("DROP TABLE db.nul_tuple", password="123")


def test_a_field_of_a_variable_in_a_document_collection(started_cluster):
    """`$$<variable>.<field>` reads a field of the element a `$map` or a `$filter` binds, not a
    path of the stored document, in a collection created by the endpoint as well."""
    collection = make_client()["db"]["variable_fields"]
    collection.drop()
    collection.insert_one({"_id": "x", "a": 5})

    assert list(
        collection.aggregate(
            [{"$project": {"_id": 0, "v": {"$map": {"input": [{"$literal": {"a": 1}}], "as": "x", "in": "$$x.a"}}}}]
        )
    ) == [{"v": [1]}]


def test_a_delete_statement_without_a_limit_is_refused(started_cluster):
    """`q` and `limit` are required fields of a statement of `delete`. A statement without a `limit`
    is refused before anything is deleted, rather than taken for `deleteMany`."""
    database = make_client()["db"]
    collection = database["delete_without_limit"]
    collection.drop()
    collection.insert_many([{"_id": "a", "a": 1}, {"_id": "b", "a": 2}])

    for statements in [[{"q": {}}], [{"q": {"a": 1}, "limit": 0}, {"q": {"a": 2}}], [{"limit": 0}]]:
        with pytest.raises(pymongo.errors.OperationFailure, match="must contain"):
            database.command({"delete": "delete_without_limit", "deletes": statements})

    assert sorted(document["_id"] for document in collection.find({})) == ["a", "b"]


def test_a_deeply_dotted_result_field_is_refused(started_cluster):
    """A computed field of a projection may be named by a dotted path of any length, and the reply
    nests one document per component. A path deeper than Mongo nests documents is refused rather
    than exhausting the stack."""
    node = cluster.instances["node"]
    node.query("CREATE DATABASE IF NOT EXISTS db", password="123")
    node.query("DROP TABLE IF EXISTS db.deep_fields", password="123")
    node.query("CREATE TABLE db.deep_fields (v UInt8) ENGINE = Memory", password="123")
    node.query("INSERT INTO db.deep_fields VALUES (1)", password="123")
    database = make_client()["db"]

    with pytest.raises(pymongo.errors.OperationFailure, match="nested more than 100 levels"):
        database.command(
            {"find": "deep_fields", "filter": {}, "projection": {"_id": 0, ".".join(["a"] * 1000): {"$literal": 1}}}
        )

    reply = database.command(
        {"find": "deep_fields", "filter": {}, "projection": {"_id": 0, ".".join(["a"] * 50): {"$literal": 1}}}
    )
    value = reply["cursor"]["firstBatch"][0]
    for _ in range(50):
        value = value["a"]
    assert value == 1

    node.query("DROP TABLE db.deep_fields", password="123")


def test_a_computed_field_reads_the_input_in_a_document_collection(started_cluster):
    """A computed field of a stage reads the document the stage receives, never a field the same
    stage computes: a document without `a` has no `a` for `b` to read, even next to a computed `a`."""
    collection = make_client()["db"]["sibling_fields"]
    collection.drop()
    collection.insert_many([{"_id": "x", "a": 5}, {"_id": "y"}])

    assert list(
        collection.aggregate(
            [
                {"$sort": {"_id": 1}},
                {"$project": {"_id": 1, "a": {"$literal": 2}, "b": {"$ifNull": ["$a", 99]}}},
            ]
        )
    ) == [{"_id": "x", "a": 2, "b": 5}, {"_id": "y", "a": 2, "b": 99}]
