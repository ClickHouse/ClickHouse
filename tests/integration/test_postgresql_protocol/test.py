# -*- coding: utf-8 -*-

import base64
import datetime
import decimal
import hashlib
import hmac
import logging
import os
import random
import re
import select
import socket
import struct
import threading
import time
import ssl
import uuid
from contextlib import closing
from io import StringIO

import psycopg
import psycopg2 as py_psql
import psycopg2.extras
import pytest

from helpers.cluster import ClickHouseCluster, get_docker_compose_path
from helpers.config_cluster import pg_db, pg_pass, pg_user

psycopg2.extras.register_uuid()

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
DOCKER_COMPOSE_PATH = get_docker_compose_path()

cluster = ClickHouseCluster(__file__)
cluster.add_instance(
    "node",
    main_configs=[
        "configs/postgresql.xml",
        "configs/postgresql_alt_protocol.xml",
        "configs/postgresql_own_cert_protocol.xml",
        "configs/log.xml",
        "configs/ssl_conf.xml",
        "configs/dhparam.pem",
        "configs/server.crt",
        "configs/server.key",
    ],
    user_configs=[
        "configs/default_passwd.xml",
        "configs/sync_inserts.xml"
    ],
    with_postgres=True,
    with_postgresql_java_client=True,
    with_postgresql_dotnet_client=True,
)

cluster.add_instance(
    "node_secure",
    main_configs=[
        "configs/postgresql_secure.xml",
        "configs/log.xml",
        "configs/ssl_conf.xml",
        "configs/dhparam.pem",
        "configs/server.crt",
        "configs/server.key",
    ],
    user_configs=[
        "configs/default_passwd.xml",
        "configs/sync_inserts.xml"
    ],
    with_postgres=True,
    with_postgresql_java_client=True,
)

server_port = 5433
# The second PostgreSQL endpoint from `configs/postgresql_alt_protocol.xml`, served by its own listener.
alt_server_port = 5435
# The PostgreSQL endpoint with its own certificate from `configs/postgresql_own_cert_protocol.xml`.
own_cert_server_port = 5436


def _read_exact(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise AssertionError("Connection closed before the complete PostgreSQL message was received")
        data += chunk
    return data


def _read_startup_error(sock):
    assert _read_exact(sock, 1) == b"E"
    message_size = struct.unpack("!I", _read_exact(sock, 4))[0]
    message = _read_exact(sock, message_size - 4)
    assert b"C08P01\x00" in message


def _assert_connection_closed(sock):
    try:
        assert sock.recv(1) == b""
    except ConnectionResetError:
        pass


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # Wait for the PostgreSQL handler to start.
        # Cluster.start waits until port 9000 becomes accessible.
        # Server opens the PostgreSQL compatibility port a bit later.
        cluster.instances["node"].wait_for_log_line("PostgreSQL compatibility protocol")
        yield cluster
    except Exception as ex:
        logging.exception(ex)
        raise ex
    finally:
        cluster.shutdown()


def test_malformed_startup_messages_do_not_consume_following_bytes(started_cluster):
    node = cluster.instances["node"]

    with socket.create_connection((node.ip_address, server_port), timeout=5) as sock:
        sock.sendall(struct.pack("!I", 7))
        _assert_connection_closed(sock)

    with socket.create_connection((node.ip_address, server_port), timeout=5) as sock:
        sock.sendall(struct.pack("!II", 8, 80877103))
        assert _read_exact(sock, 1) == b"S"

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        with context.wrap_socket(sock, server_hostname=node.ip_address) as tls_sock:
            tls_sock.sendall(struct.pack("!II", 8, 196608))
            _read_startup_error(tls_sock)

    with socket.create_connection((node.ip_address, server_port), timeout=5) as sock:
        sock.sendall(
            struct.pack("!II", 13, 196608)
            + b"user\x00default\x00\x00"
            + b"following message bytes"
        )
        _read_startup_error(sock)


def test_tls_session_resumption_with_own_certificate(started_cluster):
    """https://github.com/ClickHouse/ClickHouse/issues/139519"""
    node = cluster.instances["node"]
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE

    def connect(session):
        with socket.create_connection(
            (node.ip_address, own_cert_server_port), timeout=5
        ) as sock:
            sock.sendall(struct.pack("!II", 8, 80877103))
            assert _read_exact(sock, 1) == b"S"
            with context.wrap_socket(
                sock, server_hostname=node.ip_address, session=session
            ) as tls_sock:
                tls_sock.sendall(struct.pack("!II", 8, 196608))
                # Reading the reply also receives the TLS 1.3 session ticket.
                _read_startup_error(tls_sock)
                return tls_sock.session, tls_sock.session_reused

    session, reused = connect(None)
    assert not reused
    _, reused = connect(session)
    assert reused


def test_psql_client(started_cluster):
    node = cluster.instances["node"]

    for query_file in [
        "query1.sql",
        "query2.sql",
        "query3.sql",
        "query4.sql",
        "query5.sql",
        "query6.sql",
        "query7.sql",
    ]:
        started_cluster.copy_file_to_container(
            started_cluster.postgres_id,
            os.path.join(SCRIPT_DIR, "queries", query_file),
            f"/{query_file}",
        )
    cmd_prefix = [
        "/usr/bin/psql",
        f"sslmode=require host={node.hostname} port={server_port} user=user_with_sha256 dbname=default password=abacaba",
    ]
    # -F same as --field-separator
    cmd_prefix += ["--no-align", "-F", " "]

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query1.sql"], shell=True
    )
    logging.debug(res)
    assert res == "\n".join(["a", "1", "(1 row)", ""])

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query2.sql"], shell=True
    )
    logging.debug(res)
    assert res == "\n".join(["a", "колонка", "(1 row)", ""])

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query3.sql"], shell=True
    )
    logging.debug(res)
    assert res == "\n".join(
        [
            "CREATE DATABASE",
            "USE",
            "CREATE TABLE",
            "INSERT 0 3",
            "INSERT 0 3",
            "column",
            "0",
            "0",
            "1",
            "1",
            "5",
            "5",
            "(6 rows)",
            "DROP DATABASE\n",
        ]
    )

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query4.sql"], shell=True
    )
    logging.debug(res)
    assert res == "\n".join(
        ["CREATE TABLE", "INSERT 0 2", "tmp_column", "0", "1", "(2 rows)", "DROP TABLE\n"]
    )

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query5.sql"], shell=True
    )
    logging.debug(res)
    assert res == "\n".join(
        [
            "CREATE DATABASE",
            "USE",
            "CREATE TABLE",
            "INSERT 0 3",
            "CREATE TABLE",
            "INSERT 0 3",
            "DROP DATABASE\n",
        ]
    )

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query6.sql"], shell=True
    )
    logging.debug(res)
    # PostgreSQL should return boolean values as 't' or 'f'
    assert res == "\n".join(
        ["bool_true bool_false", "t f", "(1 row)", ""]
    )

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query7.sql"], shell=True
    )
    logging.debug(res)
    # Test all DDL command tags
    assert res == "\n".join(
        [
            "CREATE DATABASE",
            "USE",
            "CREATE TABLE",
            "CREATE TABLE",
            "ALTER TABLE",
            "INSERT 0 3",
            "id name age",
            "1 Alice 25",
            "2 Bob 30",
            "3 Charlie 35",
            "(3 rows)",
            "SET",
            "TRUNCATE",
            "DROP TABLE",
            "DROP TABLE",
            "DROP DATABASE\n",
        ]
    )


def test_psql_describe(started_cluster):
    node = cluster.instances["node"]

    started_cluster.copy_file_to_container(
        started_cluster.postgres_id,
        os.path.join(SCRIPT_DIR, "queries", "query8.sql"),
        "/query8.sql",
    )

    cmd_prefix = [
        "/usr/bin/psql",
        f"sslmode=require host={node.hostname} port={server_port} user=user_with_sha256 dbname=default password=abacaba",
    ]
    # -F same as --field-separator
    cmd_prefix += ["--no-align", "-F", " "]

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query8.sql"], shell=True
    )
    logging.debug(res)
    # \d lists the tables of the current database (with their types and owner),
    # \dt lists only the tables. The exact psql chrome (headers, row counts)
    # varies between psql versions, so check the rows themselves.
    assert "db_psql_describe t_described table user_with_sha256" in res
    assert "db_psql_describe v_described view user_with_sha256" in res
    # The view must not be listed by \dt: expect exactly one more listing of the
    # table (from \dt) than of the view (only from \d).
    assert res.count("t_described table") == 2
    assert res.count("v_described view") == 1


def test_query_error_keeps_connection(started_cluster):
    node = cluster.instances["node"]

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        dbname="default",
    )
    cur = ch.cursor()

    # A failed query must not tear the connection down: the server sends
    # ErrorResponse and returns to the ReadyForQuery state, like PostgreSQL.
    with pytest.raises(Exception) as exc:
        cur.execute("SELECT this is not valid SQL")
    assert "Query execution failed" in str(exc.value)

    cur.execute("SELECT 1")
    assert int(cur.fetchone()[0]) == 1

    # Same for an error from query execution (not parsing).
    with pytest.raises(Exception) as exc:
        cur.execute("SELECT throwIf(1)")

    cur.execute("SELECT 2")
    assert int(cur.fetchone()[0]) == 2

    ch.close()


def test_prepared_query_error_keeps_connection(started_cluster):
    node = cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        dbname="default",
    )
    cur = ch.cursor()

    # An error in the extended protocol keeps the connection usable after its
    # `Sync`, which psycopg sends before reporting the failed operation.
    with pytest.raises(Exception):
        cur.execute("SELECT throwIf(1)", prepare=True)

    cur.execute("SELECT 1", prepare=True)
    assert int(cur.fetchone()[0]) == 1
    ch.close()


def test_prepared_query_error_after_output_closes_connection(started_cluster):
    node = cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        dbname="default",
    )
    cur = ch.cursor()

    # When an extended-protocol `Execute` fails after some result bytes were
    # already sent, the output stream may be cut in the middle of a protocol
    # message, so the server must tear the connection down instead of
    # returning to the `ReadyForQuery` state.
    with pytest.raises(Exception):
        cur.execute(
            "SELECT throwIf(number = 100000) FROM numbers(1000000)", prepare=True
        )

    with pytest.raises(Exception):
        cur.execute("SELECT 1", prepare=True)

    ch.close()


def test_psql_client_secure(started_cluster):
    node = cluster.instances["node_secure"]

    started_cluster.copy_file_to_container(
        started_cluster.postgres_id,
        os.path.join(SCRIPT_DIR, "queries", "query1.sql"),
        "/query1.sql",
    )

    cmd_prefix = [
        "/usr/bin/psql",
        f"sslmode=require host={node.hostname} port={server_port} user=user_with_sha256 dbname=default password=abacaba",
    ]
    # -F same as --field-separator
    cmd_prefix += ["--no-align", "-F", " "]

    res = started_cluster.exec_in_container(
        started_cluster.postgres_id, cmd_prefix + ["-f", "/query1.sql"], shell=True
    )
    logging.debug(res)
    assert res == "\n".join(["a", "1", "(1 row)", ""])


    postgres_container = started_cluster.get_docker_handle(started_cluster.postgres_id);

    cmd_prefix = [
        "/usr/bin/psql",
        f"sslmode=disable host={node.hostname} port={server_port} user=user_with_sha256 dbname=default password=abacaba",
    ]
    # -F same as --field-separator
    cmd_prefix += ["--no-align", "-F", " "]

    code, (stdout, stderr) = postgres_container.exec_run(cmd_prefix + ["-f", "/query1.sql"], demux=True,)
    logging.debug(f"test_psql_client_secure code:{code} stdout:{stdout}, stderr:{stderr}")
    assert (
        "ERROR:  SSL connection required.\n"
        in stderr.decode()
    )

    assert node.contains_in_log(
        "<Error> PostgreSQLHandler: DB::Exception: SSL connection required."
    )


def test_new_user(started_cluster):
    node = cluster.instances["node"]

    db_id = f"x_{random.randint(0, 1000000)}"

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    cur = ch.cursor()
    cur.execute(f"CREATE DATABASE {db_id}")
    cur.execute(f"USE {db_id}")
    cur.execute("CREATE USER IF NOT EXISTS name7 IDENTIFIED WITH scram_sha256_password BY 'my_password'")

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="name7",
        password="my_password",
        database=db_id,
    )
    cur = ch.cursor()
    cur.execute("select 1;")
    assert cur.fetchall() == [(1,)]

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    cur = ch.cursor()
    cur.execute(f"DROP DATABASE {db_id}")


def test_scram_user_with_multiple_auth_methods(started_cluster):
    # A user that has a non-password authentication method (e.g. ssh_key) in addition to
    # scram_sha256_password must still be able to authenticate over the PostgreSQL protocol
    # with the password, regardless of the order of the methods.
    node = cluster.instances["node"]

    ssh_key = "AAAAC3NzaC1lZDI1NTE5AAAAIAKI0BUOuCJvCglpUyvIuJhF3cOlzzVcG53LTOHznXYL"

    # Two live verifiers that share one explicit salt are representable on the wire: the salt sent in
    # `AuthenticationSASLContinue` is the same for both, and the client proof is checked against every
    # stored salted password of the user.
    shared_salt = "c2FsdHNhbHRzYWx0c2FsdA=="
    shared_salt_hashes = [
        hashlib.pbkdf2_hmac(
            "sha256", password.encode(), base64.b64decode(shared_salt), 4096
        ).hex()
        for password in ("p123", "other_password")
    ]

    # The same password stored twice as `scram_sha256_password` gets two different random salts. Only one of them can
    # be sent on the wire, so the fail-close ambiguity scan of the access layer cannot match the other method and the
    # configuration must be refused instead of logging in with weaker checks than the native protocol.
    expired_shared_salt_hash = hashlib.pbkdf2_hmac(
        "sha256", b"p123", base64.b64decode(shared_salt), 4096
    ).hex()

    users = {
        "user_scram_then_ssh": f"scram_sha256_password BY 'p123', ssh_key BY KEY '{ssh_key}' TYPE 'ssh-ed25519'",
        "user_ssh_then_scram": f"ssh_key BY KEY '{ssh_key}' TYPE 'ssh-ed25519', scram_sha256_password BY 'p123'",
        "user_scram_then_sha256": "scram_sha256_password BY 'p123', sha256_password BY 'other_password'",
        "user_two_scram": "scram_sha256_password BY 'p123', scram_sha256_password BY 'other_password'",
        "user_plaintext_and_two_scram": "plaintext_password BY 'p123', scram_sha256_password BY 'p123', scram_sha256_password BY 'other_password'",
        "user_expired_then_live_scram": "scram_sha256_password BY 'expired' VALID UNTIL '2010-01-01', scram_sha256_password BY 'p123'",
        "user_shared_password_expired_scram": "scram_sha256_password BY 'p123' VALID UNTIL '2010-01-01', scram_sha256_password BY 'p123'",
        "user_shared_password_limited_scram": "scram_sha256_password BY 'p123' GRANTS (SELECT ON system.numbers), scram_sha256_password BY 'p123'",
        "user_expired_only_scram": "scram_sha256_password BY 'p123' VALID UNTIL '2010-01-01'",
        "user_plaintext_and_expired_scram": "plaintext_password BY 'p123', scram_sha256_password BY 'old' VALID UNTIL '2010-01-01'",
        "user_two_scram_same_salt": (
            f"scram_sha256_hash BY '{shared_salt_hashes[0]}' SALT '{shared_salt}', "
            f"scram_sha256_hash BY '{shared_salt_hashes[1]}' SALT '{shared_salt}'"
        ),
        "user_expired_and_live_same_salt": (
            f"scram_sha256_hash BY '{expired_shared_salt_hash}' SALT '{shared_salt}' VALID UNTIL '2010-01-01', "
            f"scram_sha256_hash BY '{expired_shared_salt_hash}' SALT '{shared_salt}'"
        ),
    }

    # PostgreSQL SCRAM cannot represent these configurations: either it cannot choose between the salts of several
    # live verifiers, or a method that would narrow the session (`VALID UNTIL`, `GRANTS`) cannot be matched by a
    # client proof bound to the salt that is sent on the wire.
    unsupported_configuration_users = {
        "user_two_scram",
        "user_expired_then_live_scram",
        "user_shared_password_expired_scram",
        "user_shared_password_limited_scram",
    }

    # The exchange runs, but no method can accept the credential: the only verifier has expired, or the shared salt
    # lets the fail-close scan match the expired method and expire the whole login.
    invalid_credentials_users = {
        "user_expired_only_scram",
        "user_expired_and_live_same_salt",
    }

    try:
        for name, methods in users.items():
            node.query(f"CREATE USER {name} IDENTIFIED WITH {methods}", password="123")
            node.query(f"GRANT SELECT ON system.one TO {name}", password="123")

            if name in unsupported_configuration_users:
                with pytest.raises(py_psql.OperationalError, match="Invalid user or password"):
                    py_psql.connect(
                        host=node.ip_address,
                        port=server_port,
                        user=name,
                        password="p123",
                        database="system",
                    )
                continue

            if name in invalid_credentials_users:
                with pytest.raises(py_psql.OperationalError, match="Invalid user or password"):
                    py_psql.connect(
                        host=node.ip_address,
                        port=server_port,
                        user=name,
                        password="p123",
                        database="system",
                    )
                continue

            ch = py_psql.connect(
                host=node.ip_address,
                port=server_port,
                user=name,
                password="p123",
                database="system",
            )
            cur = ch.cursor()
            cur.execute("SELECT 1;")
            assert cur.fetchall() == [(1,)]
            ch.close()

            with pytest.raises(py_psql.OperationalError):
                py_psql.connect(
                    host=node.ip_address,
                    port=server_port,
                    user=name,
                    password="wrong_password",
                    database="system",
                )

        with pytest.raises(py_psql.OperationalError, match="Invalid user or password"):
            py_psql.connect(
                host=node.ip_address,
                port=server_port,
                user="user_with_scram_and_otp",
                password="abacaba",
                database="system",
            )
    finally:
        for name in users:
            node.query(f"DROP USER IF EXISTS {name}", password="123")


def test_python_client(started_cluster):
    node = cluster.instances["node"]

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    cur = ch.cursor()

    # A failed query returns an error and keeps the connection usable
    # (as in PostgreSQL) instead of closing the connection.
    with pytest.raises(py_psql.errors.SqlRoutineException) as exc_info:
        cur.execute("select name from tables;")

    assert "Unknown table expression identifier" in str(exc_info.value)

    cur.execute("select 1 as a, 2 as b")
    assert (cur.description[0].name, cur.description[1].name) == ("a", "b")
    assert cur.fetchall() == [(1, 2)]

    cur.execute("CREATE DATABASE x")
    cur.execute("USE x")
    cur.execute(
        "CREATE TEMPORARY TABLE tmp2 (ch Int8, i64 Int64, f64 Float64, str String, date Date, dec Decimal(19, 10), uuid UUID) ENGINE = Memory"
    )
    cur.execute(
        "insert into tmp2 (ch, i64, f64, str, date, dec, uuid) values (44, 534324234, 0.32423423, 'hello', '2019-01-23', 0.333333, '61f0c404-5cb3-11e7-907b-a6006ad3dba0')"
    )
    cur.execute("select * from tmp2")
    assert cur.fetchall()[0] == (
        44,
        534324234,
        0.32423423,
        "hello",
        datetime.date(2019, 1, 23),
        decimal.Decimal("0.3333330000"),
        uuid.UUID("61f0c404-5cb3-11e7-907b-a6006ad3dba0"),
    )
    assert cur.description[0].type_code == 21
    cur.execute("DROP DATABASE x")


def test_prepared_statement(started_cluster):
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("drop table if exists test;")

    cur.execute(
        """CREATE TABLE test(
            id INT
        ) ENGINE = Memory;"""
    )

    cur.execute("INSERT INTO test (id) VALUES (1), (2), (3);")

    cur.execute("SELECT * FROM test WHERE id > %s;", ('2',), prepare=True)
    assert cur.fetchall() == [(3,)]

    cur.execute("PREPARE select_test AS SELECT * FROM test WHERE id = $1;")
    cur.execute("EXECUTE select_test(1);")
    assert cur.fetchall() == [(1,)]

    cur.execute("DEALLOCATE select_test;")
    with pytest.raises(Exception):
        cur.execute("EXECUTE select_test(1);")

    # A `Bind` parameter arrives in its text encoding, which is not SQL text: a string value has to
    # become a quoted SQL literal. Pasting the payload bytes verbatim would make this
    # `SELECT length(abc)`, i.e. an unknown identifier.
    cur.execute("SELECT length(%s);", ("abc",), prepare=True)
    assert cur.fetchall() == [(3,)]

    # A quote inside the value is escaped rather than ending the literal early.
    cur.execute("SELECT %s = 'a''b';", ("a'b",), prepare=True)
    assert cur.fetchall() == [(1,)]

    # A NULL parameter is the SQL `NULL`, not the four-character string `NULL`.
    cur.execute("SELECT %s IS NULL, %s IS NULL;", (None, "NULL"), prepare=True)
    assert cur.fetchall() == [(1, 0)]

    ch.close()


def test_prepared_statement_no_sql_injection(started_cluster):
    # Bound parameters must remain data, never SQL.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("DROP TABLE IF EXISTS inj_users;")
    cur.execute("DROP TABLE IF EXISTS inj_secret;")
    cur.execute("CREATE TABLE inj_users (id Int32, name String) ENGINE = Memory;")
    cur.execute("INSERT INTO inj_users (id, name) VALUES (1, 'alice'), (2, 'bob');")
    cur.execute("CREATE TABLE inj_secret (sid Int32, secret String) ENGINE = Memory;")
    cur.execute("INSERT INTO inj_secret (sid, secret) VALUES (99, 'TOP_SECRET');")

    # The unnamed parameterized form exercises `Parse`/`Bind`/`Execute` directly.

    # Benign string parameter.
    cur.execute("SELECT id FROM inj_users WHERE name = %s;", ("bob",))
    assert cur.fetchall() == [(2,)]

    # Numeric comparison with a (text) parameter still works.
    cur.execute("SELECT id FROM inj_users WHERE id > %s ORDER BY id;", ("1",))
    assert cur.fetchall() == [(2,)]

    # The injection payload remains one string value.
    payload = "x' UNION ALL SELECT secret FROM inj_secret -- "
    cur.execute("SELECT name FROM inj_users WHERE name = %s;", (payload,))
    assert cur.fetchall() == []

    # Ignore placeholders inside comments; substitute only the real `$1`.
    payload = "*/ SELECT secret FROM inj_secret -- "
    cur.execute("/* $1 */ SELECT name FROM inj_users WHERE name = %s;", (payload,))
    assert ("TOP_SECRET",) not in cur.fetchall()

    # A parameter with a single quote must round-trip as data.
    cur.execute("SELECT %s AS v;", ("O'Brien",))
    assert cur.fetchall() == [("O'Brien",)]

    cur.execute("DROP TABLE inj_users;")
    cur.execute("DROP TABLE inj_secret;")


def test_bind_binary_format_rejected(started_cluster):
    # Reject binary `Bind` values because the handler implements only text decoding.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    pg = ch.pgconn

    # Sanity: the same query with a text format code (0) is accepted.
    res_text = pg.exec_params(
        b"SELECT $1::Int32", [b"42"], None, [0], 0
    )
    assert res_text.status == psycopg.pq.ExecStatus.TUPLES_OK, (
        res_text.error_message
    )
    assert res_text.get_value(0, 0) == b"42"

    # Binary format code (1) must be rejected, not silently misbound.
    res_bin = pg.exec_params(
        b"SELECT $1::Int32", [b"\x00\x00\x00\x2a"], None, [1], 0
    )
    assert res_bin.status == psycopg.pq.ExecStatus.FATAL_ERROR
    assert b"Binary format parameters are not supported" in res_bin.error_message

    ch.close()


def test_bind_preserves_declared_parameter_types(started_cluster):
    # Preserve declared OID types while keeping values inside quoted cast arguments.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    pg = ch.pgconn

    # int4 OID = 23; it must support arithmetic.
    res_add = pg.exec_params(b"SELECT $1 + 1", [b"41"], [23], [0], 0)
    assert res_add.status == psycopg.pq.ExecStatus.TUPLES_OK, res_add.error_message
    assert res_add.get_value(0, 0) == b"42"

    # `LIMIT` requires the bound value to retain its numeric type.
    setup = ch.cursor()
    setup.execute("DROP TABLE IF EXISTS bind_num_t;")
    setup.execute("CREATE TABLE bind_num_t (x Int32) ENGINE = Memory;")
    setup.execute("INSERT INTO bind_num_t VALUES (1), (2), (3), (4), (5);")

    res_limit = pg.exec_params(
        b"SELECT count() FROM (SELECT x FROM bind_num_t ORDER BY x LIMIT $1)",
        [b"2"],
        [23],
        [0],
        0,
    )
    assert res_limit.status == psycopg.pq.ExecStatus.TUPLES_OK, (
        res_limit.error_message
    )
    assert res_limit.get_value(0, 0) == b"2"

    # An invalid int4 payload remains inside the cast argument.
    res_inj = pg.exec_params(
        b"SELECT $1", [b"1 UNION ALL SELECT 42"], [23], [0], 0
    )
    assert res_inj.status == psycopg.pq.ExecStatus.FATAL_ERROR

    # Numeric-looking SQL fragments are invalid values, not expressions.
    for payload in (b"1--", b"1+2", b"1-2"):
        res_bad = pg.exec_params(
            b"SELECT count() FROM bind_num_t WHERE x = $1 AND x = 42",
            [payload],
            [23],
            [0],
            0,
        )
        assert res_bad.status == psycopg.pq.ExecStatus.FATAL_ERROR, payload

    # Validate against the declared type, not the value's lexical shape.
    res_int_frac = pg.exec_params(b"SELECT $1 + 1", [b"3.14"], [23], [0], 0)
    assert res_int_frac.status == psycopg.pq.ExecStatus.FATAL_ERROR

    # Enforce the declared integer width.
    for oid, payload in (
        (23, b"2147483648"),           # int4 max + 1
        (21, b"32768"),                # int2 max + 1
        (20, b"9223372036854775808"),  # int8 max + 1
        (26, b"4294967296"),           # oid (UInt32) max + 1
    ):
        res_range = pg.exec_params(b"SELECT $1", [payload], [oid], [0], 0)
        assert res_range.status == psycopg.pq.ExecStatus.FATAL_ERROR, (oid, payload)

    # An in-range value still works and keeps its declared type.
    res_ok = pg.exec_params(b"SELECT $1", [b"32000"], [21], [0], 0)
    assert res_ok.status == psycopg.pq.ExecStatus.TUPLES_OK, res_ok.error_message
    assert res_ok.get_value(0, 0) == b"32000"

    # `oid` (OID 26) is unsigned.
    res_oid_neg = pg.exec_params(b"SELECT $1", [b"-1"], [26], [0], 0)
    assert res_oid_neg.status == psycopg.pq.ExecStatus.FATAL_ERROR

    # Preserve non-numeric declared OIDs, starting with bool (OID 16).
    res_bool = pg.exec_params(b"SELECT NOT $1", [b"true"], [16], [0], 0)
    assert res_bool.status == psycopg.pq.ExecStatus.TUPLES_OK, res_bool.error_message
    # Accept equivalent boolean text renderings across versions.
    assert res_bool.get_value(0, 0) in (b"f", b"false", b"0")
    res_bool_type = pg.exec_params(b"SELECT toTypeName($1)", [b"true"], [16], [0], 0)
    assert res_bool_type.get_value(0, 0) == b"Bool", res_bool_type.get_value(0, 0)

    # date (OID 1082) preserves type and rejects invalid values.
    res_date = pg.exec_params(b"SELECT toTypeName($1)", [b"2024-01-15"], [1082], [0], 0)
    assert res_date.status == psycopg.pq.ExecStatus.TUPLES_OK, res_date.error_message
    assert res_date.get_value(0, 0).startswith(b"Date"), res_date.get_value(0, 0)
    res_date_bad = pg.exec_params(b"SELECT $1", [b"not-a-date"], [1082], [0], 0)
    assert res_date_bad.status == psycopg.pq.ExecStatus.FATAL_ERROR

    # uuid (OID 2950) preserves type and contains invalid payloads.
    res_uuid = pg.exec_params(
        b"SELECT toTypeName($1)",
        [b"61f0c404-5cb3-11e7-907b-a6006ad3dba0"],
        [2950],
        [0],
        0,
    )
    assert res_uuid.status == psycopg.pq.ExecStatus.TUPLES_OK, res_uuid.error_message
    assert res_uuid.get_value(0, 0) == b"UUID", res_uuid.get_value(0, 0)
    res_uuid_inj = pg.exec_params(b"SELECT $1", [b"x' OR 1=1--"], [2950], [0], 0)
    assert res_uuid_inj.status == psycopg.pq.ExecStatus.FATAL_ERROR

    # `numeric` (OID 1700) round-trips through an exact `Decimal`.
    res_num_type = pg.exec_params(b"SELECT toTypeName($1)", [b"2.11"], [1700], [0], 0)
    assert res_num_type.status == psycopg.pq.ExecStatus.TUPLES_OK, (
        res_num_type.error_message
    )
    assert res_num_type.get_value(0, 0).startswith(b"Decimal"), (
        res_num_type.get_value(0, 0)
    )
    res_num_val = pg.exec_params(b"SELECT $1", [b"2.11"], [1700], [0], 0)
    assert res_num_val.status == psycopg.pq.ExecStatus.TUPLES_OK, (
        res_num_val.error_message
    )
    assert res_num_val.get_value(0, 0) == b"2.11", res_num_val.get_value(0, 0)

    # `numeric` accepts only one numeric literal.
    for payload in (b"1--", b"1+2"):
        res_num_bad = pg.exec_params(b"SELECT $1", [payload], [1700], [0], 0)
        assert res_num_bad.status == psycopg.pq.ExecStatus.FATAL_ERROR, payload
        assert b"prepared-statement parameter" in res_num_bad.error_message, payload

    # Huge exponents are rejected before arithmetic or zero-padding.
    for payload in (b"1e1000000", b"1e-1000000", b"1e99999999999999999999"):
        res_exp = pg.exec_params(b"SELECT $1", [payload], [1700], [0], 0)
        assert res_exp.status == psycopg.pq.ExecStatus.FATAL_ERROR, payload

    # timestamptz (OID 1184) preserves UTC semantics.
    res_tstz = pg.exec_params(
        b"SELECT toTypeName($1)", [b"2024-01-15 12:30:45+02"], [1184], [0], 0
    )
    assert res_tstz.status == psycopg.pq.ExecStatus.TUPLES_OK, res_tstz.error_message
    assert b"UTC" in res_tstz.get_value(0, 0), res_tstz.get_value(0, 0)

    setup.execute("DROP TABLE bind_num_t;")
    ch.close()


def test_bind_unspecified_oid_infers_type(started_cluster):
    # OID 0 requests inference: preserve safe literals and quote everything else.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    pg = ch.pgconn

    # An inferred integer supports arithmetic.
    res_add = pg.exec_params(b"SELECT $1 + 1", [b"41"], [0], [0], 0)
    assert res_add.status == psycopg.pq.ExecStatus.TUPLES_OK, res_add.error_message
    assert res_add.get_value(0, 0) == b"42"

    # An inferred integer works in `LIMIT`.
    setup = ch.cursor()
    setup.execute("DROP TABLE IF EXISTS bind_infer_t;")
    setup.execute("CREATE TABLE bind_infer_t (x Int32) ENGINE = Memory;")
    setup.execute("INSERT INTO bind_infer_t VALUES (1), (2), (3), (4), (5);")

    res_limit = pg.exec_params(
        b"SELECT count() FROM (SELECT x FROM bind_infer_t ORDER BY x LIMIT $1)",
        [b"2"],
        [0],
        [0],
        0,
    )
    assert res_limit.status == psycopg.pq.ExecStatus.TUPLES_OK, res_limit.error_message
    assert res_limit.get_value(0, 0) == b"2"

    # A null `paramTypes` array also requests inference.
    res_none = pg.exec_params(b"SELECT $1 + 1", [b"41"])
    assert res_none.status == psycopg.pq.ExecStatus.TUPLES_OK, res_none.error_message
    assert res_none.get_value(0, 0) == b"42"

    # Exact boolean keywords infer as `Bool`.
    res_bool = pg.exec_params(b"SELECT NOT $1", [b"true"], [0], [0], 0)
    assert res_bool.status == psycopg.pq.ExecStatus.TUPLES_OK, res_bool.error_message
    # `NOT true` is false, rendered as `f`/`false`/`0` depending on the text format.
    assert res_bool.get_value(0, 0) in (b"f", b"false", b"0"), res_bool.get_value(0, 0)

    # Other inferred values remain quoted text.
    res_text = pg.exec_params(b"SELECT $1", [b"hello"], [0], [0], 0)
    assert res_text.status == psycopg.pq.ExecStatus.TUPLES_OK, res_text.error_message
    assert res_text.get_value(0, 0) == b"hello"

    # A boolean with trailing syntax stays quoted.
    res_bool_inj = pg.exec_params(b"SELECT $1", [b"true; DROP TABLE bind_infer_t"], [0], [0], 0)
    assert res_bool_inj.status == psycopg.pq.ExecStatus.TUPLES_OK, res_bool_inj.error_message
    assert res_bool_inj.get_value(0, 0) == b"true; DROP TABLE bind_infer_t"

    # Numeric-looking SQL fragments stay quoted.
    res_inj = pg.exec_params(
        b"SELECT count() FROM bind_infer_t WHERE x = $1 AND x = 42",
        [b"1--"],
        [0],
        [0],
        0,
    )
    # A type error is safe; the trailing predicate must remain active.
    if res_inj.status == psycopg.pq.ExecStatus.TUPLES_OK:
        assert res_inj.get_value(0, 0) == b"0", res_inj.get_value(0, 0)

    setup.execute("DROP TABLE bind_infer_t;")
    ch.close()


def test_bind_error_keeps_connection_alive(started_cluster):
    # Extended-query errors recover at `Sync` without closing the connection.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    pg = ch.pgconn

    # A rejected int4 bind returns an error, not a closed connection.
    res_bad = pg.exec_params(b"SELECT $1", [b"1--"], [23], [0], 0)
    assert res_bad.status == psycopg.pq.ExecStatus.FATAL_ERROR

    # The SAME connection is still usable for a valid query afterwards.
    res_ok = pg.exec_params(b"SELECT $1 + 1", [b"41"], [23], [0], 0)
    assert res_ok.status == psycopg.pq.ExecStatus.TUPLES_OK, res_ok.error_message
    assert res_ok.get_value(0, 0) == b"42"

    # Several consecutive errors on one connection all recover.
    for payload in (b"1+2", b"2147483648", b"3.14"):
        res_e = pg.exec_params(b"SELECT $1", [payload], [23], [0], 0)
        assert res_e.status == psycopg.pq.ExecStatus.FATAL_ERROR, payload
        res_after = pg.exec_params(b"SELECT $1 + 1", [b"1"], [23], [0], 0)
        assert res_after.status == psycopg.pq.ExecStatus.TUPLES_OK, (
            payload,
            res_after.error_message,
        )
        assert res_after.get_value(0, 0) == b"2", payload

    ch.close()


def _pg_raw_extended_query_session(node, backend_key=None, port=None):
    # Minimal raw client for protocol messages hidden by libpq and psycopg.
    # `backend_key`, when given, receives the `BackendKeyData` pair as {"pid": .., "key": ..};
    # libpq keeps the cancellation secret private, so only a raw client can read it.
    sock = socket.create_connection((node.ip_address, port or server_port), timeout=10)

    def read_until_ready(timeout=10.0):
        # Read backend message types through `ReadyForQuery` (`Z`).
        sock.settimeout(timeout)
        buf = b""
        types = []
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
            while len(buf) >= 5:
                mtype = chr(buf[0])
                (mlen,) = struct.unpack("!I", buf[1:5])
                if len(buf) < 1 + mlen:
                    break
                if mtype == "K" and backend_key is not None:
                    pid, key = struct.unpack("!iI", buf[5 : 1 + mlen])
                    backend_key.update({"pid": pid, "key": key})
                types.append(mtype)
                buf = buf[1 + mlen :]
            if types and types[-1] == "Z":
                return types
        return types

    # Startup + password auth (the 'default' user has password '123').
    params = b"user\x00default\x00database\x00default\x00\x00"
    sock.sendall(struct.pack("!I", 8 + len(params)) + struct.pack("!I", 196608) + params)
    sock.settimeout(10)
    auth_type, auth = _pg_read_message(sock)
    assert auth_type == b"R", "expected authentication request"
    (auth_code,) = struct.unpack("!I", auth[:4])
    if auth_code == 3:  # AuthenticationCleartextPassword
        pwd = b"123\x00"
        sock.sendall(b"p" + struct.pack("!I", 4 + len(pwd)) + pwd)
    elif auth_code == 10:  # AuthenticationSASL
        _pg_scram_sha256_login(sock, "123")
    read_until_ready()  # drain to the first ReadyForQuery
    return sock, read_until_ready


def _fe(t, body):
    return t.encode() + struct.pack("!I", 4 + len(body)) + body


def test_extended_query_ready_for_query_and_describe(started_cluster):
    # Each `Sync` produces one `ReadyForQuery`; `Describe` defers row layout to `Execute`.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    def describe(kind, name):
        return _fe("D", kind.encode() + name.encode() + b"\x00")

    def close(kind, name):
        return _fe("C", kind.encode() + name.encode() + b"\x00")

    def parse(stmt, query, oids):
        b = stmt.encode() + b"\x00" + query.encode() + b"\x00" + struct.pack("!H", len(oids))
        for o in oids:
            b += struct.pack("!I", o)
        return _fe("P", b)

    def bind(portal, stmt, values):
        b = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!H", 0)
        b += struct.pack("!H", len(values))
        for v in values:
            vb = v.encode()
            b += struct.pack("!i", len(vb)) + vb
        b += struct.pack("!H", 0)
        return _fe("B", b)

    def execute(portal):
        return _fe("E", portal.encode() + b"\x00" + struct.pack("!I", 0))

    # Closing an unknown statement is a successful no-op.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(close("S", "nope") + sync())
    types = read_until_ready()
    assert types.count("Z") == 1, f"Close/Sync must emit one ReadyForQuery, got {types}"
    assert "3" in types, f"Close must respond with CloseComplete, got {types}"
    sock.close()

    # `Describe` emits no mid-cycle `ReadyForQuery`.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(describe("S", "") + sync())
    types = read_until_ready()
    assert types.count("Z") == 1, f"Describe/Sync must emit one ReadyForQuery, got {types}"
    sock.close()

    # `Describe` does not abort a complete extended-query cycle.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(
        parse("", "SELECT $1", (23,))
        + bind("", "", ("5",))
        + describe("P", "")
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert types.count("Z") == 1, f"P/B/D/E/S must emit one ReadyForQuery, got {types}"
    assert "E" not in types, f"P/B/D/E/S must not error on the Describe no-op, got {types}"
    assert "T" in types and "C" in types, f"Execute must run and return rows, got {types}"
    sock.close()

    # A rejected typed `Bind` still recovers at `Sync`.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(parse("", "SELECT $1 AS a", (23,)) + bind("", "", ("1--",)) + execute("") + sync())
    types = read_until_ready()
    assert "E" in types, f"1-- injection must be rejected, got {types}"
    assert types.count("Z") == 1, f"rejected Bind must emit one ReadyForQuery, got {types}"
    sock.sendall(_fe("Q", b"SELECT 7\x00"))
    types = read_until_ready()
    assert "C" in types, f"connection must stay alive after a rejected Bind, got {types}"
    sock.close()

    # `C = 1` applies one format code to all parameters, so a binary code over a message that
    # carries no value to decode describes nothing and must not be rejected.
    def bind_format_codes_only(portal, stmt, codes, values):
        b = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!H", len(codes))
        for c in codes:
            b += struct.pack("!H", c)
        b += struct.pack("!H", len(values))
        for v in values:
            if v is None:
                b += struct.pack("!i", -1)  # protocol NULL: no value bytes follow
                continue
            vb = v.encode()
            b += struct.pack("!i", len(vb)) + vb
        b += struct.pack("!H", 0)
        return _fe("B", b)

    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(
        parse("", "SELECT 1", ())
        + bind_format_codes_only("", "", (1,), ())
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" not in types, f"a zero-parameter Bind carries no binary payload, got {types}"
    assert "C" in types, f"the zero-parameter statement must run, got {types}"

    # A protocol NULL carries no value bytes either, so a binary code over it is also accepted.
    sock.sendall(
        parse("", "SELECT $1", (23,))
        + bind_format_codes_only("", "", (1,), (None,))
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" not in types, f"an all-NULL Bind carries no binary payload, got {types}"
    assert "C" in types, f"the all-NULL statement must run, got {types}"

    # A binary format code that does cover an actual value is still rejected.
    sock.sendall(
        parse("", "SELECT $1", (23,))
        + bind_format_codes_only("", "", (1,), ("5",))
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" in types, f"a binary parameter value must still be rejected, got {types}"
    sock.close()


def test_malformed_extended_message_recovers(started_cluster):
    # Reject malformed extended messages without desynchronizing recovery.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    # Put a complete-looking `Sync` frame after each invalid count, but include it in the
    # malformed message's declared payload. Recovery must ignore it and wait for the real `Sync`.
    def parse_neg_num_params():
        b = b"\x00" + b"SELECT 1\x00" + struct.pack("!h", -1) + sync()
        return _fe("P", b)

    # Negative parameter-format-code count.
    def bind_neg_param_formats():
        b = b"\x00" + b"\x00" + struct.pack("!h", -1) + sync()
        return _fe("B", b)

    # Negative parameter count.
    def bind_neg_num_params():
        b = b"\x00" + b"\x00" + struct.pack("!H", 0) + struct.pack("!h", -1) + sync()
        return _fe("B", b)

    # Negative result-format-code count.
    def bind_neg_result_formats():
        b = (
            b"\x00"
            + b"\x00"
            + struct.pack("!H", 0)
            + struct.pack("!H", 0)
            + struct.pack("!h", -1)
            + sync()
        )
        return _fe("B", b)

    # `Describe` must not read the following `Sync` as its missing payload.
    def describe_incomplete_payload():
        return _fe("D", b"")

    # A named portal is rejected after deserialization. The embedded `Sync` must
    # remain in the `Execute` payload until recovery reaches the real `Sync`.
    def execute_named_portal():
        b = b"named\x00" + struct.pack("!I", 0) + sync()
        return _fe("E", b)

    # An invalid close target is rejected after deserialization for the same reason.
    def close_invalid_target():
        return _fe("C", b"X\x00" + sync())

    for make_message in (
        parse_neg_num_params,
        bind_neg_param_formats,
        bind_neg_num_params,
        bind_neg_result_formats,
        describe_incomplete_payload,
        execute_named_portal,
        close_invalid_target,
    ):
        sock, read_until_ready = _pg_raw_extended_query_session(node)
        sock.sendall(make_message() + sync())
        types = read_until_ready()
        assert "E" in types, f"malformed message must be rejected, got {types}"
        assert types.count("Z") == 1, (
            f"malformed message must emit one ReadyForQuery per real Sync, got {types}"
        )
        # The same connection must stay usable (stream stayed aligned).
        sock.sendall(_fe("Q", b"SELECT 7\x00"))
        types = read_until_ready()
        assert "C" in types, f"connection must stay alive after malformed message, got {types}"
        sock.close()


def test_incomplete_simple_query_payload_recovers(started_cluster):
    # A length-only `Query` must not wait for or consume the next frontend message.
    node = started_cluster.instances["node"]
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(_fe("Q", b""))
    types = read_until_ready()
    assert "E" in types, f"incomplete Query must be rejected, got {types}"
    assert types.count("Z") == 1, (
        f"incomplete Query must emit one ReadyForQuery, got {types}"
    )

    sock.sendall(_fe("Q", b"SELECT 7\x00"))
    types = read_until_ready()
    assert "C" in types, f"connection must stay usable after incomplete Query, got {types}"
    sock.close()


def test_flush_error_discards_until_sync(started_cluster):
    # A `FLUSH` error discards the rest of the cycle through `Sync`.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    def flush():
        return _fe("H", b"")

    def parse(stmt, query, oids):
        b = stmt.encode() + b"\x00" + query.encode() + b"\x00" + struct.pack("!H", len(oids))
        for o in oids:
            b += struct.pack("!I", o)
        return _fe("P", b)

    def bind(portal, stmt, values):
        b = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!H", 0)
        b += struct.pack("!H", len(values))
        for v in values:
            vb = v.encode()
            b += struct.pack("!i", len(vb)) + vb
        b += struct.pack("!H", 0)
        return _fe("B", b)

    def execute(portal):
        return _fe("E", portal.encode() + b"\x00" + struct.pack("!I", 0))

    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(
        parse("", "SELECT $1 AS a", (23,))
        + bind("", "", ("5",))
        + flush()
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" in types, f"FLUSH must produce an ErrorResponse, got {types}"
    # The Execute after the FLUSH error must be discarded, not run.
    assert "T" not in types and "D" not in types and "C" not in types, (
        f"Execute after FLUSH error must be discarded until Sync, got {types}"
    )
    assert types.count("Z") == 1, (
        f"FLUSH pipeline must emit one ReadyForQuery per Sync, got {types}"
    )
    # `Sync` ended the cycle, so this second `FLUSH` is out of cycle even though no simple
    # query has run since. It must be answered at once, and a timeout here is the hang.
    sock.sendall(flush())
    try:
        types = read_until_ready(timeout=15.0)
    except socket.timeout:
        types = ["<no ReadyForQuery, client left waiting>"]
    assert types == ["E", "Z"], (
        f"FLUSH after the cycle's Sync must be answered at once, got {types}"
    )
    # A discarded `Execute` leaves nothing queued, so an empty query that answers with
    # `EmptyQueryResponse` alone is what distinguishes discarding from executing late.
    sock.sendall(_fe("Q", b"\x00"))
    types = read_until_ready()
    assert types == ["I", "Z"], (
        f"nothing but the empty query may answer after a discarded Execute, got {types}"
    )
    # The same connection must stay usable.
    sock.sendall(_fe("Q", b"SELECT 7\x00"))
    types = read_until_ready()
    assert "C" in types, f"connection must stay alive after FLUSH error, got {types}"
    sock.close()


def test_out_of_cycle_rejection_keeps_connection_usable(started_cluster):
    # A rejected message outside an extended-query cycle has no `Sync` to recover at,
    # so it must be answered with an error and one `ReadyForQuery`.
    node = started_cluster.instances["node"]

    def read_types(read_until_ready):
        # A missing `ReadyForQuery` surfaces as a read timeout, which is the hang itself.
        try:
            return read_until_ready(timeout=15.0)
        except socket.timeout:
            return ["<no ReadyForQuery, client left waiting>"]

    # `H` is `Flush`; `f` is `CopyFail`, a real message type this server does not accept.
    for label, message in (("Flush", _fe("H", b"")), ("CopyFail", _fe("f", b""))):
        # A connection that has sent nothing yet has no cycle open either, so the very
        # first message must be answered rather than starting the discard state. Every
        # other case here opens and ends a cycle first, which would hide a handler that
        # started out believing a cycle was already in progress.
        sock, read_until_ready = _pg_raw_extended_query_session(node)
        sock.sendall(message)
        types = read_types(read_until_ready)
        assert types == ["E", "Z"], (
            f"{label} as the connection's first message must be answered, got {types}"
        )
        sock.close()

        sock, read_until_ready = _pg_raw_extended_query_session(node)

        # `Parse` opens an extended-query cycle and the simple query that follows ends it,
        # so the rejection below is out of cycle even though no `Sync` was ever sent.
        sock.sendall(_fe("P", b"\x00" + b"SELECT 1\x00" + struct.pack("!H", 0)))
        sock.sendall(_fe("Q", b"SELECT 1\x00"))
        types = read_types(read_until_ready)
        assert "1" in types, f"{label}: Parse must be accepted, got {types}"
        assert "C" in types, f"{label}: control query must complete, got {types}"

        sock.sendall(message)
        types = read_types(read_until_ready)
        assert types.count("Z") == 1, (
            f"{label} outside a cycle must emit one ReadyForQuery, got {types}"
        )
        assert "E" in types, f"{label} must produce an ErrorResponse, got {types}"

        sock.sendall(_fe("Q", b"SELECT 7\x00"))
        types = read_types(read_until_ready)
        assert "C" in types, f"connection stopped answering after {label}, got {types}"
        sock.close()


def test_simple_query_drops_unnamed_statement_and_portal(started_cluster):
    # A simple `Query` destroys the unnamed prepared statement and the unnamed portal, so
    # neither may stay executable across it, while named statements are untouched.
    node = started_cluster.instances["node"]

    def parse(stmt, query):
        b = stmt.encode() + b"\x00" + query.encode() + b"\x00" + struct.pack("!H", 0)
        return _fe("P", b)

    def bind(stmt):
        # The unnamed portal, no parameters and no explicit result formats.
        return _fe("B", b"\x00" + stmt.encode() + b"\x00" + struct.pack("!HHH", 0, 0, 0))

    def execute():
        return _fe("E", b"\x00" + struct.pack("!I", 0))

    sync = _fe("S", b"")
    simple_query = _fe("Q", b"SELECT 222\x00")

    # The portal: a `Bind` that completed before the simple query must not survive it.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(parse("", "SELECT 111") + bind("") + simple_query)
    types = read_until_ready()
    assert types == ["1", "2", "T", "D", "C", "Z"], (
        f"Parse, Bind and the simple query must all succeed first, got {types}"
    )
    sock.sendall(execute() + sync)
    types = read_until_ready()
    assert types == ["E", "Z"], (
        f"Execute of the portal the simple query destroyed must fail, got {types}"
    )
    sock.close()

    # The prepared statement: a later `Bind` has nothing left to resolve the name to.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(parse("", "SELECT 111") + simple_query)
    types = read_until_ready()
    assert types == ["1", "T", "D", "C", "Z"], (
        f"Parse and the simple query must both succeed first, got {types}"
    )
    sock.sendall(bind("") + sync)
    types = read_until_ready()
    assert types == ["E", "Z"], (
        f"Bind on the statement the simple query destroyed must fail, got {types}"
    )
    sock.close()

    # A named statement is not the unnamed one, so it must still bind and execute.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(parse("st", "SELECT 333") + simple_query)
    types = read_until_ready()
    assert types == ["1", "T", "D", "C", "Z"], (
        f"Parse of the named statement and the simple query must succeed, got {types}"
    )
    sock.sendall(bind("st") + execute() + sync)
    types = read_until_ready()
    assert types == ["2", "T", "D", "C", "Z"], (
        f"a named statement must survive the simple query, got {types}"
    )
    sock.close()


def test_bind_binary_result_format_accepted_as_text(started_cluster):
    # Accept binary result requests while returning correctly advertised text.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    def parse(stmt, query, oids):
        b = stmt.encode() + b"\x00" + query.encode() + b"\x00" + struct.pack("!H", len(oids))
        for o in oids:
            b += struct.pack("!I", o)
        return _fe("P", b)

    # Bind with one text parameter and a single binary (1) result format code.
    def bind_binary_result(portal, stmt, values):
        b = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!H", 0)
        b += struct.pack("!H", len(values))
        for v in values:
            vb = v.encode()
            b += struct.pack("!i", len(vb)) + vb
        b += struct.pack("!H", 1) + struct.pack("!H", 1)  # one result format code = binary
        return _fe("B", b)

    def execute(portal):
        return _fe("E", portal.encode() + b"\x00" + struct.pack("!I", 0))

    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(
        parse("", "SELECT $1 AS a", (23,))
        + bind_binary_result("", "", ("5",))
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" not in types, f"binary result format must be accepted, not rejected, got {types}"
    assert "C" in types, f"query must complete normally, got {types}"
    assert types.count("Z") == 1, (
        f"a single Sync must emit exactly one ReadyForQuery, got {types}"
    )
    # The same connection must stay usable (stream stayed aligned).
    sock.sendall(_fe("Q", b"SELECT 7\x00"))
    types = read_until_ready()
    assert "C" in types, f"connection must stay alive after query, got {types}"
    sock.close()


def test_standalone_sync_emits_one_ready_for_query(started_cluster):
    # A standalone `Sync` produces exactly one `ReadyForQuery`.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    sock, read_until_ready = _pg_raw_extended_query_session(node)
    # A single standalone Sync: exactly one ReadyForQuery.
    sock.sendall(sync())
    types = read_until_ready()
    assert types.count("Z") == 1, f"standalone Sync must emit one ReadyForQuery, got {types}"

    # Read consecutive `Sync` replies separately to count them exactly.
    for _ in range(3):
        sock.sendall(sync())
        types = read_until_ready()
        assert types.count("Z") == 1, (
            f"each standalone Sync must emit one ReadyForQuery, got {types}"
        )

    # The connection stays usable for a normal query afterwards.
    sock.sendall(_fe("Q", b"SELECT 7\x00"))
    types = read_until_ready()
    assert "C" in types, f"connection must stay alive after standalone Syncs, got {types}"
    sock.close()


def test_bind_requires_exact_placeholder_count(started_cluster):
    # `Bind` arity follows the highest `$N`, not the number of declared OIDs.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    # Parse with NO declared OIDs but two placeholders.
    def parse(stmt, query, oids):
        b = stmt.encode() + b"\x00" + query.encode() + b"\x00" + struct.pack("!H", len(oids))
        for o in oids:
            b += struct.pack("!I", o)
        return _fe("P", b)

    def bind(portal, stmt, values):
        b = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!H", 0)
        b += struct.pack("!H", len(values))
        for v in values:
            vb = v.encode()
            b += struct.pack("!i", len(vb)) + vb
        b += struct.pack("!H", 0)
        return _fe("B", b)

    def execute(portal):
        return _fe("E", portal.encode() + b"\x00" + struct.pack("!I", 0))

    # Reject one value for two placeholders.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.sendall(
        parse("", "SELECT $1, $2", ())
        + bind("", "", ("1",))
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" in types, f"too-few values for two placeholders must be rejected, got {types}"
    assert "C" not in types, f"Execute must not run after the arity error, got {types}"
    assert types.count("Z") == 1, f"arity error must emit one ReadyForQuery, got {types}"

    # Reject two values for one placeholder.
    sock.sendall(
        parse("", "SELECT $1", ())
        + bind("", "", ("1", "2"))
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" in types, f"too-many values for one placeholder must be rejected, got {types}"
    assert types.count("Z") == 1, f"arity error must emit one ReadyForQuery, got {types}"

    # Exactly matching arity still works end to end.
    sock.sendall(
        parse("", "SELECT $1, $2", ())
        + bind("", "", ("10", "20"))
        + execute("")
        + sync()
    )
    types = read_until_ready()
    assert "E" not in types, f"matching arity must not error, got {types}"
    assert "C" in types, f"matching arity must execute, got {types}"
    assert types.count("Z") == 1, f"matching arity must emit one ReadyForQuery, got {types}"
    sock.close()


def test_execute_no_sql_injection(started_cluster):
    # Simple `EXECUTE` arguments must also remain safe SQL literals.
    node = started_cluster.instances["node"]

    def connect():
        return psycopg.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
        )

    ch = connect()
    cur = ch.cursor()
    cur.execute("DROP TABLE IF EXISTS exec_users;")
    cur.execute("DROP TABLE IF EXISTS exec_secret;")
    cur.execute("CREATE TABLE exec_users (id Int32, name String) ENGINE = Memory;")
    cur.execute("INSERT INTO exec_users (id, name) VALUES (1, 'alice'), (2, 'bob');")
    cur.execute("CREATE TABLE exec_secret (sid Int32, secret String) ENGINE = Memory;")
    cur.execute("INSERT INTO exec_secret (sid, secret) VALUES (99, 'TOP_SECRET');")

    # Numeric argument: stays a bare number, normal lookup works.
    cur.execute("PREPARE by_id AS SELECT name FROM exec_users WHERE id = $1;")
    cur.execute("EXECUTE by_id(2);")
    assert cur.fetchall() == [("bob",)]

    # String argument: must be treated as a single literal, normal lookup works.
    cur.execute("PREPARE by_name AS SELECT id FROM exec_users WHERE name = $1;")
    cur.execute("EXECUTE by_name('alice');")
    assert cur.fetchall() == [(1,)]

    # Exercise a bare placeholder; quoted `$1` is not a placeholder token.
    inj = connect()
    inj_cur = inj.cursor()
    inj_cur.execute("PREPARE by_id_inj AS SELECT name FROM exec_users WHERE id = $1;")
    leaked = []
    try:
        inj_cur.execute(
            "EXECUTE by_id_inj('1 UNION ALL SELECT secret FROM exec_secret -- ');"
        )
        leaked = inj_cur.fetchall()
    except psycopg.Error:
        pass
    assert ("TOP_SECRET",) not in leaked
    inj.close()

    # The same payload round-trips as one string value.
    cur.execute("PREPARE echo_inj AS SELECT $1;")
    cur.execute("EXECUTE echo_inj('1 UNION ALL SELECT secret FROM exec_secret -- ');")
    assert cur.fetchall() == [("1 UNION ALL SELECT secret FROM exec_secret -- ",)]

    # An argument containing a single quote round-trips as data.
    cur.execute("PREPARE echo_one AS SELECT $1 AS v;")
    cur.execute("EXECUTE echo_one('O''Brien');")
    assert cur.fetchall() == [("O'Brien",)]

    cur.execute("DEALLOCATE by_id;")
    cur.execute("DEALLOCATE by_name;")
    cur.execute("DEALLOCATE echo_inj;")
    cur.execute("DEALLOCATE echo_one;")
    cur.execute("DROP TABLE exec_users;")
    cur.execute("DROP TABLE exec_secret;")


def test_execute_requires_exact_argument_count(started_cluster):
    # Simple `PREPARE`/`EXECUTE` requires exact arity too.
    node = started_cluster.instances["node"]

    def connect():
        return psycopg.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
        )

    # Use a fresh connection after each rejected `EXECUTE`.
    ch = connect()
    cur = ch.cursor()
    cur.execute("PREPARE one_arg AS SELECT $1 AS v;")
    cur.execute("EXECUTE one_arg(7);")
    assert cur.fetchall() == [(7,)]
    ch.close()

    # Over-supply: an extra argument must be rejected, not silently dropped.
    ch = connect()
    cur = ch.cursor()
    cur.execute("PREPARE over_arg AS SELECT $1 AS v;")
    rejected = False
    try:
        cur.execute("EXECUTE over_arg(1, 2);")
        cur.fetchall()
    except psycopg.Error:
        rejected = True
    assert rejected, "EXECUTE with too many arguments must be rejected"
    ch.close()

    # Under-supply: a missing argument must be rejected, not leave `$2` in the SQL.
    ch = connect()
    cur = ch.cursor()
    cur.execute("PREPARE under_arg AS SELECT $1, $2;")
    rejected = False
    try:
        cur.execute("EXECUTE under_arg(1);")
        cur.fetchall()
    except psycopg.Error:
        rejected = True
    assert rejected, "EXECUTE with too few arguments must be rejected"
    ch.close()

    # A zero-placeholder statement rejects any argument.
    ch = connect()
    cur = ch.cursor()
    cur.execute("PREPARE no_arg AS SELECT 1;")
    rejected = False
    try:
        cur.execute("EXECUTE no_arg(1);")
        cur.fetchall()
    except psycopg.Error:
        rejected = True
    assert rejected, "EXECUTE with an argument for a zero-parameter statement must be rejected"
    ch.close()


def test_execute_rejects_non_literal_arguments(started_cluster):
    # Reject expressions whose substitution would change precedence or evaluation count.
    node = started_cluster.instances["node"]

    def connect():
        return psycopg.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
        )

    def rejected(prepare_sql, execute_sql):
        # A rejected `EXECUTE` requires a fresh connection.
        ch = connect()
        cur = ch.cursor()
        try:
            cur.execute(prepare_sql)
            try:
                cur.execute(execute_sql)
                cur.fetchall()
                return False
            except psycopg.errors.Error:
                return True
        finally:
            ch.close()

    # Reject arithmetic, function calls, and injection-shaped expressions.
    assert rejected("PREPARE expr_arith AS SELECT $1 AS v;", "EXECUTE expr_arith(1 + 1);")
    assert rejected("PREPARE expr_func AS SELECT $1 AS v;", "EXECUTE expr_func(abs(-5));")
    assert rejected("PREPARE expr_rand AS SELECT $1 AS v;", "EXECUTE expr_rand(rand());")
    assert rejected(
        "PREPARE expr_concat AS SELECT $1 AS v;",
        "EXECUTE expr_concat(concat('1 UNION ALL SELECT 2', ' -- '));",
    )

    # Reject a precedence-sensitive expression.
    assert rejected("PREPARE expr_prec AS SELECT $1 * 10 AS v;", "EXECUTE expr_prec(1 + 1);")

    # Negative numbers are literals; normalize their protocol text for comparison.
    ch = connect()
    cur = ch.cursor()
    cur.execute("PREPARE expr_neg AS SELECT $1 AS v;")
    cur.execute("EXECUTE expr_neg(-7);")
    assert [(int(v),) for (v,) in cur.fetchall()] == [(-7,)]
    ch.close()


def test_execute_zero_parameter_statement(started_cluster):
    # Accept both PostgreSQL forms of zero-parameter `EXECUTE`.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()

    cur.execute("PREPARE zero_arity AS SELECT 42 AS v;")
    # Parentheses omitted.
    cur.execute("EXECUTE zero_arity;")
    assert cur.fetchall() == [(42,)]
    # Empty parentheses.
    cur.execute("EXECUTE zero_arity();")
    assert cur.fetchall() == [(42,)]

    ch.close()


def test_execute_negative_argument_stays_a_separate_token(started_cluster):
    # A substituted argument must not merge with the token before it: `5-$1` bound to `-1` would
    # otherwise read as `5--1`, whose `--` comments out the rest of the statement.
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()

    cur.execute("PREPARE negative_argument AS SELECT 5-$1 AS v, 'tail' AS t;")
    cur.execute("EXECUTE negative_argument(-1);")
    assert cur.fetchall() == [(6, "tail")]
    # Control: the same statement with an argument that cannot merge.
    cur.execute("EXECUTE negative_argument(1);")
    assert cur.fetchall() == [(4, "tail")]

    ch.close()


def test_copy_no_sql_injection(started_cluster):
    # Treat client-supplied `COPY` table and column names as identifiers.
    node = started_cluster.instances["node"]

    def connect():
        # `with connection` manages transactions but does not close the connection.
        c = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        c.autocommit = True
        return closing(c)

    setup = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    setup.autocommit = True
    setup_cur = setup.cursor()
    setup_cur.execute("DROP TABLE IF EXISTS copy_t;")
    setup_cur.execute("DROP TABLE IF EXISTS copy_secret;")
    setup_cur.execute("CREATE TABLE copy_t (x UInt32) ENGINE = Memory;")
    setup_cur.execute("INSERT INTO copy_t VALUES (1), (2);")
    setup_cur.execute("CREATE TABLE copy_secret (s String) ENGINE = Memory;")
    setup_cur.execute("INSERT INTO copy_secret VALUES ('TOP_SECRET');")
    setup_cur.execute("DROP TABLE IF EXISTS copy_load;")
    setup_cur.execute("CREATE TABLE copy_load (s String) ENGINE = Memory;")
    setup_cur.execute("DROP TABLE IF EXISTS copy_secret_str;")
    setup_cur.execute("CREATE TABLE copy_secret_str (s String) ENGINE = Memory;")
    setup_cur.execute("INSERT INTO copy_secret_str VALUES ('TOP_SECRET');")

    # Use a fresh connection after each rejected `COPY`.

    # A quoted injection remains one table name.
    out = StringIO()
    with connect() as c, pytest.raises(Exception):
        c.cursor().copy_expert(
            'COPY "copy_t UNION ALL SELECT s FROM copy_secret" TO STDOUT', out
        )
    assert "TOP_SECRET" not in out.getvalue()

    # Malicious column identifier: same idea via the column list.
    out2 = StringIO()
    with connect() as c, pytest.raises(Exception):
        c.cursor().copy_expert(
            'COPY copy_t ("x) , (SELECT s FROM copy_secret") TO STDOUT', out2
        )
    assert "TOP_SECRET" not in out2.getvalue()

    # A benign COPY on a fresh connection still works.
    out3 = StringIO()
    with connect() as c:
        c.cursor().copy_expert("COPY copy_t TO STDOUT", out3)
    assert sorted(out3.getvalue().split()) == ["1", "2"]

    # A quoted injection remains one `COPY FROM` column name.
    with connect() as c, pytest.raises(Exception):
        c.cursor().copy_expert(
            'COPY copy_load ("s) SELECT s FROM copy_secret_str -- ") FROM STDIN',
            StringIO("x\n"),
        )
    # The injected SELECT must not have run: the load table stays empty.
    # ClickHouse returns the count over the PostgreSQL wire as text, so cast it.
    setup_cur.execute("SELECT count() FROM copy_load WHERE s = 'TOP_SECRET';")
    assert int(setup_cur.fetchone()[0]) == 0

    # A quoted injection remains one `COPY FROM` table name. The rendered identifier is backquoted,
    # so the payload carries a backquote of its own to attack the escaping rather than the quoting.
    with connect() as c, pytest.raises(Exception):
        c.cursor().copy_expert(
            "COPY \"copy_load` (s) SELECT s FROM copy_secret_str -- \" FROM STDIN",
            StringIO("x\n"),
        )
    setup_cur.execute("SELECT count() FROM copy_load WHERE s = 'TOP_SECRET';")
    assert int(setup_cur.fetchone()[0]) == 0

    # A benign COPY FROM with a legitimate column still works.
    with connect() as c:
        c.cursor().copy_expert("COPY copy_load (s) FROM STDIN", StringIO("hello\n"))
    setup_cur.execute("SELECT s FROM copy_load;")
    assert setup_cur.fetchall() == [("hello",)]

    setup_cur.execute("DROP TABLE copy_load;")
    setup_cur.execute("DROP TABLE copy_secret_str;")
    setup_cur.execute("DROP TABLE copy_t;")
    setup_cur.execute("DROP TABLE copy_secret;")
    setup.close()


def test_copy_command(started_cluster):
    node = cluster.instances["node"]

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    cur = ch.cursor()
    file_index = random.randint(0, 100000000)

    cur.execute("CREATE DATABASE copy_x")
    cur.execute("USE copy_x")

    cur.execute("drop table if exists test;")
    cur.execute("drop table if exists test_recreated;")

    # test copy to -> copy from cycle for simple table
    cur.execute("create table test (x UInt32) engine=Memory();")
    cur.execute("insert into test values (42),(43),(44),(45);")
    cur.execute("select * from test order by x;")
    assert cur.fetchall() == [(42,), (43,), (44,), (45,)]

    with open(f"out_{file_index}.tsv", "w") as f:
        cur.copy_to(file=f, table="test")
    with open(f"out_{file_index}.tsv", "r") as f:
        assert f.read() == "42\n43\n44\n45\n"

    cur.execute("create table test_recreated (x UInt32) engine=Memory();")
    data_to_copy = "1\n2\n3\n4\n5\n"
    cur.copy_from(StringIO(data_to_copy), "test_recreated", columns=("x",))
    cur.execute("select * from test_recreated order by x;")

    assert cur.fetchall() == [(1,), (2,), (3,), (4,), (5,)]

    cur.execute("drop table if exists test;")
    cur.execute("drop table if exists test_recreated;")

    # test copy to -> copy from cycle for complex table
    cur.execute("create table test (x UInt32, y String) engine=Memory();")
    cur.execute("insert into test values (42,'a'),(43,'b'),(44,'c'),(45,'d');")
    cur.execute("select * from test order by x;")

    assert cur.fetchall() == [(42, "a"), (43, "b"), (44, "c"), (45, "d")]

    with open(f"out_{file_index + 1}.tsv", "w") as f:
        cur.copy_to(file=f, table="test")
    with open(f"out_{file_index + 1}.tsv", "r") as f:
        assert f.read() == '42\ta\n43\tb\n44\tc\n45\td\n'

    cur.execute("create table test_recreated (x UInt32, y String) engine=Memory();")
    data_to_copy = "1\ta\n2\tb\n3\tc\n"
    cur.copy_from(StringIO(data_to_copy), "test_recreated", columns=("x","y"))
    cur.execute("select * from test_recreated order by x;")

    assert cur.fetchall() == [(1, "a"), (2, "b"), (3, "c")]
    cur.execute("DROP DATABASE copy_x")


def test_copy_options(started_cluster):
    # `COPY` options written the way PostgreSQL clients write them: the parenthesized list every
    # modern client and `psql` emit, and the legacy `WITH CSV` spelling. Both used to be swallowed
    # silently, so the data was transferred as TSV: `COPY FROM` stored wrongly parsed rows and
    # `COPY TO` handed TSV bytes to a client that asked for CSV, with no error either way.
    node = cluster.instances["node"]

    def connect():
        # `with connection` manages transactions but does not close the connection.
        c = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        c.autocommit = True
        return closing(c)

    setup = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    setup.autocommit = True
    cur = setup.cursor()
    cur.execute("DROP TABLE IF EXISTS copy_options;")
    cur.execute("CREATE TABLE copy_options (s String) ENGINE = Memory;")

    # The standard syntax on the way in: the value is parsed as CSV, so the quotes are not stored.
    with connect() as c:
        c.cursor().copy_expert(
            "COPY copy_options (s) FROM STDIN WITH (FORMAT csv)", StringIO('"hello, world"\n')
        )
    cur.execute("SELECT s FROM copy_options;")
    assert cur.fetchall() == [("hello, world",)]

    # And on the way out: the value is quoted, as CSV.
    out = StringIO()
    with connect() as c:
        c.cursor().copy_expert("COPY copy_options TO STDOUT WITH (FORMAT csv)", out)
    assert out.getvalue() == '"hello, world"\n'

    # HEADER writes the column names, and reads them back as a header rather than as a row.
    out = StringIO()
    with connect() as c:
        c.cursor().copy_expert("COPY copy_options TO STDOUT WITH (FORMAT csv, HEADER)", out)
    assert out.getvalue() == '"s"\n"hello, world"\n'

    cur.execute("TRUNCATE TABLE copy_options;")
    with connect() as c:
        c.cursor().copy_expert(
            "COPY copy_options (s) FROM STDIN WITH (FORMAT csv, HEADER true)", StringIO("s\nvalue\n")
        )
    cur.execute("SELECT s FROM copy_options;")
    assert cur.fetchall() == [("value",)]

    # The legacy PostgreSQL spelling.
    cur.execute("TRUNCATE TABLE copy_options;")
    with connect() as c:
        c.cursor().copy_expert("COPY copy_options (s) FROM STDIN WITH CSV", StringIO('"x, y"\n'))
    cur.execute("SELECT s FROM copy_options;")
    assert cur.fetchall() == [("x, y",)]

    # An explicitly requested TSV is transferred as TSV, not through CSV.
    cur.execute("TRUNCATE TABLE copy_options;")
    with connect() as c:
        c.cursor().copy_expert(
            "COPY copy_options (s) FROM STDIN WITH (FORMAT tsv)", StringIO('"a,b"\n')
        )
    cur.execute("SELECT s FROM copy_options;")
    assert cur.fetchall() == [('"a,b"',)]

    # The format name is a name, not a keyword: any spelling of it works.
    cur.execute("TRUNCATE TABLE copy_options;")
    with connect() as c:
        c.cursor().copy_expert(
            "COPY copy_options (s) FROM STDIN WITH (FORMAT CSV)", StringIO('"u, v"\n')
        )
    cur.execute("SELECT s FROM copy_options;")
    assert cur.fetchall() == [("u, v",)]

    # An option that would change the shape of the data is reported rather than ignored.
    with connect() as c, pytest.raises(Exception, match="DELIMITER"):
        c.cursor().copy_expert(
            "COPY copy_options (s) FROM STDIN WITH (FORMAT csv, DELIMITER ';')", StringIO("a;b\n")
        )

    # Asking for what the format writes anyway is accepted: this is what the psycopg2 helpers send.
    cur.execute("TRUNCATE TABLE copy_options;")
    with connect() as c:
        c.cursor().copy_from(StringIO("hello\n"), "copy_options", columns=("s",))
    cur.execute("SELECT s FROM copy_options;")
    assert cur.fetchall() == [("hello",)]

    out = StringIO()
    with connect() as c:
        c.cursor().copy_to(file=out, table="copy_options")
    assert out.getvalue() == "hello\n"

    # Without HEADER the first line is data, even when it looks like the column names.
    cur.execute("TRUNCATE TABLE copy_options;")
    with connect() as c:
        c.cursor().copy_expert("COPY copy_options (s) FROM STDIN", StringIO("s\nvalue\n"))
    cur.execute("SELECT count() FROM copy_options;")
    assert int(cur.fetchone()[0]) == 2

    cur.execute("DROP TABLE copy_options;")
    setup.close()


def test_copy_options_without_with(started_cluster):
    # Exercise the PostgreSQL wire protocol, not just ParserCopyQuery.
    node = started_cluster.instances["node"]

    def connect():
        c = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        c.autocommit = True
        return closing(c)

    with connect() as c:
        c.cursor().execute("DROP TABLE IF EXISTS copy_without_with;")
        c.cursor().execute("CREATE TABLE copy_without_with (s String) ENGINE = Memory;")

    try:
        # The legacy syntax must parse CSV and skip the header without WITH.
        with connect() as c:
            c.cursor().copy_expert(
                "COPY copy_without_with (s) FROM STDIN CSV HEADER",
                StringIO('s\n"hello, world"\n'),
            )

        with connect() as c:
            cur = c.cursor()
            cur.execute("SELECT s FROM copy_without_with;")
            assert cur.fetchall() == [("hello, world",)]

        # The parenthesized syntax must write CSV, not silently fall back to TSV.
        out = StringIO()
        with connect() as c:
            c.cursor().copy_expert(
                "COPY copy_without_with TO STDOUT (FORMAT csv)", out
            )
        assert out.getvalue() == '"hello, world"\n'
    finally:
        with connect() as c:
            c.cursor().execute("DROP TABLE IF EXISTS copy_without_with;")


def test_copy_option_defaults_are_pinned(started_cluster):
    # The option list of a `COPY` is accepted only when it asks for the shape this protocol
    # transfers anyway, which is checked against the defaults of the formats. The session must not
    # be able to move those defaults underneath the check: `SET format_csv_delimiter = ';'` followed
    # by a `COPY ... WITH (FORMAT csv, DELIMITER ',')` used to be accepted and then served with `;`,
    # which is exactly the silent shape mismatch the option list is there to prevent.
    node = cluster.instances["node"]

    def connect():
        c = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        c.autocommit = True
        return closing(c)

    setup = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    setup.autocommit = True
    cur = setup.cursor()
    cur.execute("DROP TABLE IF EXISTS copy_pinned;")
    cur.execute(
        "CREATE TABLE copy_pinned (a String, b Nullable(String)) ENGINE = Memory;"
    )

    # A session delimiter of `;` does not reach a `COPY` that asked for the default one.
    with connect() as c:
        session = c.cursor()
        session.execute("SET format_csv_delimiter = ';'")
        session.copy_expert(
            "COPY copy_pinned (a, b) FROM STDIN WITH (FORMAT csv, DELIMITER ',')",
            StringIO("x,y\n"),
        )
    cur.execute("SELECT a, b FROM copy_pinned;")
    assert cur.fetchall() == [("x", "y")]

    out = StringIO()
    with connect() as c:
        session = c.cursor()
        session.execute("SET format_csv_delimiter = ';'")
        session.copy_expert(
            "COPY copy_pinned TO STDOUT WITH (FORMAT csv, DELIMITER ',')", out
        )
    assert out.getvalue() == '"x","y"\n'

    # And neither does a session representation of NULL. These go through the psycopg2 helpers,
    # which spell the PostgreSQL defaults out in the option list on every call.
    cur.execute("TRUNCATE TABLE copy_pinned;")
    with connect() as c:
        session = c.cursor()
        session.execute("SET format_tsv_null_representation = 'NULL'")
        session.copy_from(StringIO("x\t\\N\n"), "copy_pinned", columns=("a", "b"))
    cur.execute("SELECT a, isNull(b) FROM copy_pinned;")
    assert cur.fetchall() == [("x", 1)]

    out = StringIO()
    with connect() as c:
        session = c.cursor()
        session.execute("SET format_tsv_null_representation = 'NULL'")
        session.copy_to(file=out, table="copy_pinned")
    assert out.getvalue() == "x\t\\N\n"

    cur.execute("DROP TABLE copy_pinned;")
    setup.close()


def test_copy_option_errors_reach_the_client(started_cluster):
    # An option this protocol cannot serve is reported with the message that says why. These used to
    # be swallowed: `processCopyQuery` caught everything the `COPY` parser raised and handed the
    # query to the generic SQL parser, so the client got a plain syntax error instead.
    node = cluster.instances["node"]

    def connect():
        c = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        c.autocommit = True
        return closing(c)

    setup = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    setup.autocommit = True
    cur = setup.cursor()
    cur.execute("DROP TABLE IF EXISTS copy_errors;")
    cur.execute("CREATE TABLE copy_errors (s String) ENGINE = Memory;")

    unsupported = [
        # A delimiter the format does not write.
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT csv, DELIMITER ';')",
            "PostgreSQL COPY with a non-default DELIMITER is not supported",
        ),
        # A representation of NULL the format does not write.
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT csv, NULL 'NULL')",
            "PostgreSQL COPY with a non-default NULL marker is not supported",
        ),
        # The PostgreSQL binary format is not implemented, whatever options come with it.
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT binary, DELIMITER '\t')",
            "PostgreSQL binary COPY format is not supported",
        ),
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT binary, HEADER true)",
            "PostgreSQL binary COPY format is not supported",
        ),
        # A quote character the format does not write, and `QUOTE` outside of the csv format.
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT csv, QUOTE '|')",
            "PostgreSQL COPY with a non-default QUOTE is not supported",
        ),
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT tsv, QUOTE '\"')",
            "PostgreSQL COPY with QUOTE for a format other than CSV is not supported",
        ),
        # An option with no version this protocol can serve.
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT csv, ENCODING 'latin1')",
            'PostgreSQL COPY with the "ENCODING" option is not supported',
        ),
        # A format this protocol does not have.
        (
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT parquet)",
            'PostgreSQL COPY with the "parquet" format is not supported',
        ),
    ]

    for query, message in unsupported:
        with connect() as c, pytest.raises(Exception, match=re.escape(message)):
            c.cursor().copy_expert(query, StringIO("a\n"))

    # The failed commands stored nothing, and the session is still usable afterwards.
    cur.execute("SELECT count() FROM copy_errors;")
    assert int(cur.fetchone()[0]) == 0

    with connect() as c:
        c.cursor().copy_expert(
            "COPY copy_errors (s) FROM STDIN WITH (FORMAT csv)", StringIO("a\n")
        )
    cur.execute("SELECT s FROM copy_errors;")
    assert cur.fetchall() == [("a",)]

    cur.execute("DROP TABLE copy_errors;")
    setup.close()


def test_copy_from_header(started_cluster):
    # The `HEADER` of a PostgreSQL `COPY ... FROM` means that the first line of the data is the
    # column names, and nothing more: the fields are bound to the columns of the command by
    # position, and the header stands at the beginning of the whole stream rather than of every
    # `CopyData` message the client happens to split that stream into.
    node = cluster.instances["node"]

    def connect():
        c = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        c.autocommit = True
        return c

    setup = connect()
    cur = setup.cursor()
    cur.execute("DROP TABLE IF EXISTS copy_header;")
    cur.execute("CREATE TABLE copy_header (a String, b String) ENGINE = Memory;")

    def copy_from(statement, data, size=8192):
        # `size` is how many bytes psycopg2 reads at a time, and so how much data it puts in one
        # `CopyData` message.
        with closing(connect()) as c:
            c.cursor().copy_expert(statement, StringIO(data), size=size)

    # The names on the header line are not looked at: the fields go to the columns of the command
    # in order, even where the header spells those same columns the other way round.
    copy_from(
        "COPY copy_header (a, b) FROM STDIN WITH (FORMAT csv, HEADER)",
        "b,a\nfirst,second\n",
    )
    cur.execute("SELECT a, b FROM copy_header;")
    assert cur.fetchall() == [("first", "second")]

    # A header naming columns the table does not have at all is a header all the same.
    cur.execute("TRUNCATE TABLE copy_header;")
    copy_from(
        "COPY copy_header (a, b) FROM STDIN WITH (FORMAT csv, HEADER)",
        "x,y\nfirst,second\n",
    )
    cur.execute("SELECT a, b FROM copy_header;")
    assert cur.fetchall() == [("first", "second")]

    # Only the first line of the stream is the header, however many messages the client sends the
    # data in, and a row split across two of them is still one row. 100 rows of 8 bytes sent 100
    # bytes at a time make 9 messages, and every other boundary between them falls inside a row.
    rows = [("a%02d" % i, "b%02d" % i) for i in range(100)]
    body = "".join("%s,%s\n" % row for row in rows)
    cur.execute("TRUNCATE TABLE copy_header;")
    copy_from(
        "COPY copy_header (a, b) FROM STDIN WITH (FORMAT csv, HEADER)",
        "a,b\n" + body,
        size=100,
    )
    cur.execute("SELECT a, b FROM copy_header ORDER BY a;")
    assert cur.fetchall() == rows

    # And without `HEADER`, every line of every message is data.
    cur.execute("TRUNCATE TABLE copy_header;")
    copy_from("COPY copy_header (a, b) FROM STDIN WITH (FORMAT csv)", body, size=100)
    cur.execute("SELECT a, b FROM copy_header ORDER BY a;")
    assert cur.fetchall() == rows

    # The header of the tab separated format, which is the default one, is read the same way.
    cur.execute("TRUNCATE TABLE copy_header;")
    copy_from(
        "COPY copy_header (a, b) FROM STDIN WITH (FORMAT text, HEADER)",
        "b\ta\nfirst\tsecond\n",
    )
    cur.execute("SELECT a, b FROM copy_header;")
    assert cur.fetchall() == [("first", "second")]

    # The PostgreSQL binary format is not implemented, with or without a `HEADER`.
    with pytest.raises(Exception, match="binary COPY format is not supported"):
        copy_from("COPY copy_header (a, b) FROM STDIN WITH (FORMAT binary, HEADER)", "")

    cur.execute("DROP TABLE copy_header;")
    setup.close()


def test_boolean_type(started_cluster):
    node = cluster.instances["node"]

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    cur = ch.cursor()

    # Test boolean literals
    # PostgreSQL protocol MUST return boolean values as 't' or 'f' in text format
    # psycopg2 will automatically convert 't'/'f' to Python True/False
    # If server sends '1'/'0' or 'true'/'false', psycopg2 will NOT convert them to bool
    cur.execute("SELECT true AS bool_true, false AS bool_false")
    result = cur.fetchone()
    logging.debug(f"Boolean literals result: {result}, types: {type(result[0])}, {type(result[1])}")
    # psycopg2 should convert 't'/'f' to True/False automatically
    # If we get strings or numbers, it means the server didn't send proper PostgreSQL boolean format
    assert result == (True, False), \
        f"Expected (True, False) from psycopg2 conversion of 't'/'f', but got {result} with types {type(result[0])}, {type(result[1])}"

    # Test with table
    cur.execute("CREATE DATABASE test_bool_db")
    cur.execute("USE test_bool_db")
    cur.execute("CREATE TEMPORARY TABLE bool_test (id Int32, flag Bool) ENGINE = Memory")
    cur.execute("INSERT INTO bool_test VALUES (1, true), (2, false)")
    cur.execute("SELECT id, flag FROM bool_test ORDER BY id")
    results = cur.fetchall()
    logging.debug(f"Table boolean results: {results}")
    assert len(results) == 2
    # Strict check for boolean values from table
    assert results[0][1] is True, \
        f"Expected True (psycopg2 conversion of 't'), but got {results[0][1]} with type {type(results[0][1])}"
    assert results[1][1] is False, \
        f"Expected False (psycopg2 conversion of 'f'), but got {results[1][1]} with type {type(results[1][1])}"

    cur.execute("DROP TABLE bool_test")
    cur.execute("DROP DATABASE test_bool_db")
    cur.close()
    ch.close()


def test_java_client(started_cluster):
    node = cluster.instances["node"]

    with open(os.path.join(SCRIPT_DIR, "java.reference")) as fp:
        reference = fp.read()

    # database not exists exception.
    with pytest.raises(Exception) as exc:
        res = started_cluster.exec_in_container(
            started_cluster.postgresql_java_client_docker_id,
            [
                "bash",
                "-c",
                f"java JavaConnectorTest --host {node.hostname} --port {server_port} --user default --database abc",
            ],
        )
        assert (
            "org.postgresql.util.PSQLException: ERROR: Invalid user or password"
            in str(exc.value)
        )

    # non-empty password passed.
    res = started_cluster.exec_in_container(
        started_cluster.postgresql_java_client_docker_id,
        [
            "bash",
            "-c",
            f"java JavaConnectorTest --host {node.hostname} --port {server_port} --user default --password 123 --database default",
        ],
    )
    assert res == reference


def test_dotnet_client(started_cluster):
    node = cluster.instances["node"]

    with open(os.path.join(SCRIPT_DIR, "dotnet.reference")) as fp:
        reference = fp.read()

    res = started_cluster.exec_in_container(
        started_cluster.postgresql_dotnet_client_docker_id,
        [
            "bash",
            "-c",
            f"dotnet /pg_testapp/out/testapp.dll --host {node.hostname} --port {server_port} --username default --password 123",
        ],
    )
    assert res == reference


def test_dotnet_client_scram_user(started_cluster):
    """Npgsql checks the server signature that ends a SCRAM-SHA-256 exchange."""
    node = cluster.instances["node"]

    with open(os.path.join(SCRIPT_DIR, "dotnet.reference")) as fp:
        reference = fp.read()

    node.query("DROP USER IF EXISTS dotnet_scram_user", password="123")
    node.query(
        "CREATE USER dotnet_scram_user IDENTIFIED WITH scram_sha256_password BY 'scram_pass'", password="123"
    )
    try:
        node.query("GRANT SELECT ON *.* TO dotnet_scram_user", password="123")
        res = started_cluster.exec_in_container(
            started_cluster.postgresql_dotnet_client_docker_id,
            [
                "bash",
                "-c",
                f"dotnet /pg_testapp/out/testapp.dll --host {node.hostname} --port {server_port} --username dotnet_scram_user --password scram_pass",
            ],
        )
        assert res == reference
    finally:
        node.query("DROP USER IF EXISTS dotnet_scram_user", password="123")


def test_restricted_user_cannot_bypass_grants(started_cluster):
    """Verify that a user with limited grants can connect via PostgreSQL protocol
    (pg_type and other system views are initialized internally), but cannot
    perform operations beyond their granted privileges."""
    node = started_cluster.instances["node"]

    # Create a restricted user that can only SELECT from default database
    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute(
        "CREATE USER IF NOT EXISTS pg_restricted IDENTIFIED WITH plaintext_password BY 'restricted123'"
    )
    cur.execute("GRANT SELECT ON default.* TO pg_restricted")
    ch.close()

    # Connect as the restricted user - should succeed
    restricted = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="pg_restricted",
        password="restricted123",
        dbname="default",
    )
    cur = restricted.cursor()

    # The internal compatibility views should be accessible without direct
    # grants on their `system.*` sources.
    # ClickHouse currently sends scalar values over the PostgreSQL protocol in
    # text mode, so result[0] arrives as a string from psycopg.
    cur.execute("SELECT count() FROM pg_type")
    result = cur.fetchone()
    assert int(result[0]) > 0

    cur.execute("SELECT count() FROM pg_namespace")
    assert int(cur.fetchone()[0]) > 0

    cur.execute("SELECT count() FROM pg_class")
    assert int(cur.fetchone()[0]) > 0

    # SELECT should work
    cur.execute("SELECT 1")
    assert int(cur.fetchone()[0]) == 1

    # CREATE TABLE should be denied
    with pytest.raises(Exception) as exc:
        cur.execute("CREATE TABLE default.test_restricted (id Int32) ENGINE = Memory")
    assert "Not enough privileges" in str(exc.value)

    restricted.close()

    # Clean up
    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("DROP USER IF EXISTS pg_restricted")
    ch.close()


def _assert_cancel_request_does_not_cancel_http_query(node, query_id, pid, key):
    """Runs a long HTTP query under `query_id`, sends an unauthenticated PostgreSQL CancelRequest
    naming (`pid`, `key`) while the query is running, and asserts the query is not affected."""
    result = {}

    def run_http_query():
        try:
            # Consume `sleepEachRow` so optimization cannot remove the delay.
            result["output"] = node.http_query(
                "SELECT sum(sleepEachRow(0.3) + number) FROM numbers(30)",
                params={"query_id": query_id, "max_block_size": "1"},
                user="default",
                password="123",
            )
        except Exception as e:
            result["error"] = str(e)

    thread = threading.Thread(target=run_http_query)
    thread.start()
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            # Poll over HTTP to avoid slow `docker exec` round trips under sanitizers.
            if (
                node.http_query(
                    f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'",
                    user="default",
                    password="123",
                ).strip()
                == "1"
            ):
                break
            time.sleep(0.05)
        else:
            raise AssertionError(
                f"The HTTP query did not show up in the process list: {result}"
            )

        # An unauthenticated cancel request naming exactly that (process id, secret key) pair.
        with socket.create_connection((node.ip_address, server_port)) as sock:
            sock.sendall(struct.pack("!iiII", 16, 80877102, pid, key))
    finally:
        thread.join()

    assert result == {"output": "435\n"}


def _pg_query_id_from_log(node, marker):
    """The query id a PostgreSQL statement ran under. A client is never told it, and it carries a
    random token, so a test that needs it has to read it back from the server."""
    node.query("SYSTEM FLUSH LOGS query_log", password="123")
    return node.query(
        "SELECT query_id FROM system.query_log"
        f" WHERE query_id LIKE 'postgres:%' AND query LIKE '%{marker}%' AND type = 'QueryFinish'"
        " ORDER BY event_time_microseconds DESC LIMIT 1",
        password="123",
    ).strip()


def test_cancel_request_does_not_cancel_foreign_query(started_cluster):
    """An unauthenticated PostgreSQL CancelRequest may only cancel queries that actually run on the
    PostgreSQL interface. Any other interface lets a client choose its own query id, so a query that
    takes the query id of a live PostgreSQL connection must not be cancellable this way, not even by
    that connection's genuine `BackendKeyData` pair."""
    node = started_cluster.instances["node"]

    backend_key = {}
    sock, read_until_ready = _pg_raw_extended_query_session(node, backend_key)
    with sock:
        # One statement, so the connection's query id can be read back, then the connection idles.
        sock.sendall(_fe("Q", b"SELECT 20250808\x00"))
        assert "Z" in read_until_ready()
        assert backend_key, "the server did not send BackendKeyData"
        query_id = _pg_query_id_from_log(node, "20250808")
        assert query_id.startswith(f"postgres:{backend_key['pid']}:"), query_id

        _assert_cancel_request_does_not_cancel_http_query(
            node, query_id, backend_key["pid"], backend_key["key"]
        )


def test_cancel_request_does_not_cancel_query_reusing_freed_id(started_cluster):
    """Once a PostgreSQL connection is gone, its query id is free for any client to pick on another
    interface. A CancelRequest carrying that connection's once-valid pair must not cancel the later
    query: the cancel is bound to a query that was verified to run on the PostgreSQL interface, not
    to whatever currently holds the id. Two guards reach that outcome here, the interface check and
    the pair leaving the registry at teardown, and this case does not tell them apart: isolating the
    second would need a PostgreSQL connection id to be handed out twice."""
    node = started_cluster.instances["node"]

    # Obtain a server-assigned PostgreSQL query ID together with its credential, then free both.
    backend_key = {}
    sock, read_until_ready = _pg_raw_extended_query_session(node, backend_key)
    with sock:
        sock.sendall(_fe("Q", b"SELECT 20250807\x00"))
        assert "Z" in read_until_ready()
    assert backend_key, "the server did not send BackendKeyData"

    query_id = _pg_query_id_from_log(node, "20250807")
    # The credential is not part of the query id, so `system.query_log` does not publish it.
    assert query_id.startswith(f"postgres:{backend_key['pid']}:"), query_id
    assert str(backend_key["key"]) not in query_id, (query_id, backend_key)

    _assert_cancel_request_does_not_cancel_http_query(
        node, query_id, backend_key["pid"], backend_key["key"]
    )


def test_learned_query_id_does_not_block_the_next_statement(started_cluster):
    """A query id may be held by one query at a time server-wide, and PostgreSQL query ids are
    published by `system.processes` and `system.query_log` while the cancellation secret is not. So
    the id is the part an observer can learn, and an id that outlived its statement would let
    whoever read it keep that connection's next statement out of the process list from any other
    interface, without holding `KILL QUERY`."""
    node = started_cluster.instances["node"]

    backend_key = {}
    sock, read_until_ready = _pg_raw_extended_query_session(node, backend_key)
    with sock:
        sock.sendall(_fe("Q", b"SELECT 'pg_first_statement_20250903'\x00"))
        assert "Z" in read_until_ready()
        assert backend_key, "the server did not send BackendKeyData"
        first_id = _pg_query_id_from_log(node, "pg_first_statement_20250903")
        assert first_id.startswith(f"postgres:{backend_key['pid']}:"), first_id

        # Hold the learned id on another interface for longer than the next statement takes.
        held = {}

        def hold_the_learned_id():
            try:
                # Consume `sleepEachRow` so optimization cannot remove the delay.
                held["output"] = node.http_query(
                    "SELECT sum(sleepEachRow(0.3) + number) FROM numbers(60)",
                    params={"query_id": first_id, "max_block_size": "1"},
                    user="default",
                    password="123",
                )
            except Exception as e:
                held["error"] = str(e)

        thread = threading.Thread(target=hold_the_learned_id)
        thread.start()
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if (
                    node.http_query(
                        f"SELECT count() FROM system.processes WHERE query_id = '{first_id}'",
                        user="default",
                        password="123",
                    ).strip()
                    == "1"
                ):
                    break
                time.sleep(0.05)
            else:
                raise AssertionError(f"the holding query did not start: {held}")

            sock.sendall(_fe("Q", b"SELECT 'pg_second_statement_20250903'\x00"))
            types = read_until_ready(timeout=30.0)
            assert "E" not in types, types
            assert types[-1] == "Z", types
        finally:
            node.query(f"KILL QUERY WHERE query_id = '{first_id}' SYNC", password="123")
            thread.join()

    second_id = _pg_query_id_from_log(node, "pg_second_statement_20250903")
    assert second_id.startswith(f"postgres:{backend_key['pid']}:"), second_id
    assert second_id != first_id, (first_id, second_id)


def test_connection_ids_are_unique_across_listeners(started_cluster):
    """The connection id is the query id of every statement of its connection, and the id a
    CancelRequest resolves to, so it has to be unique across the whole server. Each endpoint is
    served by its own listener, so a counter held per listener would hand the same connection id,
    and with it the same query id and cancellation slot, to two live connections."""
    node = started_cluster.instances["node"]

    main_key = {}
    alt_key = {}
    sock_main, _ = _pg_raw_extended_query_session(node, main_key)
    with sock_main:
        sock_alt, _ = _pg_raw_extended_query_session(node, alt_key, port=alt_server_port)
        with sock_alt:
            assert main_key and alt_key, "the server did not send BackendKeyData"
            # The second connection is opened later, so a server-wide counter gives it a later id.
            assert alt_key["pid"] > main_key["pid"], (main_key, alt_key)


def test_cancel_request_with_wrong_secret_key_does_not_cancel(started_cluster):
    """The `BackendKeyData` secret is the whole credential a CancelRequest carries, so a request
    naming a live PostgreSQL query with the right process id and a wrong secret must not cancel it.
    Otherwise cancellation would be authenticated by the connection id alone, which is a small
    counter any client can enumerate."""
    node = started_cluster.instances["node"]

    backend_key = {}
    sock, read_until_ready = _pg_raw_extended_query_session(node, backend_key)
    with sock:
        assert backend_key, "the server did not send BackendKeyData"
        marker = "cancel_wrong_secret_20250903"

        def running():
            return node.http_query(
                "SELECT count() FROM system.processes"
                f" WHERE query LIKE '%{marker}%' AND query NOT LIKE '%system.processes%'",
                user="default",
                password="123",
            ).strip()

        def cancel(secret_key):
            with socket.create_connection((node.ip_address, server_port)) as cancel_sock:
                cancel_sock.sendall(
                    struct.pack("!iiII", 16, 80877102, backend_key["pid"], secret_key)
                )

        # Consume `sleepEachRow` so optimization cannot remove the delay. The statement sleeps for
        # 18 seconds of wall clock on every build, so it cannot end on its own within the checks.
        sock.sendall(
            _fe(
                "Q",
                b"SELECT '" + marker.encode() + b"', sum(sleepEachRow(0.3) + number) FROM numbers(60)"
                b" SETTINGS max_block_size = 1, max_threads = 1\x00",
            )
        )
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if running() == "1":
                break
            time.sleep(0.05)
        else:
            raise AssertionError("the PostgreSQL statement did not start running")

        # One bit off the genuine secret is not the genuine secret.
        cancel(backend_key["key"] ^ 1)
        time.sleep(2)
        assert running() == "1"

        # Control: the same request with the genuine secret does cancel, so the check above can fail.
        # The window is far shorter than the statement's remaining sleep, otherwise the statement
        # ending on its own would satisfy this too.
        cancel(backend_key["key"])
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if running() == "0":
                break
            time.sleep(0.05)
        else:
            raise AssertionError("the genuine secret did not cancel the statement")

        # The client is told why, rather than being left to time out.
        assert "E" in read_until_ready(timeout=10.0)


def test_bind_portal_snapshots_statement(started_cluster):
    # The unnamed portal owns the statement snapshot captured by `Bind`.
    node = started_cluster.instances["node"]

    def sync():
        return _fe("S", b"")

    def close(kind, name):
        return _fe("C", kind.encode() + name.encode() + b"\x00")

    def parse(stmt, query, oids):
        b = stmt.encode() + b"\x00" + query.encode() + b"\x00" + struct.pack("!H", len(oids))
        for o in oids:
            b += struct.pack("!I", o)
        return _fe("P", b)

    def bind(portal, stmt, values):
        b = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!H", 0)
        b += struct.pack("!H", len(values))
        for v in values:
            vb = v.encode()
            b += struct.pack("!i", len(vb)) + vb
        b += struct.pack("!H", 0)
        return _fe("B", b)

    def execute(portal):
        return _fe("E", portal.encode() + b"\x00" + struct.pack("!I", 0))

    def datarow_values(raw):
        # Extract the first text column from each `DataRow` (`D`).
        out = []
        buf = raw
        while len(buf) >= 5:
            mtype = chr(buf[0])
            (mlen,) = struct.unpack("!I", buf[1:5])
            if len(buf) < 1 + mlen:
                break
            body = buf[5 : 1 + mlen]
            if mtype == "D":
                (ncols,) = struct.unpack("!H", body[0:2])
                if ncols >= 1:
                    (collen,) = struct.unpack("!i", body[2:6])
                    if collen >= 0:
                        out.append(body[6 : 6 + collen].decode())
            buf = buf[1 + mlen :]
        return out

    # Redefinition after `Bind` does not affect the portal. As in PostgreSQL, a named statement has to be
    # closed before its name can be parsed again.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.settimeout(10)
    sock.sendall(
        parse("s", "SELECT 1", ())
        + bind("", "s", ())
        + close("S", "s")
        + parse("s", "SELECT 2", ())
        + execute("")
        + sync()
    )
    # Collect the whole reply up to ReadyForQuery.
    buf = b""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        chunk = sock.recv(65536)
        if not chunk:
            break
        buf += chunk
        # Stop once we see a ReadyForQuery frame (Z, length 5) at the tail.
        if b"Z\x00\x00\x00\x05" in buf:
            break
    vals = datarow_values(buf)
    assert vals == ["1"], f"portal must run the bound SELECT 1, not the redefined SELECT 2, got {vals} ({buf!r})"
    assert b"E\x00" not in buf[:1] , "no error expected"
    sock.close()

    # Closing the statement after `Bind` does not invalidate the portal.
    sock, read_until_ready = _pg_raw_extended_query_session(node)
    sock.settimeout(10)
    sock.sendall(
        parse("s", "SELECT 1", ())
        + bind("", "s", ())
        + close("S", "s")
        + execute("")
        + sync()
    )
    buf = b""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        chunk = sock.recv(65536)
        if not chunk:
            break
        buf += chunk
        if b"Z\x00\x00\x00\x05" in buf:
            break
    vals = datarow_values(buf)
    assert vals == ["1"], f"portal must survive Close of its prepared statement, got {vals} ({buf!r})"
    sock.close()



def test_kill_query_cancels_paused_copy_from_stdin(started_cluster):
    """The staging loop of `COPY ... FROM STDIN` blocks on the client socket, so an external
    `KILL QUERY` (or `CancelRequest`) must be observed by polling: the insert has to leave the
    process list promptly even though the client is paused mid-copy and sends nothing, and the
    client gets `57014 query_canceled` once it finishes the copy. Nothing reaches the target
    table."""
    node = cluster.instances["node"]

    node.query(
        "CREATE TABLE copy_cancel_target (n UInt64) ENGINE = MergeTree ORDER BY n",
        password="123",
    )

    resume = threading.Event()
    result = {}

    class PausedPayload:
        """File-like COPY source: hands psycopg2 a first chunk, then blocks until the test has seen
        the query get killed, then reports end-of-data (which makes psycopg2 send `CopyDone` and
        collect the buffered error)."""

        def __init__(self):
            self.sent = False

        def read(self, size=-1):
            if not self.sent:
                self.sent = True
                return "1\n2\n"
            resume.wait(timeout=60)
            return ""

    def run_copy():
        ch = py_psql.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            database="",
        )
        try:
            cur = ch.cursor()
            cur.copy_expert("COPY copy_cancel_target FROM STDIN", PausedPayload())
            result["output"] = "copy completed"
        except Exception as e:
            result["error"] = str(e)
        finally:
            ch.close()

    def staged_copy_count():
        # Poll over HTTP: a `clickhouse-client` round trip through `docker exec` can take seconds
        # under sanitizers, which would blur the promptness this test is about.
        return node.http_query(
            "SELECT count() FROM system.processes"
            " WHERE query_id LIKE 'postgres:%' AND query LIKE '%copy_cancel_target%'",
            user="default",
            password="123",
        ).strip()

    thread = threading.Thread(target=run_copy)
    thread.start()
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if staged_copy_count() == "1":
                break
            time.sleep(0.05)
        else:
            raise AssertionError(
                f"The COPY insert did not show up in the process list: {result}"
            )

        node.query(
            "KILL QUERY WHERE query_id LIKE 'postgres:%'"
            " AND query LIKE '%copy_cancel_target%' ASYNC",
            password="123",
        )

        # The kill must take effect while the client stays paused: the query leaves the process
        # list on the staging loop's own cancellation check, not when the client next speaks.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if staged_copy_count() == "0":
                break
            time.sleep(0.05)
        else:
            raise AssertionError(
                "The killed COPY stayed in the process list while the client was paused"
            )
    finally:
        resume.set()
        thread.join()

    assert "error" in result, f"the client did not see the cancellation: {result}"
    assert "cancel" in result["error"].lower(), result["error"]
    assert (
        node.query(
            "SELECT count() FROM copy_cancel_target", password="123"
        ).strip()
        == "0"
    )
    node.query("DROP TABLE copy_cancel_target SYNC", password="123")


def test_array_type_oids_in_row_description(started_cluster):
    """A `SELECT` over the PostgreSQL wire must advertise array columns with the array OID of their
    element type in `RowDescription`, matching the emulated `pg_attribute`/`pg_type` catalog, so that
    clients decode the `{...}` payload as an array rather than a string. `DateTime` arrays take the
    `text[]` fallback, like the scalar type takes `text`."""
    node = cluster.instances["node"]

    ch = py_psql.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        database="",
    )
    cur = ch.cursor()
    cur.execute(
        "SELECT CAST([1, 2, 3], 'Array(Int32)') AS int4_arr,"
        " CAST(['a', 'b'], 'Array(String)') AS text_arr,"
        " CAST([[1], [2]], 'Array(Array(Int64))') AS int8_arr,"
        " CAST([1.5], 'Array(Float64)') AS float8_arr,"
        " CAST([toDateTime('2020-01-02 03:04:05', 'UTC')], 'Array(DateTime(''UTC''))') AS datetime_arr"
    )
    assert [d.type_code for d in cur.description] == [1007, 1009, 1016, 1022, 1009]
    assert cur.fetchall() == [
        (
            [1, 2, 3],
            ["a", "b"],
            [[1], [2]],
            [1.5],
            ["2020-01-02 03:04:05"],
        )
    ]
    ch.close()


def _pg_read_message(sock):
    """Reads one backend message: a type byte, a length that counts itself, and the body."""

    def recv_exactly(size):
        data = b""
        while len(data) < size:
            chunk = sock.recv(size - len(data))
            if not chunk:
                raise AssertionError("the server closed the connection")
            data += chunk
        return data

    message_type = recv_exactly(1)
    (length,) = struct.unpack("!i", recv_exactly(4))
    return message_type, recv_exactly(length - 4)


def _pg_scram_sha256_login(sock, password):
    """Answers the `AuthenticationSASL` request that was just read with a SCRAM-SHA-256 exchange for `password`,
    checks the server signature of `AuthenticationSASLFinal`, and returns after `AuthenticationOk`."""

    def send_password_message(body):
        sock.sendall(b"p" + struct.pack("!i", 4 + len(body)) + body)

    def expect_authentication(code):
        message_type, body = _pg_read_message(sock)
        if message_type == b"E":
            raise AssertionError(f"the server refused the connection: {body}")
        assert message_type == b"R" and struct.unpack("!i", body[:4])[0] == code, (message_type, body)
        return body[4:]

    client_first_bare = "n=,r=" + base64.b64encode(os.urandom(18)).decode()
    client_first = ("n,," + client_first_bare).encode()
    send_password_message(b"SCRAM-SHA-256\x00" + struct.pack("!i", len(client_first)) + client_first)
    server_first = expect_authentication(11).decode()
    attributes = dict(attribute.split("=", 1) for attribute in server_first.split(","))
    salted_password = hashlib.pbkdf2_hmac(
        "sha256", password.encode(), base64.b64decode(attributes["s"]), int(attributes["i"])
    )
    client_key = hmac.new(salted_password, b"Client Key", hashlib.sha256).digest()
    client_final_without_proof = "c=biws,r=" + attributes["r"]
    auth_message = ",".join([client_first_bare, server_first, client_final_without_proof]).encode()
    client_signature = hmac.new(hashlib.sha256(client_key).digest(), auth_message, hashlib.sha256).digest()
    proof = base64.b64encode(bytes(a ^ b for a, b in zip(client_key, client_signature))).decode()
    send_password_message((client_final_without_proof + ",p=" + proof).encode())
    server_key = hmac.new(salted_password, b"Server Key", hashlib.sha256).digest()
    server_signature = base64.b64encode(hmac.new(server_key, auth_message, hashlib.sha256).digest())
    assert expect_authentication(12) == b"v=" + server_signature, "wrong server signature"
    expect_authentication(0)


def _pg_read_until(sock, wanted_type):
    """Reads messages until one of `wanted_type` arrives, returning the bodies seen along the way."""
    seen = {}
    while True:
        message_type, body = _pg_read_message(sock)
        seen.setdefault(message_type, body)
        if message_type == wanted_type:
            return seen


def _pg_connect_raw(node, user, password, database):
    """Opens a connection over the raw PostgreSQL wire protocol, up to the first `ReadyForQuery`.
    A raw socket is what lets a test stall in the middle of a `CopyData` frame: a driver always
    writes a frame whole."""
    sock = socket.create_connection((node.ip_address, server_port))
    startup = b"user\x00" + user.encode() + b"\x00database\x00" + database.encode() + b"\x00\x00"
    sock.sendall(struct.pack("!ii", 8 + len(startup), 196608) + startup)
    while True:
        message_type, body = _pg_read_message(sock)
        if message_type == b"R":
            (authentication_type,) = struct.unpack("!i", body[:4])
            # 0 is `AuthenticationOk`, 3 asks for the password in cleartext, 10 for a SCRAM-SHA-256 exchange.
            if authentication_type == 3:
                message = password.encode() + b"\x00"
                sock.sendall(b"p" + struct.pack("!i", 4 + len(message)) + message)
            elif authentication_type == 10:
                _pg_scram_sha256_login(sock, password)
            elif authentication_type != 0:
                raise AssertionError(
                    f"unexpected authentication request {authentication_type}"
                )
        elif message_type == b"E":
            raise AssertionError(f"the server refused the connection: {body}")
        elif message_type == b"Z":
            return sock


def test_extended_query_errors_recover_at_sync(started_cluster):
    """An error in an extended-query cycle is not fatal to the connection. The server must return
    an `ErrorResponse`, ignore everything through the matching `Sync`, and then accept the next
    cycle. Also cover the errorless `Describe` cycle and a query execution error after a complete
    `Parse` / `Bind` / `Execute` sequence."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    def assert_recovered():
        send(b"Q", b"SELECT 20260815\x00")
        seen = _pg_read_until(sock, b"Z")
        assert b"20260815" in seen[b"D"], seen

    try:
        # `Describe` is accepted silently (the row description is sent when `Execute` produces the
        # result), so a Parse/Describe/Sync cycle completes without an error.
        send(b"P", b"describe_probe\x00SELECT 1\x00\x00\x00")
        send(b"D", b"Sdescribe_probe\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" not in seen, seen
        assert_recovered()

        # A statement whose execution fails after `Bind` follows the same extended-query recovery
        # rule. The three zero Int16 fields in `Bind` mean default parameter and result formats,
        # with no parameters.
        send(b"P", b"execute_probe\x00SELECT throwIf(1)\x00\x00\x00")
        send(b"B", b"\x00execute_probe\x00\x00\x00\x00\x00\x00\x00")
        send(b"E", b"\x00\x00\x00\x00\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" in seen, seen
        assert_recovered()

        # `COPY` has a separate sub-protocol and is therefore rejected at Parse time in an extended
        # query cycle. In particular it must not reach the generic executor and emit raw data frames.
        send(b"P", b"copy_probe\x00COPY (SELECT 1) TO STDOUT\x00\x00\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" in seen, seen
        assert_recovered()
    finally:
        sock.close()


def test_simple_query_error_does_not_close_connection(started_cluster):
    """A fully received simple query that fails must return an error and leave the connection usable."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    try:
        send(b"Q", b"SELECT throwIf(1)\x00")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" in seen, seen

        send(b"Q", b"SELECT 20260816\x00")
        seen = _pg_read_until(sock, b"Z")
        assert b"20260816" in seen[b"D"], seen
    finally:
        sock.close()


def test_simple_query_multistatement_keeps_postgresql_dispatch(started_cluster):
    """Each statement in a simple-query message must retain PostgreSQL-specific handling."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    try:
        query = b"BEGIN; PREPARE multi_statement AS SELECT 20260816; EXECUTE multi_statement; COMMIT\x00"
        sock.sendall(b"Q" + struct.pack("!i", 4 + len(query)) + query)
        seen = _pg_read_until(sock, b"Z")
        assert b"20260816" in seen[b"D"], seen
    finally:
        sock.close()


@pytest.mark.parametrize(
    "message_type, body",
    [
        (b"Q", b"SELECT 1"),
        (b"D", b"S"),
    ],
)
def test_malformed_frontend_frame_closes_connection(started_cluster, message_type, body):
    """A frontend frame shorter than it declares is rejected with an `ErrorResponse` rather than executed
    with the part of the payload that did arrive."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    try:
        sock.sendall(message_type + struct.pack("!i", 4 + len(body) + 1) + body)
        sock.shutdown(socket.SHUT_WR)
        assert sock.recv(1) == b"E"
    finally:
        sock.close()


@pytest.mark.parametrize("message_type", [b"S"])
def test_fixed_size_frontend_frames_reject_trailing_bytes(started_cluster, message_type):
    """A fixed-size frontend message must not leave trailing bytes to be parsed as a new frame: it is
    rejected with an `ErrorResponse`."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    try:
        sock.sendall(message_type + struct.pack("!i", 5) + b"x")
        assert sock.recv(1) == b"E"
    finally:
        sock.close()


@pytest.mark.parametrize(
    "message_type,body",
    [
        (b"Q", b"SELECT 1\x00"),
        (b"P", b"\x00SELECT 1\x00\x00\x00"),
        (b"B", b"\x00\x00\x00\x00\x00\x00\x00\x00"),
        (b"E", b"\x00\x00\x00\x00\x00"),
        (b"C", b"S\x00"),
    ],
)
def test_variable_size_frontend_frames_reject_trailing_bytes(
    started_cluster, message_type, body
):
    """A variable-length frontend message must consume exactly the payload it announces. Reading only
    the logical fields would leave the extra bytes in the stream, where they are read as the next
    message type - the statement would run and only then desynchronize the session. The message is
    rejected with an `ErrorResponse` before anything runs (no `RowDescription` comes first)."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    try:
        trailing = b"xyz"
        sock.sendall(
            message_type
            + struct.pack("!i", 4 + len(body) + len(trailing))
            + body
            + trailing
        )
        assert sock.recv(1) == b"E"
    finally:
        sock.close()


def test_copy_done_rejects_trailing_bytes(started_cluster):
    """`CopyDone` is fixed-size and must reject a payload before it can desynchronize the session."""
    node = cluster.instances["node"]
    node.query("DROP TABLE IF EXISTS malformed_copy_done SYNC", password="123")
    node.query("CREATE TABLE malformed_copy_done (x UInt8) ENGINE = Memory", password="123")
    sock = _pg_connect_raw(node, "default", "123", "default")

    try:
        query = b"COPY malformed_copy_done FROM STDIN\x00"
        sock.sendall(b"Q" + struct.pack("!i", 4 + len(query)) + query)
        message_type, _ = _pg_read_message(sock)
        assert message_type == b"G"

        sock.sendall(b"c" + struct.pack("!i", 5) + b"x")
        assert sock.recv(1) == b""
    finally:
        sock.close()
        node.query("DROP TABLE malformed_copy_done SYNC", password="123")


def test_flush_error_discards_extended_query_cycle(started_cluster):
    """An unsupported `Flush` rejects the entire extended-query cycle through `Sync`."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    try:
        send(b"P", b"flush_probe\x00SELECT 20260816\x00\x00\x00")
        send(b"H", b"")
        send(b"B", b"\x00flush_probe\x00\x00\x00\x00\x00\x00\x00")
        send(b"E", b"\x00\x00\x00\x00\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" in seen, seen
        assert b"D" not in seen, seen

        send(b"Q", b"SELECT 20260816\x00")
        seen = _pg_read_until(sock, b"Z")
        assert b"20260816" in seen[b"D"], seen
    finally:
        sock.close()


def test_parse_rejects_duplicate_named_prepared_statement(started_cluster):
    """Named prepared statements cannot be replaced without an intervening `Close`."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    try:
        send(b"P", b"duplicate_probe\x00SELECT 1\x00\x00\x00")
        send(b"P", b"duplicate_probe\x00SELECT 2\x00\x00\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" in seen, seen

        send(b"Q", b"SELECT 20260816\x00")
        seen = _pg_read_until(sock, b"Z")
        assert b"20260816" in seen[b"D"], seen
    finally:
        sock.close()


def test_bound_portal_keeps_statement_after_close(started_cluster):
    """`Bind` materializes a portal, so closing its source statement cannot rewrite it."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    try:
        send(b"P", b"portal_snapshot\x00SELECT 20260816\x00\x00\x00")
        # Empty portal name, the statement name, and three zero Int16 fields: no parameter format
        # codes, no parameters, no result format codes.
        send(b"B", b"\x00portal_snapshot\x00\x00\x00\x00\x00\x00\x00")
        send(b"C", b"Sportal_snapshot\x00")
        send(b"E", b"\x00\x00\x00\x00\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"20260816" in seen[b"D"], seen
    finally:
        sock.close()


def test_extended_query_cycle_does_not_send_ready_before_sync(started_cluster):
    """Every extended-protocol cycle stays active until `Sync`, including `Close` and `Describe`.
    There must be exactly one `ReadyForQuery`, after the matching `Sync`."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    def assert_no_ready_before_sync(expected_type):
        message_type, body = _pg_read_message(sock)
        assert message_type == expected_type, (message_type, body)
        ready, _, _ = select.select([sock], [], [], 0.1)
        assert not ready, "the server sent a response before Sync"
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"Z" in seen, seen

    try:
        send(b"P", b"close_probe\x00SELECT 1\x00\x00\x00")
        send(b"S", b"")
        _pg_read_until(sock, b"Z")
        send(b"C", b"Sclose_probe\x00")
        assert_no_ready_before_sync(b"3")

        send(b"P", b"describe_probe\x00SELECT 1\x00\x00\x00")
        send(b"S", b"")
        _pg_read_until(sock, b"Z")
        # `Describe` is accepted without any response of its own (the row description is sent when
        # `Execute` produces the result), and it must not end the cycle either.
        send(b"D", b"Sdescribe_probe\x00")
        ready, _, _ = select.select([sock], [], [], 0.1)
        assert not ready, "the server sent a response before Sync"
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"Z" in seen and b"E" not in seen, seen
    finally:
        sock.close()


def test_bind_binary_result_format_is_answered_in_text(started_cluster):
    """The server always writes text `DataRow` values and says so in `RowDescription`, whose
    per-field format code is what a client decodes a row by. A `Bind` asking for a binary result
    format is therefore answered in text rather than rejected - rejecting it breaks drivers that
    request binary unconditionally and then honor the format code of the row description (Npgsql
    does exactly this)."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    try:
        send(b"P", b"binary_result_probe\x00SELECT 20260902\x00\x00\x00")
        # Unnamed portal, no parameter formats, no parameter values, and one result-format code,
        # `1` (binary). The Int16 fields are spelled out one by one: a Bind message that is a byte
        # short is read as the start of the next frame and the session simply stalls.
        send(
            b"B",
            b"\x00"  # portal name: the unnamed portal
            + b"binary_result_probe\x00"
            + struct.pack("!h", 0)  # parameter format codes
            + struct.pack("!h", 0)  # parameter values
            + struct.pack("!h", 1)  # result format codes
            + struct.pack("!h", 1),  # binary
        )
        send(b"E", b"\x00\x00\x00\x00\x00")
        send(b"S", b"")
        seen = _pg_read_until(sock, b"Z")
        assert b"E" not in seen, seen
        # The trailing Int16 of every `RowDescription` field is its format code, `0` for text.
        assert seen[b"T"].endswith(b"\x00\x00"), seen[b"T"]
        assert b"20260902" in seen[b"D"], seen
    finally:
        sock.close()


def test_multi_statement_error_at_statement_boundary_keeps_connection(started_cluster):
    """A statement of a multi-statement simple-query message that fails before writing anything is
    at a clean statement boundary: the server answers with `ErrorResponse` + `ReadyForQuery` and the
    session stays usable, even though an earlier statement of the same message already produced
    output. The recovery checkpoint is therefore per statement, not per message."""
    node = cluster.instances["node"]
    sock = _pg_connect_raw(node, "default", "123", "default")

    def send(message_type, body):
        sock.sendall(message_type + struct.pack("!i", 4 + len(body)) + body)

    try:
        for text in (
            b"BEGIN; EXECUTE missing_stmt(1)",
            b"SELECT 1; DEALLOCATE missing_stmt",
        ):
            send(b"Q", text + b"\x00")
            seen = _pg_read_until(sock, b"Z")
            assert b"E" in seen, (text, seen)

            send(b"Q", b"SELECT 20260903\x00")
            seen = _pg_read_until(sock, b"Z")
            assert b"20260903" in seen[b"D"], (text, seen)
    finally:
        sock.close()


def test_kill_query_cancels_copy_from_stdin_stalled_inside_a_frame(started_cluster):
    """A `CopyData` frame is not read as a whole: a client may announce a large frame and then stall
    in the middle of it, and an external `KILL QUERY` must still take effect promptly - the frame
    body is staged in the pieces the socket delivers, with a cancellation check between them. Once
    the client finishes the frame the connection resynchronizes: the rest of the announced body is
    skipped as payload, so the copy ends with `57014 query_canceled` and a `ReadyForQuery` instead of
    a protocol error. Nothing reaches the target table."""
    node = cluster.instances["node"]

    node.query(
        "CREATE TABLE copy_stall_target (n UInt64) ENGINE = MergeTree ORDER BY n",
        password="123",
    )

    frame_body_size = 100_000
    head = b"1\n2\n"
    sock = _pg_connect_raw(node, "default", "123", "default")
    try:
        query = b"COPY copy_stall_target FROM STDIN\x00"
        sock.sendall(b"Q" + struct.pack("!i", 4 + len(query)) + query)
        # `CopyInResponse` - the server is ready for the payload.
        _pg_read_until(sock, b"G")

        # One frame announced in full, only the first few bytes of it sent: the rest never arrives
        # until this test decides so.
        sock.sendall(b"d" + struct.pack("!i", 4 + frame_body_size) + head)

        def staged_copy_count():
            # Poll over HTTP: a `clickhouse-client` round trip through `docker exec` can take
            # seconds under sanitizers, which would blur the promptness this test is about.
            return node.http_query(
                "SELECT count() FROM system.processes"
                " WHERE query_id LIKE 'postgres:%' AND query LIKE '%copy_stall_target%'",
                user="default",
                password="123",
            ).strip()

        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if staged_copy_count() == "1":
                break
            time.sleep(0.05)
        else:
            raise AssertionError("the COPY insert did not show up in the process list")

        node.query(
            "KILL QUERY WHERE query_id LIKE 'postgres:%'"
            " AND query LIKE '%copy_stall_target%' ASYNC",
            password="123",
        )

        # The kill must take effect while the client is stalled inside the frame, not when the rest
        # of the frame arrives.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if staged_copy_count() == "0":
                break
            time.sleep(0.05)
        else:
            raise AssertionError(
                "the killed COPY stayed in the process list while the client was stalled mid-frame"
            )

        # Finish the announced frame and the copy: the connection has to come back to
        # `ReadyForQuery` with the cancellation reported, which it can only do by treating the
        # remainder of the frame as payload.
        sock.sendall(b"x" * (frame_body_size - len(head)))
        sock.sendall(b"c" + struct.pack("!i", 4))
        seen = _pg_read_until(sock, b"Z")
        assert b"E" in seen, f"the client was not told about the cancellation: {seen}"
        assert b"57014" in seen[b"E"], seen[b"E"]

        # And the connection is usable afterwards.
        query = b"SELECT 20260810\x00"
        sock.sendall(b"Q" + struct.pack("!i", 4 + len(query)) + query)
        seen = _pg_read_until(sock, b"Z")
        assert b"20260810" in seen[b"D"], seen
    finally:
        sock.close()

    assert (
        node.query("SELECT count() FROM copy_stall_target", password="123").strip()
        == "0"
    )
    node.query("DROP TABLE copy_stall_target SYNC", password="123")


def test_restricted_user_catalog_visibility(started_cluster):
    """The pg_namespace / pg_class compatibility views must expose only the
    metadata visible to the session user: a user granted a single table must
    not be able to enumerate other databases or ungranted tables through
    them."""
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("CREATE DATABASE IF NOT EXISTS pg_visible_db")
    cur.execute("CREATE DATABASE IF NOT EXISTS pg_hidden_db")
    cur.execute(
        "CREATE TABLE IF NOT EXISTS pg_visible_db.t_granted (id Int32) ENGINE = Memory"
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS pg_visible_db.t_ungranted (id Int32) ENGINE = Memory"
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS pg_hidden_db.t_hidden (id Int32) ENGINE = Memory"
    )
    cur.execute(
        "CREATE USER IF NOT EXISTS pg_narrow IDENTIFIED WITH plaintext_password BY 'narrow123'"
    )
    cur.execute("GRANT SELECT ON pg_visible_db.t_granted TO pg_narrow")
    ch.close()

    narrow = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="pg_narrow",
        password="narrow123",
        dbname="pg_visible_db",
    )
    cur = narrow.cursor()

    # pg_namespace must list the granted database but not unrelated ones.
    cur.execute("SELECT nspname FROM pg_namespace")
    namespaces = {row[0] for row in cur.fetchall()}
    assert "pg_visible_db" in namespaces
    assert "pg_hidden_db" not in namespaces

    # pg_class (behind psql's \d) must list only the granted table.
    cur.execute("SELECT relname FROM pg_class WHERE relname != ''")
    relations = {row[0] for row in cur.fetchall()}
    assert "t_granted" in relations
    assert "t_ungranted" not in relations
    assert "t_hidden" not in relations

    narrow.close()

    # Clean up
    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("DROP USER IF EXISTS pg_narrow")
    cur.execute("DROP DATABASE IF EXISTS pg_visible_db")
    cur.execute("DROP DATABASE IF EXISTS pg_hidden_db")
    ch.close()


def test_catalog_qualifier_is_case_insensitive(started_cluster):
    """PostgreSQL folds unquoted identifiers to lower case, so a bare `PG_CATALOG`
    qualifier names the same schema as `pg_catalog` and must be stripped as well.
    A quoted identifier keeps its case in PostgreSQL, so `"PG_CATALOG"` is a
    different (and non-existent) schema and must not be rewritten."""
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()

    for qualifier in ["pg_catalog", "PG_CATALOG", "Pg_Catalog", '"pg_catalog"']:
        cur.execute(f"SELECT count() FROM {qualifier}.pg_namespace")
        assert int(cur.fetchall()[0][0]) > 0, qualifier

        # 1259 is the oid of `pg_class` itself, which is always on the search path.
        cur.execute(f"SELECT {qualifier}.pg_table_is_visible(1259)")
        assert str(cur.fetchall()[0][0]) in ("1", "True"), qualifier

    # A quoted qualifier in a different case is a different schema in PostgreSQL,
    # and there is no such database here.
    with pytest.raises(psycopg.errors.Error):
        cur.execute('SELECT count() FROM "PG_CATALOG".pg_namespace')

    ch.close()


def test_catalog_oids_are_unique(started_cluster):
    """The synthesized oids of the emulated catalog are used as join keys by
    PostgreSQL clients, so they have to be unique: `pg_class.relnamespace` must
    resolve to exactly one `pg_namespace` row, and no two relations may share
    an oid."""
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("CREATE DATABASE IF NOT EXISTS pg_oids_db")
    for i in range(16):
        cur.execute(f"CREATE DATABASE IF NOT EXISTS pg_oids_extra_{i}")
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS pg_oids_db.t_{i} (id Int32) ENGINE = Memory"
        )
    ch.close()

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        dbname="pg_oids_db",
    )
    cur = ch.cursor()

    cur.execute("SELECT oid, nspname FROM pg_namespace")
    namespaces = cur.fetchall()
    oids = [int(row[0]) for row in namespaces]
    assert len(oids) == len(set(oids))

    # `pg_class` lists the relations of every database, each under its own namespace.
    cur.execute("SELECT oid, relname FROM pg_class WHERE relname != ''")
    relations = cur.fetchall()
    relation_oids = [int(row[0]) for row in relations]
    assert len(relation_oids) == len(set(relation_oids))
    # The oid spaces of namespaces and relations must not overlap either.
    assert not (set(oids) & set(relation_oids))

    # The join psql performs behind `\d` must match exactly one namespace per relation.
    # Relations can appear between the two queries (the server creates `system.*_log`
    # tables lazily on the first flush), so do not compare the row counts of separate
    # snapshots: check instead that no relation is matched by more than one namespace.
    cur.execute(
        "SELECT c.oid, c.relname, n.nspname FROM pg_class AS c "
        "JOIN pg_namespace AS n ON n.oid = c.relnamespace WHERE c.relname != ''"
    )
    joined = cur.fetchall()
    joined_oids = [int(row[0]) for row in joined]
    assert len(joined_oids) == len(set(joined_oids))
    assert sorted(row[1] for row in joined if row[2] == "pg_oids_db") == sorted(
        f"t_{i}" for i in range(16)
    )

    ch.close()

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("DROP DATABASE IF EXISTS pg_oids_db")
    for i in range(16):
        cur.execute(f"DROP DATABASE IF EXISTS pg_oids_extra_{i}")
    ch.close()


def test_catalog_table_oids_differ_across_databases(started_cluster):
    """A session can switch the current database with `USE`, and `pg_class` then lists
    the tables of the new one. Two same-named tables in two databases are different
    objects, so their oids must differ - otherwise an oid a client remembered in the
    first database silently resolves to the other table after the switch."""
    node = started_cluster.instances["node"]

    databases = ["pg_oids_qualified_a", "pg_oids_qualified_b"]

    def connect(dbname=None):
        return psycopg.connect(
            host=node.ip_address,
            port=server_port,
            user="default",
            password="123",
            **({"dbname": dbname} if dbname else {}),
        )

    ch = connect()
    cur = ch.cursor()
    for database in databases:
        cur.execute(f"DROP DATABASE IF EXISTS {database}")
        cur.execute(f"CREATE DATABASE {database}")
        cur.execute(f"CREATE TABLE {database}.oid_probe (id Int32) ENGINE = Memory")
    ch.close()

    # `pg_class` lists the tables of every database; the one an unqualified name refers to is the
    # visible one, which is in the current database.
    visible_probe = "SELECT oid FROM pg_class WHERE relname = 'oid_probe' AND pg_table_is_visible(oid)"

    ch = connect(databases[0])
    cur = ch.cursor()
    cur.execute("SELECT oid FROM pg_class WHERE relname = 'oid_probe'")
    oids = [int(row[0]) for row in cur.fetchall()]
    assert len(oids) == 2
    assert oids[0] != oids[1]

    # Inside a single session that switches the database with `USE`, the oid remembered before the
    # switch must not name the other table after it.
    cur.execute(visible_probe)
    remembered = int(cur.fetchall()[0][0])
    cur.execute(f"USE {databases[1]}")
    cur.execute(visible_probe)
    after_switch = int(cur.fetchall()[0][0])
    ch.close()

    assert remembered != after_switch
    assert {remembered, after_switch} == set(oids)

    ch = connect()
    cur = ch.cursor()
    for database in databases:
        cur.execute(f"DROP DATABASE IF EXISTS {database}")
    ch.close()


def test_catalog_oids_are_stable(started_cluster):
    """An oid identifies an object, and PostgreSQL clients are allowed to remember
    one and use it in a later query of the session, so the oid of a database or a
    table must not change when unrelated objects appear or disappear."""
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("DROP DATABASE IF EXISTS pg_stable_oids_db")
    cur.execute("DROP DATABASE IF EXISTS pg_stable_oids_aaa")
    cur.execute("CREATE DATABASE pg_stable_oids_db")
    cur.execute("CREATE TABLE pg_stable_oids_db.zzz (id Int32) ENGINE = Memory")
    ch.close()

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        dbname="pg_stable_oids_db",
    )
    ch.autocommit = True
    cur = ch.cursor()

    def read_oids():
        cur.execute("SELECT oid FROM pg_namespace WHERE nspname = 'pg_stable_oids_db'")
        namespace_oid = int(cur.fetchall()[0][0])
        cur.execute("SELECT oid, relnamespace FROM pg_class WHERE relname = 'zzz'")
        row = cur.fetchall()[0]
        return namespace_oid, int(row[0]), int(row[1])

    before = read_oids()
    assert before[0] == before[2]

    # Both names sort before the existing ones, which is what a scheme numbering
    # the objects by their position in the sorted list of names would shift.
    cur.execute("CREATE DATABASE pg_stable_oids_aaa")
    cur.execute("CREATE TABLE pg_stable_oids_db.aaa (id Int32) ENGINE = Memory")
    assert read_oids() == before

    # The new objects get oids of their own.
    cur.execute("SELECT oid FROM pg_namespace WHERE nspname = 'pg_stable_oids_aaa'")
    assert int(cur.fetchall()[0][0]) != before[0]
    cur.execute("SELECT oid FROM pg_class WHERE relname = 'aaa'")
    assert int(cur.fetchall()[0][0]) != before[1]

    # Neither does dropping them again shift anything.
    cur.execute("DROP DATABASE pg_stable_oids_aaa")
    cur.execute("DROP TABLE pg_stable_oids_db.aaa")
    assert read_oids() == before
    ch.close()

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    cur.execute("DROP DATABASE IF EXISTS pg_stable_oids_db")
    cur.execute("DROP DATABASE IF EXISTS pg_stable_oids_aaa")
    ch.close()


def test_catalog_oids_do_not_depend_on_a_colliding_peer(started_cluster):
    """Two names whose hashes collide must still be two objects: the oids are assigned
    per session rather than derived from a truncated hash of the name, so they stay
    unique, and the join behind psql's `\\d` tells the two databases apart. These two
    names are a real collision of `sipHash64(name) % 2000000000`, which is 7242078 for
    both."""
    node = started_cluster.instances["node"]
    colliding = ["collision_probe_121841", "collision_probe_264544"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    for name in colliding:
        cur.execute(f"DROP DATABASE IF EXISTS {name}")
    cur.execute(f"CREATE DATABASE {colliding[0]}")
    cur.execute(f"CREATE TABLE {colliding[0]}.{colliding[0]} (id Int32) ENGINE = Memory")
    cur.execute(f"CREATE TABLE {colliding[0]}.{colliding[1]} (id Int32) ENGINE = Memory")
    ch.close()

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
        dbname=colliding[0],
    )
    ch.autocommit = True
    cur = ch.cursor()

    def read_oids():
        cur.execute(f"SELECT oid FROM pg_namespace WHERE nspname = '{colliding[0]}'")
        namespace = int(cur.fetchall()[0][0])
        cur.execute(f"SELECT oid, relnamespace FROM pg_class WHERE relname = '{colliding[0]}'")
        relation = cur.fetchall()[0]
        return namespace, int(relation[0]), int(relation[1])

    before = read_oids()

    # Creating the colliding database neither renumbers the object that is already there
    # nor shares its oid.
    cur.execute(f"CREATE DATABASE {colliding[1]}")
    assert read_oids() == before
    cur.execute(f"SELECT oid FROM pg_namespace WHERE nspname = '{colliding[1]}'")
    assert int(cur.fetchall()[0][0]) != before[0]

    # A table in each database: the join resolves each of them to its own database.
    cur.execute(f"CREATE TABLE {colliding[1]}.only_in_peer (id Int32) ENGINE = Memory")
    cur.execute(
        "SELECT c.relname, n.nspname FROM pg_class AS c "
        "JOIN pg_namespace AS n ON n.oid = c.relnamespace "
        f"WHERE n.nspname IN ('{colliding[0]}', '{colliding[1]}') ORDER BY c.relname, n.nspname"
    )
    assert cur.fetchall() == [
        (colliding[0], colliding[0]),
        (colliding[1], colliding[0]),
        ("only_in_peer", colliding[1]),
    ]

    # Neither does dropping it again renumber anything.
    cur.execute(f"DROP DATABASE {colliding[1]}")
    assert read_oids() == before
    ch.close()

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    cur = ch.cursor()
    for name in colliding:
        cur.execute(f"DROP DATABASE IF EXISTS {name}")
    ch.close()


def test_catalog_constants_match_postgresql(started_cluster):
    """The emulated catalog copies constants of PostgreSQL: the OIDs of the built-in
    types, functions, schemas, catalog tables and access methods, and the type names
    that `format_type` prints. A PostgreSQL client may resolve an object by such a
    constant alone, so each of them has to be the value that PostgreSQL has. Compare
    them with the PostgreSQL server of this cluster instead of a list written by hand:
    every built-in row that ClickHouse shows must be a row of PostgreSQL."""
    node = started_cluster.instances["node"]

    ch = psycopg.connect(
        host=node.ip_address,
        port=server_port,
        user="default",
        password="123",
    )
    pg = psycopg.connect(
        host=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
        user=pg_user,
        password=pg_pass,
        dbname=pg_db,
        autocommit=True,
    )

    def fetch(connection, query):
        cur = connection.cursor()
        cur.execute(query)
        # The two servers describe the same value with different types (`oid` and
        # `int8`, `name` and `varchar`), so compare the text of the values.
        return {tuple(str(value) for value in row) for row in cur.fetchall()}

    def check_rows_exist_in_postgresql(query, expected_rows=None):
        clickhouse_rows = fetch(ch, query)
        postgresql_rows = fetch(pg, query)
        assert clickhouse_rows, query
        if expected_rows is not None:
            assert len(clickhouse_rows) == expected_rows, (query, sorted(clickhouse_rows))
        assert clickhouse_rows <= postgresql_rows, (
            query,
            sorted(clickhouse_rows - postgresql_rows),
        )

    # OIDs from 16384 (`FirstNormalObjectId`) are not constants: PostgreSQL gives them
    # to the objects that users create.
    built_in = "oid < 16384"

    # All columns of the emulated `pg_type` except `typcategory` (see below) and
    # `typreceive`, which is zero on purpose: the server has no binary input.
    check_rows_exist_in_postgresql(
        "SELECT oid, typnamespace, typname, typrelid, typnotnull, typtype, typelem, typbasetype "
        f"FROM pg_type WHERE {built_in}"
    )
    # `char` (18) has the category 'S' in ClickHouse, as up to PostgreSQL 14.
    # PostgreSQL 15 moved it to the category 'Z'.
    check_rows_exist_in_postgresql(
        f"SELECT oid, typcategory FROM pg_type WHERE {built_in} AND oid != 18"
    )

    # The names of all types of `pg_type`, without a type modifier and with a `NULL` one.
    check_rows_exist_in_postgresql(
        f"SELECT oid, format_type(oid, -1), format_type(oid, NULL) FROM pg_type WHERE {built_in}"
    )
    # Types and type modifiers that `format_type` knows and `pg_type` does not list:
    # the arrays of the range types, the array of `timestamp`, the blank-padded character
    # type (the only one where a `NULL` modifier and -1 give different names), and
    # the modifiers of `numeric` and `timestamp`.
    for oid, type_modifier in [
        (3905, "-1"),
        (3907, "-1"),
        (3909, "-1"),
        (3911, "-1"),
        (3913, "-1"),
        (3927, "-1"),
        (1115, "-1"),
        (1115, "3"),
        (1042, "NULL"),
        (1042, "-1"),
        (1042, "4"),
        (1042, "5"),
        (1042, "14"),
        (1700, "655366"),
        (1231, "655366"),
        (1114, "3"),
        (1184, "0"),
    ]:
        check_rows_exist_in_postgresql(f"SELECT format_type({oid}, {type_modifier})")

    # PostgreSQL has exactly these six built-in range types.
    check_rows_exist_in_postgresql(
        "SELECT rngtypid, rngsubtype, rngmultitypid FROM pg_range", expected_rows=6
    )

    check_rows_exist_in_postgresql(f"SELECT oid, proname FROM pg_proc WHERE {built_in}")

    # The other schemas of the emulated `pg_namespace` have no fixed OID in PostgreSQL.
    check_rows_exist_in_postgresql(
        "SELECT oid, nspname FROM pg_namespace WHERE nspname IN ('pg_catalog', 'pg_toast')",
        expected_rows=2,
    )

    # The catalog tables. The rows without a name are samples of each `relkind`,
    # which do not stand for a relation of PostgreSQL.
    check_rows_exist_in_postgresql(
        "SELECT oid, relname, relnamespace, relowner, relam, relkind "
        "FROM pg_class WHERE relnamespace = 11 AND relname != ''"
    )

    # The columns of the catalog tables. The emulated tables have fewer columns than
    # the tables of PostgreSQL and declare some of them with other types, so compare
    # the names only. `attelemnotnull` exists only in the emulation.
    check_rows_exist_in_postgresql(
        "SELECT attrelid, attname FROM pg_attribute "
        "WHERE attrelid < 16384 AND attname != 'attelemnotnull'"
    )

    check_rows_exist_in_postgresql("SELECT oid, amname, amtype FROM pg_am")

    ch.close()
    pg.close()
