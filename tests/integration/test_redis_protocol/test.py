import logging
import socket
import struct
import time

import pytest
from redis import Redis, exceptions

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/redis.xml"],
    user_configs=["configs/users.xml"],
)

server_port = 9006


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # cluster.start waits only for the native protocol port.
        # The server opens the Redis compatibility port a bit later.
        node.wait_for_log_line("Redis compatibility protocol")

        node.query(
            """
            CREATE TABLE IF NOT EXISTS name_surname_map
            (
                name String,
                surname String,
                age UInt8,
                city String
            )
            ENGINE = Join(ANY, LEFT, name)
            """
        )
        node.query(
            """
            INSERT INTO name_surname_map (name, surname, age, city) VALUES
            ('Alice', 'Smith', 30, 'New York'),
            ('Bob', 'Johnson', 25, 'Los Angeles'),
            ('Charlie', 'Brown', 28, 'Chicago'),
            ('Diana', 'Williams', 32, 'Houston'),
            ('Ethan', 'Taylor', 23, 'Phoenix'),
            ('Frank', '', 27, '')
            """
        )
        node.query("CREATE USER IF NOT EXISTS pass_user IDENTIFIED WITH plaintext_password BY 'secret'")
        node.query("GRANT SELECT ON default.name_surname_map TO pass_user")
        node.query("CREATE USER IF NOT EXISTS limited_user IDENTIFIED WITH plaintext_password BY 'secret'")
        # An unsupported `Join` variant: `joinGet` only works for `ANY LEFT`.
        node.query(
            """
            CREATE TABLE IF NOT EXISTS all_join_map (name String, surname String)
            ENGINE = Join(ALL, LEFT, name)
            """
        )
        # A value column whose type cannot be wrapped in `Nullable`, so a missing
        # key would not be representable as Nil.
        node.query(
            """
            CREATE TABLE IF NOT EXISTS array_value_map (name String, tags Array(String))
            ENGINE = Join(ANY, LEFT, name)
            """
        )
        # A `LowCardinality` value column has to become `LowCardinality(Nullable(String))`,
        # because `LowCardinality(String)` cannot be wrapped in `Nullable`.
        node.query(
            """
            CREATE TABLE IF NOT EXISTS lc_value_map (name String, surname LowCardinality(String))
            ENGINE = Join(ANY, LEFT, name)
            """
        )
        node.query("INSERT INTO lc_value_map VALUES ('Alice', 'Smith'), ('Frank', '')")
        # A `LowCardinality(Nullable(String))` key is a string key as well.
        node.query(
            """
            CREATE TABLE IF NOT EXISTS lc_nullable_key_map (name LowCardinality(Nullable(String)), surname String)
            ENGINE = Join(ANY, LEFT, name)
            """
        )
        node.query("INSERT INTO lc_nullable_key_map VALUES ('Alice', 'Smith'), ('Frank', '')")
        node.query("CREATE USER IF NOT EXISTS policy_user IDENTIFIED WITH plaintext_password BY 'secret'")
        node.query("GRANT SELECT ON default.name_surname_map TO policy_user")
        yield cluster
    except Exception as ex:
        logging.exception(ex)
        raise
    finally:
        cluster.shutdown()


@pytest.fixture()
def redis_client(started_cluster):
    client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port)
    yield client
    client.close()


def test_basic_commands(redis_client):
    assert redis_client.ping()

    value = redis_client.echo("Hello world")
    assert value == b"Hello world"

    # An empty string is a valid bulk string, not Nil.
    assert redis_client.echo("") == b""

    assert redis_client.quit()


def test_select(redis_client):
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.get("Alice")
    assert "Redis db not set" in str(resp_err.value)

    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.select(42)
    assert "DB index is out of range" in str(resp_err.value)

    assert redis_client.select(0)


def test_hash_db(redis_client):
    assert redis_client.select(0)

    assert redis_client.hget("Alice", "city") == b"New York"
    assert redis_client.hget("Alice", "surname") == b"Smith"
    assert redis_client.hmget("Bob", "surname", "city") == [b"Johnson", b"Los Angeles"]

    # Non-string values are returned in their text representation.
    assert redis_client.hget("Alice", "age") == b"30"

    # A stored empty string is an empty bulk string, not Nil.
    assert redis_client.hget("Frank", "city") == b""

    # Unknown key: sent as Nil.
    assert redis_client.hget("Mark", "surname") is None
    assert redis_client.hget("Mark", "age") is None
    assert redis_client.hmget("Mark", "surname", "age") == [None, None]

    # A hash database does not support string commands.
    with pytest.raises(exceptions.ResponseError):
        redis_client.get("Alice")

    # Unknown column.
    with pytest.raises(exceptions.ResponseError):
        redis_client.hget("Alice", "no_such_column")


def test_string_db(redis_client):
    assert redis_client.select(1)

    assert redis_client.get("Alice") == b"Smith"
    assert redis_client.mget("Alice", "Bob", "Charlie") == [
        b"Smith",
        b"Johnson",
        b"Brown",
    ]

    # A stored empty string is an empty bulk string, not Nil,
    # while an unknown key is sent as Nil.
    assert redis_client.get("Frank") == b""
    assert redis_client.mget("Frank", "Mark", "Alice") == [b"", None, b"Smith"]

    # Unknown key: sent as Nil.
    assert redis_client.get("Mark") is None

    # A string database does not support hash commands.
    with pytest.raises(exceptions.ResponseError):
        redis_client.hget("Alice", "city")


def test_auth(started_cluster):
    ip = started_cluster.get_instance_ip("node")

    # Explicit authentication with a user name and a password.
    client = Redis(host=ip, port=server_port, username="pass_user", password="secret")
    assert client.select(1)
    assert client.get("Alice") == b"Smith"
    client.close()

    # Wrong password: the client sends AUTH on connect and the server rejects it.
    client = Redis(host=ip, port=server_port, username="pass_user", password="wrong")
    with pytest.raises(Exception) as err:
        client.ping()
    assert "Authentication failed" in str(err.value) or "invalid username-password pair" in str(err.value)
    client.close()

    # A user without the SELECT grant on the mapped table is refused by `SELECT` already:
    # the state of the mapped table must not be observable without the privilege on it.
    client = Redis(host=ip, port=server_port, username="limited_user", password="secret")
    with pytest.raises(exceptions.ResponseError) as resp_err:
        client.select(1)
    assert "Not enough privileges" in str(resp_err.value)
    client.close()


def test_unprivileged_user_cannot_probe_the_mapped_table(started_cluster):
    # A user without the SELECT grant must get the same answer for a database mapped to a
    # working table (0, 1), to an absent one (2), to a table that cannot serve lookups (3)
    # and to one with an unrepresentable value column (5), so that the state of the backing
    # table cannot be probed through the error message.
    ip = started_cluster.get_instance_ip("node")
    client = Redis(host=ip, port=server_port, username="limited_user", password="secret")
    try:
        for db in (0, 1, 2, 3, 5):
            with pytest.raises(exceptions.ResponseError) as resp_err:
                client.select(db)
            assert "Not enough privileges" in str(resp_err.value)

        # A database that is not configured at all exposes nothing about a table.
        with pytest.raises(exceptions.ResponseError) as resp_err:
            client.select(200)
        assert "DB index is out of range" in str(resp_err.value)
    finally:
        client.close()


def test_unsupported_join_variant(redis_client):
    # `Join(ALL, LEFT, ...)` cannot serve lookups, and this has to be reported
    # by `SELECT`, not by the first `GET`.
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.select(3)
    assert "does not support get requests" in str(resp_err.value)


def test_unrepresentable_value_column(redis_client):
    # An `Array` value cannot be wrapped in `Nullable`, so a missing key could not be
    # distinguished from a present one. This has to be reported by `SELECT`, not by
    # the first `GET`.
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.select(5)
    assert "cannot be used for get requests" in str(resp_err.value)


def test_key_column_is_not_readable(redis_client):
    # `joinGet` only serves the non-key columns of a `Join` table, so the key column
    # cannot be looked up. It is refused with an explicit error instead of the misleading
    # `StorageJoin doesn't contain column` one.

    # A string database whose value_column is the key column is rejected by `SELECT`,
    # not by the first `GET`.
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.select(7)
    assert "key column" in str(resp_err.value)
    assert "cannot be read by get requests" in str(resp_err.value)

    # A hash field naming the key column is rejected, and the other fields of the same
    # request are not answered partially.
    assert redis_client.select(0)
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.hget("Alice", "name")
    assert "cannot be read by get requests" in str(resp_err.value)
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.hmget("Alice", "surname", "name")
    assert "cannot be read by get requests" in str(resp_err.value)

    # The connection is still usable afterwards.
    assert redis_client.hget("Alice", "surname") == b"Smith"


def test_table_is_resolved_for_every_request(started_cluster, redis_client):
    node.query(
        """
        CREATE TABLE recreated_map (name String, surname String)
        ENGINE = Join(ANY, LEFT, name)
        """
    )
    node.query("INSERT INTO recreated_map VALUES ('Alice', 'Smith')")

    assert redis_client.select(2)
    assert redis_client.get("Alice") == b"Smith"

    # Recreating the table with different data must be visible to the already connected client.
    node.query("DROP TABLE recreated_map SYNC")
    node.query(
        """
        CREATE TABLE recreated_map (name String, surname String)
        ENGINE = Join(ANY, LEFT, name)
        """
    )
    node.query("INSERT INTO recreated_map VALUES ('Alice', 'Jones')")
    assert redis_client.get("Alice") == b"Jones"

    # A dropped table must not keep serving data either.
    node.query("DROP TABLE recreated_map SYNC")
    with pytest.raises(exceptions.ResponseError) as resp_err:
        redis_client.get("Alice")
    assert "recreated_map" in str(resp_err.value)


def test_mapping_is_reread_after_reload_config(started_cluster, redis_client):
    for table, surname in (("reload_map_before", "Smith"), ("reload_map_after", "Jones")):
        node.query(
            f"""
            CREATE TABLE {table} (name String, surname String)
            ENGINE = Join(ANY, LEFT, name)
            """
        )
        node.query(f"INSERT INTO {table} VALUES ('Alice', '{surname}')")

    assert redis_client.select(4)
    assert redis_client.get("Alice") == b"Smith"

    config_path = "/etc/clickhouse-server/config.d/redis.xml"
    node.replace_in_config(config_path, "reload_map_before", "reload_map_after")
    try:
        node.query("SYSTEM RELOAD CONFIG")

        # The new mapping has to be visible to the already connected client: the listener is not
        # restarted by `SYSTEM RELOAD CONFIG` as long as the port stays the same.
        assert redis_client.get("Alice") == b"Jones"

        # And to a newly connected client as well.
        new_client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port)
        try:
            assert new_client.select(4)
            assert new_client.get("Alice") == b"Jones"
        finally:
            new_client.close()

        # Removing the mapping stops exposing the table.
        node.replace_in_config(config_path, "<_4>", "<_200>")
        node.replace_in_config(config_path, "</_4>", "</_200>")
        node.query("SYSTEM RELOAD CONFIG")
        with pytest.raises(exceptions.ResponseError) as resp_err:
            redis_client.get("Alice")
        assert "Redis database 4 is not configured" in str(resp_err.value)

        # A configuration changed at runtime is validated with the same rules as at startup.
        node.replace_in_config(config_path, "<_200>", "<_04>")
        node.replace_in_config(config_path, "</_200>", "</_04>")
        node.query("SYSTEM RELOAD CONFIG")
        with pytest.raises(exceptions.ResponseError) as resp_err:
            redis_client.select(1)
        assert "without leading zeros" in str(resp_err.value)

        node.replace_in_config(config_path, "<_04>", "<_256>")
        node.replace_in_config(config_path, "</_04>", "</_256>")
        node.query("SYSTEM RELOAD CONFIG")
        with pytest.raises(exceptions.ResponseError) as resp_err:
            redis_client.select(1)
        assert "out of range" in str(resp_err.value)
    finally:
        for tag in ("_200", "_04", "_256"):
            node.replace_in_config(config_path, f"<{tag}>", "<_4>")
            node.replace_in_config(config_path, f"</{tag}>", "</_4>")
        node.replace_in_config(config_path, "reload_map_after", "reload_map_before")
        node.query("SYSTEM RELOAD CONFIG")
        for table in ("reload_map_before", "reload_map_after"):
            node.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_mget_returns_values_of_all_keys(redis_client):
    # All the keys of one `MGET` are looked up in a single request, in the order they were sent.
    assert redis_client.select(1)
    assert redis_client.mget("Bob", "Alice", "Mark", "Bob", "Frank") == [
        b"Johnson",
        b"Smith",
        None,
        b"Johnson",
        b"",
    ]


def send_raw_request(started_cluster, request):
    sock = socket.create_connection((started_cluster.get_instance_ip("node"), server_port), timeout=30)
    try:
        sock.sendall(request)
        return sock.recv(4096)
    finally:
        sock.close()


def test_oversized_length_prefixes(started_cluster):
    # The array length is client-controlled and must be rejected before anything is allocated for it.
    response = send_raw_request(started_cluster, b"*100000000\r\n$4\r\nMGET\r\n")
    assert response.startswith(b"-ERR ")
    assert b"exceeds the maximum allowed" in response

    # The same for the length of a bulk string.
    response = send_raw_request(started_cluster, b"*2\r\n$3\r\nGET\r\n$1000000000\r\n")
    assert response.startswith(b"-ERR ")
    assert b"exceeds the maximum allowed" in response


def test_many_tiny_keys_are_rejected(started_cluster):
    # A command with a huge number of tiny arguments is small on the wire, but every argument is
    # held several times over on the server, so the number of elements is limited on its own.
    # The header alone must be enough for the rejection: nothing of the payload is read.
    response = send_raw_request(started_cluster, b"*1048576\r\n$4\r\nMGET\r\n" + b"$1\r\na\r\n" * 16)
    assert response.startswith(b"-ERR ")
    assert b"exceeds the maximum allowed" in response

    # A command that stays under the element limit is still accepted.
    keys = 1024
    request = b"*%d\r\n$4\r\nMGET\r\n" % (keys + 1) + b"$1\r\na\r\n" * keys
    sock = socket.create_connection(
        (started_cluster.get_instance_ip("node"), server_port), timeout=30
    )
    try:
        sock.sendall(b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n" + request)
        response = b""
        # `SELECT` answers `+OK`, `MGET` answers an array of Nils, one per key.
        while response.count(b"\r\n") < keys + 2:
            chunk = sock.recv(65536)
            assert chunk
            response += chunk
    finally:
        sock.close()
    assert response.startswith(b"+OK\r\n*%d\r\n" % keys)
    assert b"-ERR " not in response


def test_low_cardinality_value_column(redis_client):
    # `LowCardinality(String)` is a common type for values, and a missing key still has to be Nil.
    assert redis_client.select(6)
    assert redis_client.get("Alice") == b"Smith"
    assert redis_client.get("Frank") == b""
    assert redis_client.get("Mark") is None
    assert redis_client.mget("Alice", "Mark", "Frank") == [b"Smith", None, b""]


def test_low_cardinality_nullable_key_column(redis_client):
    # The key is unwrapped from both `LowCardinality` and `Nullable` when it is checked to be a string.
    assert redis_client.select(8)
    assert redis_client.get("Alice") == b"Smith"
    assert redis_client.get("Frank") == b""
    assert redis_client.get("Mark") is None
    assert redis_client.mget("Alice", "Mark", "Frank") == [b"Smith", None, b""]


def test_row_policy_is_rejected(started_cluster):
    # A lookup goes straight to the storage and does not evaluate the row policy filter,
    # so a table the user has a row policy on must not be served at all.
    node.query(
        "CREATE ROW POLICY redis_policy ON default.name_surname_map USING name = 'Alice' TO policy_user"
    )
    try:
        client = Redis(
            host=started_cluster.get_instance_ip("node"),
            port=server_port,
            username="policy_user",
            password="secret",
        )
        try:
            with pytest.raises(exceptions.ResponseError) as resp_err:
                client.select(1)
            assert "row policy is applied" in str(resp_err.value)
        finally:
            client.close()

        # A user the policy is not for does not see the rows either, exactly as with a regular
        # `SELECT`: a table with row policies is hidden from everyone they do not apply to.
        with pytest.raises(exceptions.ResponseError) as resp_err:
            redis_client_get(started_cluster, 1, "Alice")
        assert "row polic" in str(resp_err.value)
    finally:
        node.query("DROP ROW POLICY redis_policy ON default.name_surname_map")

    # Once the policy is gone, the table is served again.
    assert redis_client_get(started_cluster, 1, "Alice") == b"Smith"


def redis_client_get(started_cluster, db, key):
    client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port)
    try:
        assert client.select(db)
        return client.get(key)
    finally:
        client.close()


def test_error_does_not_desynchronize_connection(started_cluster):
    # An error response must consume the whole command: otherwise the unread arguments would be
    # interpreted as the beginning of the next command and every subsequent reply would be bogus.
    sock = socket.create_connection((started_cluster.get_instance_ip("node"), server_port), timeout=30)
    try:
        # An unsupported command with arguments.
        sock.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
        assert sock.recv(4096).startswith(b"-ERR ")

        # The connection is still usable.
        sock.sendall(b"*1\r\n$4\r\nPING\r\n")
        assert sock.recv(4096) == b"+PONG\r\n"

        # A known command with a wrong number of arguments.
        sock.sendall(b"*3\r\n$3\r\nGET\r\n$1\r\nk\r\n$5\r\nextra\r\n")
        assert sock.recv(4096).startswith(b"-ERR ")

        sock.sendall(b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n")
        assert sock.recv(4096) == b"$5\r\nhello\r\n"

        # An error message containing line breaks (here from the binary-safe command name) must still
        # be a single reply: otherwise the client would read its tail as the reply to the next command.
        sock.sendall(b"*1\r\n$6\r\nX\r\n+OK\r\n" + b"*1\r\n$4\r\nPING\r\n")
        response = b""
        while response.count(b"\r\n") < 2:
            chunk = sock.recv(4096)
            assert chunk
            response += chunk
        error, pong = response.split(b"\r\n", 1)
        assert error.startswith(b"-ERR ")
        assert pong == b"+PONG\r\n"
    finally:
        sock.close()


def test_memory_limit_applies_to_lookups(started_cluster):
    # A small request repeating a key with a large value must not bypass the memory limits of the user.
    node.query("INSERT INTO name_surname_map (name, surname) VALUES ('BigValue', repeat('x', 1000000))")
    node.query("DROP USER IF EXISTS memory_user")
    node.query("CREATE USER memory_user IDENTIFIED WITH plaintext_password BY 'secret' SETTINGS max_memory_usage = 20000000")
    node.query("GRANT SELECT ON default.name_surname_map TO memory_user")
    # A `LowCardinality` value is not repeated in the lookup result, which keeps only its index for
    # every occurrence of the key, so the limit has to be enforced on the reply as well.
    node.query("INSERT INTO lc_value_map (name, surname) VALUES ('BigValue', repeat('x', 1000000))")
    node.query("GRANT SELECT ON default.lc_value_map TO memory_user")

    client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="memory_user", password="secret")
    try:
        assert client.select(1)
        with pytest.raises(exceptions.ResponseError, match="memory limit exceeded"):
            client.mget(["BigValue"] * 64)

        # A request within the limit still works on the same connection.
        assert client.get("BigValue") == b"x" * 1000000

        assert client.select(6)
        with pytest.raises(exceptions.ResponseError, match="memory limit exceeded"):
            client.mget(["BigValue"] * 64)
        assert client.mget(["BigValue"] * 2) == [b"x" * 1000000] * 2
    finally:
        client.close()
        node.query("DROP USER IF EXISTS memory_user")


def test_connection_stops_working_after_credentials_expire(started_cluster):
    # `VALID UNTIL` must be enforced for every command, not only by `AUTH`: an already
    # authenticated connection must stop working once the credentials expire.
    node.query("DROP USER IF EXISTS expiring_user")
    expiry = node.query("SELECT toString(now() + INTERVAL 3 SECOND)").strip()
    node.query(f"CREATE USER expiring_user IDENTIFIED WITH plaintext_password BY 'secret' VALID UNTIL '{expiry}'")
    node.query("GRANT SELECT ON default.name_surname_map TO expiring_user")

    client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="expiring_user", password="secret")
    try:
        assert client.select(1)
        assert client.get("Alice") == b"Smith"

        # The check is `now > valid_until` with second precision.
        while int(node.query(f"SELECT now() > toDateTime('{expiry}') + 1").strip()) != 1:
            time.sleep(0.5)

        with pytest.raises(exceptions.ResponseError, match="expired"):
            client.get("Alice")
    finally:
        client.close()
        node.query("DROP USER IF EXISTS expiring_user")


def test_client_reset_with_pending_reply(started_cluster):
    # A reply that cannot be sent because the client has reset the connection must only close that
    # connection: the server has to keep serving the other clients.
    node.query("INSERT INTO name_surname_map (name, surname) VALUES ('ResetValue', repeat('x', 1000000))")

    sock = socket.create_connection((started_cluster.get_instance_ip("node"), server_port), timeout=30)
    try:
        # The reply (64 MB) is much larger than the socket buffers, so the server is still sending it
        # when the connection is reset.
        request = b"*65\r\n$4\r\nMGET\r\n" + b"$10\r\nResetValue\r\n" * 64
        sock.sendall(b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n" + request)
        assert sock.recv(4096)
        # Close with a reset instead of an orderly shutdown.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    finally:
        sock.close()

    node.wait_for_log_line("Redis connection failed")
    assert redis_client_get(started_cluster, 1, "Alice") == b"Smith"
    assert node.query("SELECT 1") == "1\n"


def test_quota_applies_to_commands(started_cluster):
    # The data commands are accounted against the quota of the user, as SQL queries are.
    node.query("DROP USER IF EXISTS quota_user")
    node.query("CREATE USER quota_user IDENTIFIED WITH plaintext_password BY 'secret'")
    node.query("GRANT SELECT ON default.name_surname_map TO quota_user")
    try:
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX queries = 3 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(1)
            assert client.get("Alice") == b"Smith"
            assert client.get("Bob") == b"Johnson"
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.get("Alice")
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # The rows of the results are accounted too.
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX result_rows = 3 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(1)
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.mget("Alice", "Bob", "Charlie", "Diana")
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # Failed commands are accounted as errors.
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX errors = 1 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(0)
            for _ in range(2):
                with pytest.raises(exceptions.ResponseError, match="There is no column"):
                    client.hget("Alice", "no_such_column")
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.hget("Alice", "surname")
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # The execution time of the lookups is accounted too.
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX execution_time = 0.000001 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(1)
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.get("Alice")
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # The commands of one kind share a normalized query hash, whatever their keys are.
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX queries_per_normalized_hash = 2 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(1)
            assert client.get("Alice") == b"Smith"
            assert client.get("Bob") == b"Johnson"
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.get("Charlie")
            # A command of another kind has its own normalized query hash.
            assert client.mget("Alice") == [b"Smith"]
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # The quotas over profile events apply: a quota exhausted by SQL queries rejects the commands,
        # and the commands consume it themselves.
        # A query that crosses the limit still finishes, so the second one exhausts the quota. A query
        # without `FROM` is exempt from quotas, so the queries read the table.
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX Query = 1 TO quota_user")
        for _ in range(2):
            node.query("SELECT count() FROM default.name_surname_map", user="quota_user", password="secret")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.select(1)
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX Query = 2 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(1)
            assert client.get("Alice") == b"Smith"
            assert client.get("Bob") == b"Johnson"
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.get("Charlie")
        finally:
            client.close()
        assert "QUOTA_EXCEEDED" in node.query_and_get_error(
            "SELECT count() FROM default.name_surname_map", user="quota_user", password="secret"
        )
        node.query("DROP QUOTA redis_quota")

        # The events of a finished command are charged too, not only `Query`: its time, ...
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX QueryTimeMicroseconds = 1 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            # A command that crosses the limit still finishes, and it takes a few commands to spend
            # more than a microsecond for sure.
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                for _ in range(10):
                    client.select(1)
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # ... its failure, ...
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX FailedQuery = 1 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(0)
            for _ in range(2):
                with pytest.raises(exceptions.ResponseError, match="There is no column"):
                    client.hget("Alice", "no_such_column")
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.hget("Alice", "surname")
        finally:
            client.close()
        node.query("DROP QUOTA redis_quota")

        # ... and the bytes of its reply, which is sent after the command has been executed.
        node.query("CREATE QUOTA redis_quota FOR INTERVAL 1 hour MAX NetworkSendBytes = 20 TO quota_user")
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="quota_user", password="secret")
        try:
            assert client.select(1)
            assert client.get("Alice") == b"Smith"
            assert client.get("Bob") == b"Johnson"
            with pytest.raises(exceptions.ResponseError, match="Quota .* has been exceeded"):
                client.get("Charlie")
        finally:
            client.close()
    finally:
        node.query("DROP QUOTA IF EXISTS redis_quota")
        node.query("DROP USER IF EXISTS quota_user")


def test_result_limits_apply_to_commands(started_cluster):
    # The `max_result_rows` and `max_result_bytes` limits of the user apply to the lookups. A reply has to
    # contain an entry for every requested key, so an oversized result is rejected even with
    # `result_overflow_mode = 'break'`, instead of being truncated.
    node.query("DROP USER IF EXISTS rows_user, bytes_user")
    node.query(
        "CREATE USER rows_user IDENTIFIED WITH plaintext_password BY 'secret' "
        "SETTINGS max_result_rows = 1, result_overflow_mode = 'break'"
    )
    node.query("CREATE USER bytes_user IDENTIFIED WITH plaintext_password BY 'secret' SETTINGS max_result_bytes = 1")
    node.query("GRANT SELECT ON default.name_surname_map TO rows_user, bytes_user")
    try:
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="rows_user", password="secret")
        try:
            assert client.select(1)
            assert client.get("Alice") == b"Smith"
            with pytest.raises(exceptions.ResponseError, match="Limit for result exceeded"):
                client.mget("Alice", "Bob")
            assert client.mget("Bob") == [b"Johnson"]
        finally:
            client.close()

        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="bytes_user", password="secret")
        try:
            assert client.select(1)
            with pytest.raises(exceptions.ResponseError, match="Limit for result exceeded"):
                client.get("Alice")
            assert client.select(0)
            with pytest.raises(exceptions.ResponseError, match="Limit for result exceeded"):
                client.hmget("Alice", ["surname", "city"])
        finally:
            client.close()
    finally:
        node.query("DROP USER IF EXISTS rows_user, bytes_user")


def test_time_limit_applies_to_commands(started_cluster):
    # A lookup has no pipeline executor, so it checks the cancellation and the time limit of its
    # query itself (the same check that makes `KILL QUERY` stop it).
    node.query("DROP USER IF EXISTS slow_user")
    node.query("CREATE USER slow_user IDENTIFIED WITH plaintext_password BY 'secret' SETTINGS max_execution_time = 0.000001")
    node.query("GRANT SELECT ON default.name_surname_map TO slow_user")
    try:
        client = Redis(host=started_cluster.get_instance_ip("node"), port=server_port, username="slow_user", password="secret")
        try:
            with pytest.raises(exceptions.ResponseError, match="Timeout exceeded"):
                client.select(1)
            # The connection stays usable.
            assert client.ping()
        finally:
            client.close()
    finally:
        node.query("DROP USER IF EXISTS slow_user")
