"""Regression test for the interserver-marker authentication bypass.

Before the fix, a client could enter interserver mode by sending the
`USER_INTERSERVER_MARKER` user even when the named cluster was not
configured with a `<secret>`. Once in interserver mode, the client
could exercise pre-auth protocol packets (e.g. `TablesStatusRequest`)
that rely on a `fake_interserver_context` and learn information about
local tables without ever proving knowledge of the cluster secret.

The fix in `receiveHello` rejects the marker at the Hello phase when
the named cluster does not exist or has no `<secret>` configured. The
rejection closes the connection without serializing the exception back
(an unauthenticated peer must not receive anything, not even whether
the named cluster exists), and is recorded in `system.session_log` as
a `LoginFailure` so the rejected probes stay visible to operators.

It also covers the per-query secret hash over a cluster with a `<secret>`:
from protocol revision 54503 each field of the hash is prefixed with its
size, so moving bytes from `initial_user` into `query_id` no longer keeps
the hash, and a Hello that lowers the revision of such an initiator is
refused. From protocol revision 54504 the hash also covers `initial_address`,
which the shard uses for the `HOST` check of the initial user.
"""

import hashlib
import socket
import time

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/config.d/clusters.xml",
        "configs/config.d/session_log.xml",
    ],
    user_configs=[
        "configs/users.d/profiles.xml",
    ],
)

USER_INTERSERVER_MARKER = " INTERSERVER SECRET "


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def encode_varuint(n):
    """Encode an integer as a VarUInt (7 bits per byte, MSB continuation)."""
    buf = bytearray()
    while n >= 0x80:
        buf.append((n & 0x7F) | 0x80)
        n >>= 7
    buf.append(n & 0x7F)
    return bytes(buf)


def encode_string(s):
    """Encode a string as VarUInt length prefix + UTF-8 bytes."""
    if isinstance(s, str):
        s = s.encode("utf-8")
    return encode_varuint(len(s)) + s


def build_interserver_hello(cluster_name, tcp_protocol_version=54471, salt=b"A" * 32):
    """Build a native protocol Hello packet that enters the interserver
    path with the given cluster name and salt."""
    parts = []

    # Client::Hello = 0
    parts.append(encode_varuint(0))
    parts.append(encode_string(b"test"))  # client_name
    parts.append(encode_varuint(24))  # version_major
    parts.append(encode_varuint(1))  # version_minor
    parts.append(encode_varuint(tcp_protocol_version))
    parts.append(encode_string(b""))  # default_db
    parts.append(encode_string(USER_INTERSERVER_MARKER))  # user
    parts.append(encode_string(b""))  # password — empty for interserver

    # The server then calls `processClusterNameAndSalt` which reads
    # cluster and salt, both as length-prefixed strings (the salt is
    # capped at 32 bytes by the `max_string_size` argument).
    parts.append(encode_string(cluster_name))
    parts.append(encode_string(salt))

    return b"".join(parts)


def send_hello_and_classify_response(node, packet):
    """Connect, send the packet, return ('exception', body) or
    ('closed', None) depending on how the server reacted.
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    try:
        sock.connect((node.ip_address, 9000))
        sock.sendall(packet)
        try:
            response = sock.recv(65536)
        except (ConnectionResetError, BrokenPipeError):
            return ("closed", None)
        if not response:
            return ("closed", None)
        # Server::Exception = 2
        if response[0] == 2:
            return ("exception", response)
        return ("other", response)
    finally:
        sock.close()


def test_unknown_cluster_rejected(started_cluster):
    """Sending the interserver marker with a cluster that does not
    exist must be rejected by closing the connection without returning
    anything — an unauthenticated peer must not even learn whether the
    cluster exists."""
    packet = build_interserver_hello(b"nonexistent_cluster_for_test")
    kind, _ = send_hello_and_classify_response(node, packet)
    assert kind == "closed", (
        f"Server did not silently reject interserver marker with unknown cluster, got: {kind}"
    )


def test_cluster_without_secret_rejected(started_cluster):
    """Sending the interserver marker with a cluster that exists but
    has no `<secret>` configured must also be rejected — this is the
    primary attack vector fixed by `receiveHello`."""
    packet = build_interserver_hello(b"no_secret_cluster")
    kind, _ = send_hello_and_classify_response(node, packet)
    assert kind == "closed", (
        f"Server did not silently reject interserver marker for secret-less cluster, got: {kind}"
    )
    # The server must log `AUTHENTICATION_FAILED` for the rejected
    # marker — confirm the rejection happened in `receiveHello`, not
    # because of some unrelated parsing error.
    assert node.contains_in_log(
        "Interserver authentication failed: cluster 'no_secret_cluster' is not configured with a secret"
    ), "Expected AUTHENTICATION_FAILED log message for cluster without secret"
    # The rejection must stay visible to operators: it is routed through
    # `Session::onAuthenticationFailure`, which emits a `LoginFailure`
    # row into `system.session_log`.
    node.query("SYSTEM FLUSH LOGS session_log")
    assert (
        int(
            node.query(
                "SELECT count() FROM system.session_log "
                "WHERE type = 'LoginFailure' AND interface = 'TCP_Interserver' "
                "AND failure_reason LIKE '%is not configured with a secret%'"
            )
        )
        > 0
    ), "Expected a LoginFailure row in system.session_log for the rejected interserver marker"


def test_old_protocol_revision_rejected(started_cluster):
    """Interserver mode needs a revision that carries the server nonce (54462);
    an older peer is rejected in the handshake, before its cluster is looked up."""
    packet = build_interserver_hello(b"no_secret_cluster", tcp_protocol_version=54461)
    kind, _ = send_hello_and_classify_response(node, packet)
    assert kind == "closed", (
        f"Server did not silently reject interserver marker with an old revision, got: {kind}"
    )
    failure_reason = "Interserver mode is not supported for client protocol revision 54461, the minimum is 54462"
    assert node.contains_in_log(failure_reason)
    node.query("SYSTEM FLUSH LOGS session_log")
    assert (
        int(
            node.query(
                "SELECT count() FROM system.session_log "
                "WHERE type = 'LoginFailure' AND interface = 'TCP_Interserver' "
                f"AND failure_reason = '{failure_reason}'"
            )
        )
        > 0
    )


# An empty Data block signals end of input, so the server runs the query to completion.
EMPTY_DATA_BLOCK = b"".join(
    [
        encode_varuint(2),  # Client::Data
        encode_string(b""),  # temporary table name
        encode_varuint(1),  # BlockInfo field: is_overflows
        b"\x00",  # is_overflows = false
        encode_varuint(2),  # BlockInfo field: bucket_num
        (-1).to_bytes(4, "little", signed=True),  # bucket_num = -1
        encode_varuint(0),  # end of BlockInfo
        encode_varuint(0),  # columns
        encode_varuint(0),  # rows
    ]
)


def read_until_idle(connection):
    """The server keeps the connection open after the result, so read until it goes idle."""
    response = b""
    connection.settimeout(5)
    try:
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            response += chunk
    except (socket.timeout, ConnectionResetError, BrokenPipeError):
        pass
    return response


def send_forged_secondary_query(user, password, query, forged_initial_user):
    """Send one query over a plain (non-interserver) connection, forging query_kind=SECONDARY_QUERY
    and a client-chosen initial_user. Return the raw bytes the server sends back."""
    # A revision accepted by the server but below DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS
    # (54470): new enough for the quota-key addendum field, old enough to avoid chunked framing and
    # its negotiation, so the Hello, addendum, Query and Data packets are plain back-to-back bytes.
    client_revision = 54462

    # A regular (non-interserver) Hello: authenticates as a normal user with a password.
    hello = b"".join(
        [
            encode_varuint(0),  # Client::Hello
            encode_string(b"test"),  # client_name
            encode_varuint(24),  # version_major
            encode_varuint(1),  # version_minor
            encode_varuint(client_revision),
            encode_string(b""),  # default database
            encode_string(user),
            encode_string(password),
        ]
    )
    addendum = encode_string(b"")  # quota key

    # A Query packet that claims to be a SECONDARY_QUERY on behalf of another initial_user.
    client_info = b"".join(
        [
            b"\x02",  # query_kind = SECONDARY_QUERY
            encode_string(forged_initial_user),  # forged initial_user
            encode_string(b""),  # initial_query_id
            encode_string(b"127.0.0.1:9000"),  # initial_address
            (0).to_bytes(8, "little"),  # initial_query_start_time_microseconds
            b"\x01",  # interface = TCP
            encode_string(b""),  # os_user
            encode_string(b""),  # client_hostname
            encode_string(b"test"),  # client_name
            encode_varuint(24),  # version_major
            encode_varuint(1),  # version_minor
            encode_varuint(client_revision),  # client_tcp_protocol_version
            encode_string(b""),  # quota_key
            encode_varuint(0),  # distributed_depth
            encode_varuint(0),  # version_patch
            b"\x00",  # no OpenTelemetry trace context
            encode_varuint(0),  # collaborate_with_initiator
            encode_varuint(0),  # obsolete_count_participating_replicas
            encode_varuint(0),  # number_of_current_replica
        ]
    )
    query_packet = b"".join(
        [
            encode_varuint(1),  # Client::Query
            encode_string(b""),  # query_id
            client_info,
            encode_string(b""),  # end of settings
            encode_string(b"\x00" * 32),  # interserver hash (ignored without the secret handshake)
            encode_varuint(2),  # stage = Complete
            encode_varuint(0),  # compression disabled
            encode_string(query),
            encode_string(b""),  # end of parameters
        ]
    )

    packet = hello + addendum + query_packet + EMPTY_DATA_BLOCK
    with socket.create_connection((node.ip_address, 9000), timeout=20) as connection:
        connection.sendall(packet)
        return read_until_idle(connection)


def test_forged_secondary_query_cannot_impersonate_on_secret_cluster(started_cluster):
    """A user forges a SECONDARY_QUERY and reads a Distributed table over a secret cluster. The attacker
    never gets the admin-only data: a query impersonating 'admin' is not forwarded, and an empty
    initial_user means the authenticated user (the shard would otherwise authenticate it as no user,
    i.e. with full access)."""
    try:
        # A table only `admin` may read, exposed through a Distributed table over the secret cluster.
        node.query(
            "CREATE TABLE default.secret_data (secret String) ENGINE = MergeTree ORDER BY secret"
        )
        node.query("INSERT INTO default.secret_data VALUES ('TOP_SECRET_ADMIN_ONLY')")
        node.query(
            "CREATE TABLE default.secret_dist AS default.secret_data "
            "ENGINE = Distributed(secret_cluster, default, secret_data)"
        )
        node.query("CREATE USER admin IDENTIFIED WITH no_password HOST ANY")
        node.query("GRANT SELECT ON default.secret_data TO admin")
        # The attacker may read only the Distributed table, never the secret table directly.
        node.query("CREATE USER attacker IDENTIFIED WITH no_password HOST ANY")
        node.query("GRANT SELECT ON default.secret_dist TO attacker")

        for forged_initial_user, expected_error in [
            # Another user's name is refused at the interserver-secret boundary.
            (b"admin", b"Refusing to forward a query over the cluster secret"),
            # An empty name means the authenticated user, which has no access on the shard.
            (b"", b"attacker: Not enough privileges"),
        ]:
            response = send_forged_secondary_query(
                user=b"attacker",
                password=b"",
                query="SELECT secret FROM default.secret_dist",
                forged_initial_user=forged_initial_user,
            )

            # The attacker must not obtain the admin-only data.
            assert b"TOP_SECRET_ADMIN_ONLY" not in response
            assert expected_error in response
    finally:
        node.query("DROP TABLE IF EXISTS default.secret_dist SYNC")
        node.query("DROP TABLE IF EXISTS default.secret_data SYNC")
        node.query("DROP USER IF EXISTS attacker, admin")


def test_mixed_secret_and_insecure_cluster_rejected(started_cluster):
    """A non-secret Distributed table whose shard re-forwards over a secret one leaves the shard with
    initial_user != current_user, so the fix rejects it instead of laundering an unverified
    initiator (the non-secret hop cannot vouch for it)."""
    try:
        node.query(
            "CREATE TABLE default.mixed_data (secret String) ENGINE = MergeTree ORDER BY secret"
        )
        node.query("INSERT INTO default.mixed_data VALUES ('TOP_SECRET_ADMIN_ONLY')")
        # A non-secret Distributed table (outer) whose shard reads a secret Distributed table (inner).
        node.query(
            "CREATE TABLE default.mixed_inner_dist AS default.mixed_data "
            "ENGINE = Distributed(secret_cluster, default, mixed_data)"
        )
        node.query(
            "CREATE TABLE default.mixed_outer_dist AS default.mixed_data "
            "ENGINE = Distributed(insecure_cluster, default, mixed_inner_dist)"
        )
        # A non-default user, so the shard sees initial_user (mixed_user) != current_user (default).
        node.query("CREATE USER mixed_user IDENTIFIED WITH no_password HOST ANY")
        node.query("GRANT SELECT ON default.* TO mixed_user")

        error = node.query_and_get_error(
            "SELECT secret FROM default.mixed_outer_dist", user="mixed_user"
        )
        assert "Refusing to forward a query over the cluster secret" in error
    finally:
        node.query("DROP TABLE IF EXISTS default.mixed_outer_dist SYNC")
        node.query("DROP TABLE IF EXISTS default.mixed_inner_dist SYNC")
        node.query("DROP TABLE IF EXISTS default.mixed_data SYNC")
        node.query("DROP USER IF EXISTS mixed_user")


# From this revision on, each field of the per-query secret hash is length-prefixed, and the salt of
# the initiator starts with `SALT_MARKER_V3` (DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3).
REVISION_V3 = 54503
# From this revision on, the client addendum ends with the query plan serialization range and formats
# (DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE).
REVISION_QUERY_PLAN_SERIALIZATION_RANGE = 54502
SALT_MARKER_V3 = b"hash_v3:"
# From this revision on, the hash also covers `initial_address`, and the salt of the initiator starts with
# `SALT_MARKER_V4` (DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V4).
REVISION_V4 = 54504
SALT_MARKER_V4 = b"hash_v3:hash_v4:"
CLUSTER_SECRET = b"interserver_secret_for_test"


def recv_exact(connection, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = connection.recv(n - len(buf))
        if not chunk:
            raise EOFError()
        buf.extend(chunk)
    return bytes(buf)


def read_varuint(connection):
    x = 0
    for i in range(9):
        b = recv_exact(connection, 1)[0]
        x |= (b & 0x7F) << (7 * i)
        if not (b & 0x80):
            break
    return x


def read_string(connection):
    return recv_exact(connection, read_varuint(connection))


def open_interserver_connection(revision, salt):
    """Complete an interserver handshake at `revision` (54500 or later) over `secret_cluster`.
    Returns the connection and the nonce of the server."""
    connection = socket.create_connection((node.ip_address, 9000), timeout=20)
    connection.settimeout(20)
    connection.sendall(build_interserver_hello(b"secret_cluster", revision, salt))
    assert read_varuint(connection) == 0  # Server::Hello
    read_string(connection)  # server name
    read_varuint(connection)  # version major
    read_varuint(connection)  # version minor
    read_varuint(connection)  # revision
    parallel_replicas_protocol_version = read_varuint(connection)
    read_string(connection)  # timezone
    read_string(connection)  # display name
    read_varuint(connection)  # version patch
    read_string(connection)  # proto_caps.send
    read_string(connection)  # proto_caps.recv
    for _ in range(read_varuint(connection)):  # password complexity rules
        read_string(connection)
        read_string(connection)
    nonce = int.from_bytes(recv_exact(connection, 8), "little")
    # The rest of the server Hello is not needed. Addendum: quota key, chunked caps, parallel replicas.
    addendum = (
        encode_string(b"")
        + encode_string(b"notchunked")
        + encode_string(b"notchunked")
        + encode_varuint(parallel_replicas_protocol_version)
    )
    if revision >= REVISION_QUERY_PLAN_SERIALIZATION_RANGE:
        # The min and max query plan serialization versions and the plan formats. This client sends no plan.
        addendum += encode_varuint(0) + encode_varuint(0) + encode_varuint(0)
    connection.sendall(addendum)
    return connection, nonce


def build_interserver_query(
    revision, query_id, initial_user, query, auth_hash, initial_address=b"127.0.0.1:9000"
):
    """A SECONDARY_QUERY `Query` packet, laid out as `Connection::sendQuery` and `ClientInfo::write`."""
    client_info = b"".join(
        [
            b"\x02",  # query_kind = SECONDARY_QUERY
            encode_string(initial_user),
            encode_string(b""),  # initial_query_id
            encode_string(initial_address),
            (0).to_bytes(8, "little"),  # initial_query_start_time_microseconds
            b"\x01",  # interface = TCP
            encode_string(b""),  # os_user
            encode_string(b""),  # client_hostname
            encode_string(b"test"),  # client_name
            encode_varuint(24),  # version_major
            encode_varuint(1),  # version_minor
            encode_varuint(revision),  # client_tcp_protocol_version
            encode_string(b""),  # quota_key
            encode_varuint(0),  # distributed_depth
            encode_varuint(0),  # version_patch
            b"\x00",  # no OpenTelemetry trace context
            encode_varuint(0),  # collaborate_with_initiator
            encode_varuint(0),  # obsolete_count_participating_replicas
            encode_varuint(0),  # number_of_current_replica
            encode_varuint(0),  # script_query_number
            encode_varuint(0),  # script_line_number
            b"\x00",  # no JWT
            encode_string(b""),  # client_agent
            b"\x00",  # is_internal
            b"\x00",  # no current roles
            encode_string(b""),  # http_host
            encode_string(b""),  # tls_sni
        ]
    )
    return b"".join(
        [
            encode_varuint(1),  # Client::Query
            encode_string(query_id),
            client_info,
            encode_string(b""),  # end of settings
            encode_string(b"\x00"),  # external roles: an empty list
            encode_string(auth_hash),
            encode_varuint(2),  # stage = Complete
            encode_varuint(0),  # compression disabled
            encode_string(query),
            encode_string(b""),  # end of parameters
            EMPTY_DATA_BLOCK,
        ]
    )


def legacy_hash(fields):
    return hashlib.sha256(b"".join(fields)).digest()


def framed_hash(fields):
    # From `REVISION_V3` on the current roles are always a field, empty when the initiator sends none.
    return hashlib.sha256(
        b"".join(str(len(f)).encode() + b":" + f for f in fields + [b""])
    ).digest()


def hash_with_address(fields, initial_address):
    # From `REVISION_V4` on the initial address is the last field, after the current roles.
    return hashlib.sha256(
        b"".join(str(len(f)).encode() + b":" + f for f in fields + [b"", initial_address])
    ).digest()


def send_query_with_initial_address(hashed_address, sent_address, query):
    """Send a `REVISION_V4` SECONDARY_QUERY of the user `host_limited` whose hash covers `hashed_address`
    while the packet carries `sent_address`, as a relay that rewrites the address would do."""
    salt = SALT_MARKER_V4 + b"A" * 16
    query_id = b"initial_address_query_id"
    connection, nonce = open_interserver_connection(REVISION_V4, salt)
    with connection:
        fields = [salt, str(nonce).encode(), CLUSTER_SECRET, query, query_id, b"host_limited", b"\x00"]
        connection.sendall(
            build_interserver_query(
                REVISION_V4,
                query_id,
                b"host_limited",
                query,
                hash_with_address(fields, hashed_address),
                initial_address=sent_address,
            )
        )
        return read_until_idle(connection)


def send_interserver_query(revision, salt, hash_function, hashed, sent, query):
    """Send a SECONDARY_QUERY whose hash covers `hashed` = (query_id, initial_user) while the packet
    carries `sent`, as a relay that moves bytes between the two fields would do."""
    connection, nonce = open_interserver_connection(revision, salt)
    with connection:
        fields = [salt, str(nonce).encode(), CLUSTER_SECRET, query, *hashed, b"\x00"]
        connection.sendall(
            build_interserver_query(revision, *sent, query, hash_function(fields))
        )
        return read_until_idle(connection)


def count_login_failures(failure_reason):
    node.query("SYSTEM FLUSH LOGS session_log")
    return int(
        node.query(
            "SELECT count() FROM system.session_log "
            "WHERE type = 'LoginFailure' AND interface = 'TCP_Interserver' "
            f"AND failure_reason = '{failure_reason}'"
        )
    )


def wait_for_log_growth(needle, baseline, timeout=60):
    """The verdict is logged while the connection handler unwinds, so wait for it."""
    deadline = time.monotonic() + timeout
    while int(node.count_in_log(needle)) <= baseline and time.monotonic() < deadline:
        time.sleep(0.5)
    return int(node.count_in_log(needle))


@pytest.fixture
def secret_data(started_cluster):
    """A table that the user `limited` may not read."""
    node.query(
        "CREATE TABLE default.secret_data (secret String) ENGINE = MergeTree ORDER BY secret"
    )
    node.query("INSERT INTO default.secret_data VALUES ('TOP_SECRET_ADMIN_ONLY')")
    node.query("CREATE USER limited IDENTIFIED WITH no_password HOST ANY")
    try:
        yield b"SELECT * FROM default.secret_data"
    finally:
        node.query("DROP TABLE IF EXISTS default.secret_data SYNC")
        node.query("DROP USER IF EXISTS limited")


def test_framed_hash_binds_initial_user(secret_data):
    """Moving `initial_user` into `query_id` keeps the concatenation of the fields, so it kept the
    legacy hash and left an empty `initial_user`, which a shard runs with no user (full access)."""
    salt = SALT_MARKER_V3 + b"A" * 24
    query_id = b"framed_hash_query_id"

    # The hash is accepted and the shard authenticates `limited`, whose grants apply.
    response = send_interserver_query(
        REVISION_V3, salt, framed_hash, (query_id, b"limited"), (query_id, b"limited"), secret_data
    )
    assert b"Not enough privileges" in response
    assert b"TOP_SECRET_ADMIN_ONLY" not in response

    failure_reason = "Interserver authentication failed"
    needle = "Interserver authentication failed. (AUTHENTICATION_FAILED)"
    log_before = int(node.count_in_log(needle))
    session_log_before = count_login_failures(failure_reason)

    response = send_interserver_query(
        REVISION_V3, salt, framed_hash, (query_id, b"limited"), (query_id + b"limited", b""), secret_data
    )
    assert b"TOP_SECRET_ADMIN_ONLY" not in response
    assert wait_for_log_growth(needle, log_before) > log_before
    assert count_login_failures(failure_reason) > session_log_before


def test_legacy_hash_from_older_initiator(secret_data):
    """An initiator older than `REVISION_V3` still authenticates with the legacy hash."""
    query_id = b"legacy_hash_query_id"
    response = send_interserver_query(
        REVISION_V3 - 1, b"A" * 32, legacy_hash, (query_id, b"limited"), (query_id, b"limited"), secret_data
    )
    assert b"Not enough privileges" in response
    assert b"TOP_SECRET_ADMIN_ONLY" not in response


@pytest.fixture
def host_limited_data(started_cluster):
    """A table that the user `host_limited` may read, but only from 10.0.0.0/8."""
    node.query(
        "CREATE TABLE default.host_limited_data (value String) ENGINE = MergeTree ORDER BY value"
    )
    node.query("INSERT INTO default.host_limited_data VALUES ('READ_FROM_ALLOWED_ADDRESS')")
    node.query("CREATE USER host_limited IDENTIFIED WITH no_password HOST IP '10.0.0.0/8'")
    node.query("GRANT SELECT ON default.host_limited_data TO host_limited")
    try:
        yield b"SELECT * FROM default.host_limited_data"
    finally:
        node.query("DROP TABLE IF EXISTS default.host_limited_data SYNC")
        node.query("DROP USER IF EXISTS host_limited")


def test_hash_binds_initial_address(host_limited_data):
    """The shard checks the `HOST` restriction of the initial user against `initial_address`, so a relay
    that replaces a denied address with an allowed one must break the hash."""
    allowed = b"10.9.8.7:12345"
    denied = b"192.0.2.123:2222"

    response = send_query_with_initial_address(allowed, allowed, host_limited_data)
    assert b"READ_FROM_ALLOWED_ADDRESS" in response

    needle = "Interserver authentication failed. (AUTHENTICATION_FAILED)"
    log_before = int(node.count_in_log(needle))
    response = send_query_with_initial_address(denied, allowed, host_limited_data)
    assert b"READ_FROM_ALLOWED_ADDRESS" not in response
    assert wait_for_log_growth(needle, log_before) > log_before


@pytest.mark.parametrize(
    "revision, salt",
    [
        pytest.param(REVISION_V3, SALT_MARKER_V3 + b"A" * 24, id="v3"),
        pytest.param(REVISION_V4, SALT_MARKER_V4 + b"A" * 16, id="v4"),
    ],
)
def test_downgraded_initiator_rejected(started_cluster, revision, salt):
    """The salt of an initiator carries a marker of its hash that every hash covers, so a relay that
    lowers the revision in both Hello packets to fall back to an older hash is refused."""
    failure_reason = (
        f"Interserver authentication failed: the initiator uses the secret hash of protocol revision "
        f"{revision}, but declares revision {revision - 1}"
    )
    log_before = int(node.count_in_log(failure_reason))
    session_log_before = count_login_failures(failure_reason)

    kind, _ = send_hello_and_classify_response(
        node, build_interserver_hello(b"secret_cluster", revision - 1, salt)
    )
    assert kind == "closed"
    assert wait_for_log_growth(failure_reason, log_before) > log_before
    assert count_login_failures(failure_reason) > session_log_before

    # The same salt with the revision it implies, and an older initiator's salt, are accepted.
    for accepted_revision, accepted_salt in [(revision, salt), (REVISION_V3 - 1, b"A" * 32)]:
        kind, response = send_hello_and_classify_response(
            node, build_interserver_hello(b"secret_cluster", accepted_revision, accepted_salt)
        )
        assert kind == "other" and response[0] == 0, (accepted_revision, accepted_salt, kind)
