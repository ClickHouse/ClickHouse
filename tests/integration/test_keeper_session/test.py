import re
import socket
import struct
import threading
import time
import uuid
from datetime import datetime

import pytest
from kazoo.exceptions import NoNodeError, NodeExistsError

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", main_configs=["configs/keeper_config1.xml"], stay_alive=True
)

node2 = cluster.add_instance(
    "node2", main_configs=["configs/keeper_config2.xml"], stay_alive=True
)

node3 = cluster.add_instance(
    "node3", main_configs=["configs/keeper_config3.xml"], stay_alive=True
)

bool_struct = struct.Struct("B")
int_struct = struct.Struct("!i")
int_int_struct = struct.Struct("!ii")
int_int_long_struct = struct.Struct("!iiq")

int_long_int_long_struct = struct.Struct("!iqiq")
long_struct = struct.Struct("!q")
multiheader_struct = struct.Struct("!iBi")
reply_header_struct = struct.Struct("!iqi")
stat_struct = struct.Struct("!qqqqiiiqiiq")

# Protocol version Keeper sends when it rejects a connection.
KEEPER_PROTOCOL_VERSION_CONNECTION_REJECT = 42


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def destroy_zk_client(zk):
    try:
        if zk:
            zk.stop()
            zk.close()
    except Exception:
        pass


def wait_nodes():
    keeper_utils.wait_nodes(cluster, [node1, node2, node3])


def get_fake_zk(nodename, timeout=30.0):
    return keeper_utils.get_fake_zk(cluster, nodename, timeout=timeout)


def get_keeper_socket(node_name):
    return keeper_utils.get_keeper_socket(cluster, node_name)


def write_buffer(bytes):
    if bytes is None:
        return int_struct.pack(-1)
    else:
        return int_struct.pack(len(bytes)) + bytes


def read_buffer(bytes, offset):
    length = int_struct.unpack_from(bytes, offset)[0]
    offset += int_struct.size
    if length < 0:
        return None, offset
    else:
        index = offset
        offset += length
        return bytes[index : index + length], offset


def handshake(
    node_name=node1.name, session_timeout=1000, session_id=0, full_reply=False
):
    client = None
    try:
        client = get_keeper_socket(node_name)
        protocol_version = 0
        last_zxid_seen = 0
        session_passwd = b"\x00" * 16
        read_only = 0

        # Handshake serialize and deserialize code is from 'kazoo.protocol.serialization'.

        # serialize handshake
        req = bytearray()
        req.extend(
            int_long_int_long_struct.pack(
                protocol_version, last_zxid_seen, session_timeout, session_id
            )
        )
        req.extend(write_buffer(session_passwd))
        req.extend([1 if read_only else 0])
        # add header
        req = int_struct.pack(45) + req
        print("handshake request - len:", req.hex(), len(req))

        # send request
        client.send(req)
        data = client.recv(1_000)

        # deserialize response
        print("handshake response - len:", data.hex(), len(data))
        # ignore header
        offset = 4
        proto_version, negotiated_timeout, session_id = int_int_long_struct.unpack_from(
            data, offset
        )
        offset += int_int_long_struct.size
        password, offset = read_buffer(data, offset)
        try:
            read_only = bool_struct.unpack_from(data, offset)[0] == 1
            offset += bool_struct.size
        except struct.error:
            read_only = False

        print("negotiated_timeout - session_id", negotiated_timeout, session_id)
        if full_reply:
            (reply_length,) = int_struct.unpack_from(data, 0)
            rest = data[int_struct.size + reply_length :]
            while chunk := client.recv(1_000):
                rest += chunk
            return proto_version, negotiated_timeout, session_id, rest
        return negotiated_timeout, session_id
    finally:
        if client is not None:
            client.close()


def test_session_timeout(started_cluster):
    wait_nodes()

    negotiated_timeout, _ = handshake(node1.name, session_timeout=1000, session_id=0)
    assert negotiated_timeout == 5000

    negotiated_timeout, _ = handshake(node1.name, session_timeout=8000, session_id=0)
    assert negotiated_timeout == 8000

    negotiated_timeout, _ = handshake(node1.name, session_timeout=20000, session_id=0)
    assert negotiated_timeout == 10000


def test_handshake_to_continue_session_is_expired(started_cluster):
    wait_nodes()
    negotiated_timeout, session_id = handshake(
        node1.name, session_timeout=8000, session_id=0
    )
    assert negotiated_timeout == 8000 and session_id > 0
    # Keeper cannot restore a session, so a request to continue one must not be answered with a new session.
    # The expired reply is the last thing the server sends before it closes the connection.
    assert handshake(
        node1.name, session_timeout=8000, session_id=session_id, full_reply=True
    ) == (0, 0, 0, b"")

    try:
        node2.stop_clickhouse()
        node3.stop_clickhouse()
        keeper_utils.wait_until_quorum_lost(cluster, node1)
        # A rejected client gets no session id that it would send back as the session to continue.
        assert handshake(
            node1.name, session_timeout=8000, session_id=0, full_reply=True
        ) == (KEEPER_PROTOCOL_VERSION_CONNECTION_REJECT, 8000, 0, b"")
        assert handshake(
            node1.name, session_timeout=8000, session_id=session_id, full_reply=True
        ) == (0, 0, 0, b"")
    finally:
        node2.start_clickhouse()
        node3.start_clickhouse()
        wait_nodes()


def test_close_without_quorum_after_client_shutdown(started_cluster):
    wait_nodes()
    client = get_keeper_socket(node1.name)
    try:
        req = int_long_int_long_struct.pack(0, 0, 10000, 0)
        req += write_buffer(b"\x00" * 16) + bytes([0])
        client.sendall(int_struct.pack(45) + req)
        session_id = int_int_long_struct.unpack_from(client.recv(1_000), 4)[2]
        assert session_id > 0

        # Do not wait until node1 sees that the quorum is lost: that takes longer than the session timeout,
        # and the session would expire first. With the other Keepers killed, the Close cannot be committed anyway.
        node2.stop_clickhouse(kill=True)
        node3.stop_clickhouse(kill=True)

        close_xid, close_op = 0x7FFFFFFF, -11
        # A heartbeat after the Close is not processed, and it must not keep the connection open either.
        heartbeat_xid, heartbeat_op = -2, 11
        client.sendall(
            int_struct.pack(8)
            + int_int_struct.pack(close_xid, close_op)
            + int_struct.pack(8)
            + int_int_struct.pack(heartbeat_xid, heartbeat_op)
        )
        client.shutdown(socket.SHUT_WR)
        client.settimeout(20)
        start = time.monotonic()
        assert client.recv(1_000) == b""
        # Without the fix, the connection stays open until the Close request times out.
        assert time.monotonic() - start < 3
        assert node1.contains_in_log(
            f"Client closed connection after close request, session id #{session_id}"
        )
    finally:
        client.close()
        node2.start_clickhouse()
        node3.start_clickhouse()
        wait_nodes()


def test_close_after_client_shutdown_answers_earlier_requests(started_cluster):
    wait_nodes()
    client = get_keeper_socket(node1.name)
    try:
        req = int_long_int_long_struct.pack(0, 0, 10000, 0)
        req += write_buffer(b"\x00" * 16) + bytes([0])
        client.sendall(int_struct.pack(45) + req)
        assert int_int_long_struct.unpack_from(client.recv(1_000), 4)[2] > 0

        create_xid, create_op = 1, 1
        create = int_int_struct.pack(create_xid, create_op)
        create += write_buffer(f"/test_close_{uuid.uuid4().hex}".encode())
        create += write_buffer(b"")
        # One ACL: all permissions for world:anyone. Flags 0 is a persistent node.
        create += int_struct.pack(1) + int_struct.pack(31)
        create += write_buffer(b"world") + write_buffer(b"anyone") + int_struct.pack(0)
        close_xid, close_op = 0x7FFFFFFF, -11
        client.sendall(
            write_buffer(create)
            + int_struct.pack(8)
            + int_int_struct.pack(close_xid, close_op)
        )
        client.shutdown(socket.SHUT_WR)
        client.settimeout(20)
        data = b""
        while chunk := client.recv(1_000):
            data += chunk
        # The Create was accepted before the Close, so its reply is sent even though the client stopped writing.
        assert len(data) >= int_struct.size + reply_header_struct.size
        xid, _, error = reply_header_struct.unpack_from(data, int_struct.size)
        assert (xid, error) == (create_xid, 0)
    finally:
        client.close()


def test_close_after_client_shutdown_answers_late_requests(started_cluster):
    wait_nodes()
    client = get_keeper_socket(node1.name)
    try:
        req = int_long_int_long_struct.pack(0, 0, 10000, 0)
        req += write_buffer(b"\x00" * 16) + bytes([0])
        client.sendall(int_struct.pack(45) + req)
        session_id = int_int_long_struct.unpack_from(client.recv(1_000), 4)[2]
        assert session_id > 0

        create_xid, create_op = 1, 1
        create = int_int_struct.pack(create_xid, create_op)
        create += write_buffer(f"/test_close_late_{uuid.uuid4().hex}".encode())
        create += write_buffer(b"")
        create += int_struct.pack(1) + int_struct.pack(31)
        create += write_buffer(b"world") + write_buffer(b"anyone") + int_struct.pack(0)
        close_xid, close_op = 0x7FFFFFFF, -11

        # Without the other Keepers the Create is not answered before the handler sees the end of the stream.
        # Pause them instead of killing them: without a quorum the session is not refreshed, so the quorum
        # must come back long before the session timeout, and a restart is too slow for that.
        with cluster.pause_container(node2.name), cluster.pause_container(node3.name):
            client.sendall(
                write_buffer(create)
                + int_struct.pack(8)
                + int_int_struct.pack(close_xid, close_op)
            )
            client.shutdown(socket.SHUT_WR)
            node1.wait_for_log_line(
                f"Client closed connection after close request, session id #{session_id}",
                timeout=5,
            )

        client.settimeout(20)
        data = b""
        while chunk := client.recv(1_000):
            data += chunk
        # The Create reply comes in a later poll than the end of the stream, and it must still be sent.
        assert len(data) >= int_struct.size + reply_header_struct.size
        assert reply_header_struct.unpack_from(data, int_struct.size)[0] == create_xid
    finally:
        client.close()
        wait_nodes()


def test_shutdown_after_client_shutdown_with_pending_request(started_cluster):
    wait_nodes()
    client = get_keeper_socket(node1.name)
    try:
        req = int_long_int_long_struct.pack(0, 0, 10000, 0)
        req += write_buffer(b"\x00" * 16) + bytes([0])
        client.sendall(int_struct.pack(45) + req)
        session_id = int_int_long_struct.unpack_from(client.recv(1_000), 4)[2]
        assert session_id > 0

        create_xid, create_op = 1, 1
        create = int_int_struct.pack(create_xid, create_op)
        create += write_buffer(f"/test_shutdown_{uuid.uuid4().hex}".encode())
        create += write_buffer(b"")
        create += int_struct.pack(1) + int_struct.pack(31)
        create += write_buffer(b"world") + write_buffer(b"anyone") + int_struct.pack(0)
        close_xid, close_op = 0x7FFFFFFF, -11

        def log_time(substring):
            lines = node1.grep_in_log(substring, only_latest=True).splitlines()
            if not lines:
                return None
            return datetime.strptime(lines[-1][:26], "%Y.%m.%d %H:%M:%S.%f")

        # Without the other Keepers the Create is never committed, so the handler keeps waiting for its reply.
        with cluster.pause_container(node2.name), cluster.pause_container(node3.name):
            client.sendall(
                write_buffer(create)
                + int_struct.pack(8)
                + int_int_struct.pack(close_xid, close_op)
            )
            client.shutdown(socket.SHUT_WR)
            close_line = f"Client closed connection after close request, session id #{session_id}"
            node1.wait_for_log_line(close_line, timeout=5)
            close_time = log_time(close_line)

            node1.exec_in_container(["bash", "-c", "pkill -15 clickhouse"], user="root")
            # Without the fix, the handler wakes up only when its poll times out, 10 s (the session timeout)
            # after the close line, and then ends at the drain check or as an expired session.
            drain_line = f"Keeper TCP drain started, closing session #{session_id}$"
            expired_line = f"Session #{session_id} expired"
            node1.wait_for_log_line(f"{drain_line}|{expired_line}", timeout=60)

            drain_begin_line = (
                "Waiting for current connections to servers for tables to finish"
            )
            for _ in range(60):
                drain_begin = log_time(drain_begin_line)
                if drain_begin is not None and drain_begin > close_time:
                    break
                time.sleep(1)
            else:
                assert False, "Shutdown did not reach the connection drain"

            # The shutdown can wait for the server's own Keeper client without a quorum. If the drain begins
            # close to the poll timeout, the test cannot tell a wakeup by the drain from the poll timeout.
            if (drain_begin - close_time).total_seconds() > 7:
                pytest.skip(
                    "Shutdown reached the connection drain too close to the session timeout"
                )
            handler_end = log_time(drain_line)
            assert handler_end is not None, "The handler did not end at the drain"
            assert (handler_end - drain_begin).total_seconds() < 2
    finally:
        client.close()
        node1.stop_clickhouse()
        node1.start_clickhouse()
        wait_nodes()
        # Stopping node1 moves the leadership. Give it back, because `test_session_close_shutdown` restarts node2,
        # and a leader can stop before it replicates the Close requests of its sessions.
        start = time.monotonic()
        while not keeper_utils.is_leader(cluster, node1):
            assert time.monotonic() - start < 60, "node1 did not become leader"
            keeper_utils.send_4lw_cmd(cluster, node1, "rqld")
            time.sleep(2)


def test_session_close_shutdown(started_cluster):
    wait_nodes()

    node1_zk = None
    node2_zk = None
    for i in range(20):
        print(f"attempt {i}")

        node1_zk = get_fake_zk(node1.name)
        node2_zk = get_fake_zk(node2.name)

        eph_node = "/test_node"
        node2_zk.create(eph_node, ephemeral=True)
        node1_zk.sync(eph_node)

        assert node1_zk.exists(eph_node) != None

        # restart while session is active so it's closed during shutdown
        node2.restart_clickhouse()

        # Give the Close request some time to get committed
        # (shutdown only waits for the request to reach the leader).
        # (It would be better to instead make shutdown wait for the Close requests to be committed,
        #  so that no wait or retrying is needed, see TODO in KeeperRequestDispatcher::shutdownRequests.)
        time.sleep(1)

        if node1_zk.exists(eph_node) == None:
            # success
            break

        assert node2.contains_in_log(
            "Sessions cannot be closed during shutdown because there is no active leader"
        ) or node2.contains_in_log("Failed to close sessions in ")

        try:
            node1_zk.delete(eph_node)
        except NoNodeError:
            pass

        assert node1_zk.exists(eph_node) == None

        destroy_zk_client(node1_zk)
        node1_zk = None
        destroy_zk_client(node2_zk)
        node2_zk = None
    else:
        assert False, "Session wasn't properly cleaned up on shutdown"

def test_create2(started_cluster):
    wait_nodes()
    node1_zk = None
    node1_zk = get_fake_zk(node1.name)
    uid = str(uuid.uuid4()).replace('-', '')
    path = f"/tea_{uid}"
    _, stats = node1_zk.create(path, include_data=True)
    assert stats is not None
    data, stats_get = node1_zk.get(path)
    stats_exists = node1_zk.exists(path)
    assert stats_get is not None
    assert stats_exists is not None

    assert stats.numChildren == 0
    assert stats.ephemeralOwner == 0
    assert stats.version == 0

    assert stats_get.numChildren == stats.numChildren
    assert stats_get.ephemeralOwner == stats.ephemeralOwner
    assert stats_get.version == stats.version
    assert stats_get.czxid == stats.czxid
    assert stats_get.mzxid == stats.mzxid
    assert stats_get.pzxid == stats.pzxid
    assert stats_get.ctime == stats.ctime
    assert stats_get.mtime == stats.mtime
    assert stats_get.cversion == stats.cversion
    assert stats_get.aversion == stats.aversion

    assert stats_exists.czxid == stats.czxid
    assert stats_exists.mzxid == stats.mzxid
    assert stats_exists.pzxid == stats.pzxid
    assert stats_exists.ctime == stats.ctime
    assert stats_exists.mtime == stats.mtime
    assert stats_exists.version == stats.version
    assert stats_exists.cversion == stats.cversion
    assert stats_exists.aversion == stats.aversion
    assert stats_exists.ephemeralOwner == stats.ephemeralOwner
    assert stats_exists.numChildren == stats.numChildren

    assert stats_get.dataLength == len(data)

def test_create2_stats_match_get_and_exists(started_cluster):
    wait_nodes()
    node1_zk = None
    path = None
    try:
        node1_zk = get_fake_zk(node1.name)
        path = f"/test_create2_stats_{uuid.uuid4().hex}"
        data = b"hello-create2"

        created_path, create_stat = node1_zk.create(path, data, include_data=True)
        assert created_path == path

        got_data, get_stat = node1_zk.get(path)
        assert got_data == data

        exists_stat = node1_zk.exists(path)
        assert exists_stat is not None

        for attr in (
            "czxid",
            "mzxid",
            "ctime",
            "mtime",
            "version",
            "cversion",
            "aversion",
            "ephemeralOwner",
            "numChildren",
            "pzxid",
        ):
            assert getattr(create_stat, attr) == getattr(get_stat, attr)
            assert getattr(create_stat, attr) == getattr(exists_stat, attr)

        assert get_stat.dataLength == len(data)
        assert exists_stat.dataLength == len(data)
    finally:
        if node1_zk is not None:
            try:
                if path:
                    node1_zk.delete(path)
            except NoNodeError:
                pass
            destroy_zk_client(node1_zk)


def test_create2_tree_parent_stats(started_cluster):
    wait_nodes()
    node1_zk = None
    root = None
    children = []
    grandchild = None
    try:
        node1_zk = get_fake_zk(node1.name)
        root = f"/test_create2_tree_{uuid.uuid4().hex}"

        created_path, root_stat = node1_zk.create(root, b"root", include_data=True)
        assert created_path == root
        assert root_stat.numChildren == 0

        children = [f"{root}/child_{i}" for i in range(3)]
        for c in children:
            node1_zk.create(c, b"child", include_data=True)

        _, get_stat = node1_zk.get(root)
        exists_stat = node1_zk.exists(root)
        assert get_stat.numChildren == len(children)
        assert exists_stat.numChildren == len(children)
        assert get_stat.cversion >= root_stat.cversion + len(children)

        grandchild = f"{children[0]}/g"
        node1_zk.create(grandchild, b"g", include_data=True)

        _, root_after = node1_zk.get(root)
        assert root_after.numChildren == len(children)
        _, child0_stat = node1_zk.get(children[0])
        assert child0_stat.numChildren == 1
        assert child0_stat.cversion >= 1
    finally:
        if node1_zk is not None:
            try:
                if grandchild:
                    node1_zk.delete(grandchild)
            except NoNodeError:
                pass
            for c in children[::-1]:
                try:
                    node1_zk.delete(c)
                except NoNodeError:
                    pass
            try:
                if root:
                    node1_zk.delete(root)
            except NoNodeError:
                pass
            destroy_zk_client(node1_zk)


def test_create2_errors_existing_and_missing_parent(started_cluster):
    wait_nodes()
    node1_zk = None
    base = None
    try:
        node1_zk = get_fake_zk(node1.name)
        base = f"/test_create2_error_{uuid.uuid4().hex}"
        node1_zk.create(base, b"v1", include_data=True)

        with pytest.raises(NodeExistsError):
            node1_zk.create(base, b"v2", include_data=True)

        missing_parent_child = f"/test_create2_missing_parent_{uuid.uuid4().hex}/child"
        with pytest.raises(NoNodeError):
            node1_zk.create(missing_parent_child, b"v", include_data=True)
    finally:
        if node1_zk is not None:
            try:
                if base:
                    node1_zk.delete(base)
            except NoNodeError:
                pass
            destroy_zk_client(node1_zk)


def test_no_logical_error_on_shutdown_with_late_commit(started_cluster):
    """No thread may still be producing responses when the dispatcher checks its byte counters.

    keeper_shutdown_delay_before_queue_check sleeps at two points: at the end of shutdownRequests,
    where the dispatcher's own consumer threads are already joined but nuraft's commit thread is
    not, and between the final drain and the byte checks. Writes are kept in flight while the node
    is stopped, so responses land in the first window with nothing to pop them, and any producer
    that outlives the final drain lands in the second. Before the shutdown phase split the nuraft
    commit thread was such a producer, because it is only joined by KeeperServer::shutdown, which
    used to run after the check.
    """
    wait_nodes()

    # Must be the leader: a follower forwards writes, so its own commit thread would not be
    # publishing responses for the in-flight writes when it shuts down.
    node = keeper_utils.get_leader(cluster, [node1, node2, node3])
    node_zk = None
    base = f"/test_late_commit_{uuid.uuid4().hex}"
    stop = threading.Event()
    issued = [0]

    try:
        node_zk = get_fake_zk(node.name)
        node_zk.create(base)

        node.query("SYSTEM ENABLE FAILPOINT keeper_shutdown_delay_before_queue_check")

        def writer():
            i = 0
            # A kazoo call made while disconnected blocks forever once its unread wake-up socket is full.
            while not stop.is_set() and node_zk.connected:
                try:
                    node_zk.create_async(f"{base}/n{i}", b"payload" * 8)
                    issued[0] += 1
                    i += 1
                except Exception:
                    return
                time.sleep(0.005)

        threads = [threading.Thread(target=writer, daemon=True) for _ in range(4)]
        for t in threads:
            t.start()

        # Let enough writes pile up that some are still uncommitted when shutdown starts.
        time.sleep(3)
        assert issued[0] > 0, "no write requests were issued"

        node.stop_clickhouse()
        stop.set()
        for t in threads:
            t.join(timeout=10)

        assert not node.contains_in_log(
            "Logical error: 'response_bytes_in_all_queues.load() == 0'"
        ), "Keeper hit the response byte accounting assertion during shutdown"
        assert not node.contains_in_log(
            "Logical error: 'requests_queue_bytes.load() == 0'"
        ), "Keeper hit the request byte accounting assertion during shutdown"

        # The absence of a logical error is not enough: it also holds when the checks never run.
        # Assert positively that they ran, and that they ran after nuraft's commit thread was
        # joined, which is the ordering this fix establishes. One grep for both markers keeps
        # their line positions comparable; only_latest skips rotated logs from earlier tests.
        markers = node.grep_in_log(
            "Checking dispatcher queue byte accounting\\|commit thread stopped.",
            only_latest=True,
        ).splitlines()
        checked = [i for i, l in enumerate(markers) if "byte accounting" in l]
        joined = [i for i, l in enumerate(markers) if "commit thread stopped." in l]
        assert checked, f"dispatcher never checked its queue byte accounting: {markers}"
        assert joined, f"nuraft commit thread was never joined: {markers}"
        assert joined[-1] < checked[-1], (
            "queue byte accounting was checked before the nuraft commit thread was joined, "
            f"so a producer could still be running: {markers}"
        )

        # The drain after the join must actually have collected something, otherwise the test
        # would still pass with that drain deleted. The failpoint keeps the dispatcher inside
        # shutdownRequests after it joined its own response thread, so the responses the commit
        # thread publishes in that window have no consumer and survive until this drain.
        drained = re.search(r"drained (\d+) response bytes", markers[checked[-1]])
        assert (
            drained
        ), f"marker line did not report a drained byte count: {markers[checked[-1]]}"
        assert int(drained.group(1)) > 0, (
            "the drain after the nuraft join released 0 response bytes, so it is not exercised "
            f"by this test: {markers[checked[-1]]}"
        )
    finally:
        stop.set()
        destroy_zk_client(node_zk)
        node.start_clickhouse()
        node.query("SYSTEM DISABLE FAILPOINT keeper_shutdown_delay_before_queue_check")
        wait_nodes()
        cleanup_zk = None
        try:
            cleanup_zk = get_fake_zk(node1.name)
            cleanup_zk.delete(base, recursive=True)
        except NoNodeError:
            pass
        finally:
            destroy_zk_client(cleanup_zk)


def keeper_string(value):
    return write_buffer(value.encode())


def keeper_request(xid, op_num, payload=b""):
    body = int_int_struct.pack(xid, op_num) + payload
    return int_struct.pack(len(body)) + body


def recv_exactly(client, size):
    data = b""
    while len(data) < size:
        chunk = client.recv(size - len(data))
        if not chunk:
            assert not data, f"connection closed inside a reply: {data.hex()}"
            return None
        data += chunk
    return data


def open_raw_session(node_name, session_timeout=10000):
    # Same handshake as `handshake`, but the socket stays open for requests.
    client = get_keeper_socket(node_name)
    req = (
        int_long_int_long_struct.pack(0, 0, session_timeout, 0)
        + write_buffer(b"\x00" * 16)
        + bytes([0])
    )
    client.sendall(int_struct.pack(len(req)) + req)
    (length,) = int_struct.unpack(recv_exactly(client, int_struct.size))
    _, _, session_id = int_int_long_struct.unpack_from(recv_exactly(client, length))
    return client, session_id


def read_reply_headers(client):
    """Reads replies until the server closes the connection, returns their (xid, error) pairs."""
    replies = []
    while (header := recv_exactly(client, int_struct.size)) is not None:
        (length,) = int_struct.unpack(header)
        xid, _, err = reply_header_struct.unpack_from(recv_exactly(client, length))
        replies.append((xid, err))
    return replies


def test_reads_sent_before_close_are_answered_before_it(started_cluster):
    wait_nodes()
    # Only the leader re-closes a session that a late read brought back, so a follower keeps its watch.
    node = keeper_utils.get_any_follower(cluster, [node1, node2, node3])
    one_batch_attempts = 0
    paths = []
    try:
        for _ in range(100):
            path = f"/test_read_before_close_{uuid.uuid4().hex}"
            paths.append(path)
            client, session_id = open_raw_session(node.name)
            try:
                client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                # Let the dispatch thread back off to its long idle sleep, so it pops the burst below at once.
                time.sleep(0.2)
                before = keeper_utils.get_profile_events(cluster, node)
                # A persistent node, so that Close itself does not fire the watch.
                create = keeper_request(
                    1,
                    1,
                    keeper_string(path)
                    + write_buffer(b"")
                    + int_struct.pack(1)
                    + int_struct.pack(31)
                    + keeper_string("world")
                    + keeper_string("anyone")
                    + int_struct.pack(0),
                )
                get_with_watch = keeper_request(
                    2, 4, keeper_string(path) + bool_struct.pack(1)
                )
                close = keeper_request(3, -11)
                # The handler reads one buffered request per response, so the requests must arrive as separate
                # segments to reach the dispatch thread together.
                for request in (create, get_with_watch, close):
                    client.sendall(request)
                    time.sleep(0.001)
                replies = read_reply_headers(client)
            finally:
                client.close()
            after = keeper_utils.get_profile_events(cluster, node)
            # The create and Close in one write batch means the read between them was popped with them.
            if (
                after["KeeperWriteBatchCount"] - before["KeeperWriteBatchCount"] == 1
                and after["KeeperWriteBatchTotalRequests"]
                - before["KeeperWriteBatchTotalRequests"]
                == 2
            ):
                one_batch_attempts += 1

            # Keeper does not send a reply to Close.
            time.sleep(1)
            watches = keeper_utils.send_4lw_cmd(cluster, node, "wchp")
            assert replies == [(1, 0), (2, 0)] and path not in watches, (
                f"replies {replies}, watch of closed session {session_id:#x} still registered "
                f"on {node.name}: {path in watches}"
            )
            if one_batch_attempts:
                break

        assert (
            one_batch_attempts > 0
        ), "no attempt put the create, the read and Close into one batch"
    finally:
        zk = None
        try:
            zk = get_fake_zk(node1.name)
            for path in paths:
                try:
                    zk.delete(path)
                except NoNodeError:
                    pass
        finally:
            destroy_zk_client(zk)
