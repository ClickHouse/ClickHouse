import time

import pytest
import os
import threading
import queue
import re
import struct

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

from kazoo.protocol.states import (
    AddWatchMode,
    WatcherType,
)
from kazoo.security import make_acl

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

from helpers.cluster import get_docker_compose_path

DOCKER_COMPOSE_PATH = get_docker_compose_path()

config_dir = os.path.join(SCRIPT_DIR, './configs')

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", main_configs=["configs/keeper_config1.xml"], stay_alive=True
)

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
    except:
        pass


def wait_nodes():
    keeper_utils.wait_nodes(cluster, [node1])


def get_fake_zk(node, timeout=30.0):
    return keeper_utils.get_fake_zk(cluster, node.name, timeout=timeout)


def get_keeper_socket(node_name):
    return keeper_utils.get_keeper_socket(cluster, node_name)

def parse_watch_stats():
    data = keeper_utils.send_4lw_cmd(cluster, node1, cmd="wchs")
    list_data = [n for n in data.split("\n") if len(n.strip()) > 0]

    # 37 connections watching 632141 paths
    # Total watches:632141
    matcher = re.match(
        r"([0-9].*) connections watching ([0-9].*) paths", list_data[0], re.S
    )
    conn_count = int(matcher.group(1))
    watch_path_count = int(matcher.group(2))
    watch_count = int(
        re.match(r"Total watches:([0-9].*)", list_data[1], re.S).group(1)
    )
    return conn_count, watch_path_count, watch_count

def test_persistent_watch(started_cluster):
    node1.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node1)
    client = get_fake_zk(node1)
    NODE_PATH = "/testPersistentWatch2"
    FAKE_PATH = "/fakeNode"

    for path in [NODE_PATH, FAKE_PATH]:
        if client.exists(path):
            client.delete(path)

    events = []
    event_lock = threading.Event()

    def callback(event):
        events.append(dict(type=event.type, path=event.path))
        event_lock.set()

    client.create(NODE_PATH, b"1")
    client.create(FAKE_PATH, b"1")

    client.add_watch(NODE_PATH, callback, AddWatchMode.PERSISTENT)
    client.add_watch(NODE_PATH, callback, AddWatchMode.PERSISTENT)

    conn_count, watch_path_count, watch_count = parse_watch_stats()
    assert conn_count == 1
    assert watch_path_count == 2
    assert watch_count == 2

    full_path = client.chroot + NODE_PATH
    assert len(client._persistent_watchers[full_path]) == 1

    event_lock.clear()
    client.set(NODE_PATH, b"2")
    event_lock.wait(5)
    assert len(events) == 1

    event_lock.clear()
    client.set(NODE_PATH, b"3")
    event_lock.wait(5)
    assert len(events) == 2

    client.set(FAKE_PATH, b"3")
    time.sleep(0.3)
    assert len(events) == 2

    client.remove_all_watches(NODE_PATH, WatcherType.ANY)

    client.set(NODE_PATH, b"Another update")
    time.sleep(1)
    assert len(events) == 2

    client.delete(NODE_PATH)
    client.delete(FAKE_PATH)

def test_persistent_recursive_watch(started_cluster):
    node1.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node1)
    client = get_fake_zk(node1)
    NODE_PATH = "/testPersistentWatch2"
    CHILD_NODE = "/testPersistentWatch2/child"
    FAKE_PATH = "/fakeNode"

    for path in [CHILD_NODE, NODE_PATH, FAKE_PATH]:
        if client.exists(path):
            client.delete(path)

    events = []
    event_lock = threading.Event()

    def callback(event):
        events.append(dict(type=event.type, path=event.path))
        event_lock.set()

    client.create(NODE_PATH, b"1")
    client.create(CHILD_NODE, b"1")
    client.create(FAKE_PATH, b"1")

    client.add_watch(NODE_PATH, callback, AddWatchMode.PERSISTENT_RECURSIVE)
    client.add_watch(NODE_PATH, callback, AddWatchMode.PERSISTENT_RECURSIVE)

    conn_count, watch_path_count, watch_count = parse_watch_stats()
    assert conn_count == 1
    assert watch_path_count == 1
    assert watch_count == 1

    event_lock.clear()
    client.set(NODE_PATH, b"2")
    event_lock.wait(5)
    assert len(events) == 1
    assert events[-1]["path"] == NODE_PATH

    event_lock.clear()
    client.set(CHILD_NODE, b"3")
    event_lock.wait(5)
    assert len(events) == 2
    assert events[-1]["path"] == CHILD_NODE

    event_lock.clear()
    client.set(FAKE_PATH, b"999")
    time.sleep(0.3)
    assert len(events) == 2

    client.remove_all_watches(NODE_PATH, WatcherType.ANY)

    client.set(NODE_PATH, b"after")
    client.set(CHILD_NODE, b"after2")
    client.set(FAKE_PATH, b"after3")
    time.sleep(1)

    assert len(events) == 2
    client.delete(CHILD_NODE)
    client.delete(NODE_PATH)
    client.delete(FAKE_PATH)

def test_persistent_watch_event_fields(started_cluster):
    node1.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node1)

    client = get_fake_zk(node1)
    NODE_PATH = "/testEventFields1"
    OTHER_PATH = "/testEventFieldsOther1"

    for path in [NODE_PATH, OTHER_PATH]:
        if client.exists(path):
            client.delete(path)

    client.create(NODE_PATH, b"1")
    client.create(OTHER_PATH, b"1")

    events = []
    event_lock = threading.Event()

    def cb(event):
        events.append(dict(type=event.type, path=event.path, state=getattr(event, "state", None)))
        event_lock.set()

    client.add_watch(NODE_PATH, cb, AddWatchMode.PERSISTENT)

    event_lock.clear()
    client.set(NODE_PATH, b"2")
    event_lock.wait(5)
    assert len(events) == 1
    assert events[-1]["type"] == "CHANGED"
    assert events[-1]["path"] == NODE_PATH
    assert events[-1]["state"] == "CONNECTED"

    event_lock.clear()
    client.set(NODE_PATH, b"3")
    event_lock.wait(5)
    assert len(events) == 2
    assert events[-1]["type"] == "CHANGED"
    assert events[-1]["path"] == NODE_PATH
    assert events[-1]["state"] == "CONNECTED"

    client.set(OTHER_PATH, b"9")
    time.sleep(0.3)
    assert len(events) == 2

    client.remove_all_watches(NODE_PATH, WatcherType.ANY)
    client.set(NODE_PATH, b"after")
    time.sleep(0.5)
    assert len(events) == 2

    if client.exists(NODE_PATH):
        client.delete(NODE_PATH)
    if client.exists(OTHER_PATH):
        client.delete(OTHER_PATH)

def test_persistent_recursive_watch_event_fields(started_cluster):
    node1.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node1)

    client = get_fake_zk(node1)
    NODE_PATH = "/testEventFields2"
    CHILD_NODE = f"{NODE_PATH}/child"
    GRANDCHILD_NODE = f"{CHILD_NODE}/grandchild"
    SEQUENTIAL_NODE_PREFIX = f"{CHILD_NODE}/sequential-"
    OTHER_PATH = "/testEventFieldsOther2"

    if client.exists(NODE_PATH):
        client.delete(NODE_PATH, recursive=True)
    if client.exists(OTHER_PATH):
        client.delete(OTHER_PATH)

    client.create(NODE_PATH, b"1")
    client.create(CHILD_NODE, b"1")
    client.create(OTHER_PATH, b"1")

    events = []
    event_lock = threading.Event()

    def cb(event):
        events.append(dict(type=event.type, path=event.path, state=getattr(event, "state", None)))
        event_lock.set()

    client.add_watch(NODE_PATH, cb, AddWatchMode.PERSISTENT_RECURSIVE)

    event_lock.clear()
    client.set(NODE_PATH, b"2")
    event_lock.wait(5)
    assert len(events) == 1
    assert events[-1]["path"] == NODE_PATH
    assert events[-1]["type"] == "CHANGED"
    assert events[-1]["state"] == "CONNECTED"

    event_lock.clear()
    client.set(CHILD_NODE, b"3")
    event_lock.wait(5)
    assert len(events) == 2
    assert events[-1]["path"] == CHILD_NODE
    assert events[-1]["type"] == "CHANGED"
    assert events[-1]["state"] == "CONNECTED"

    event_lock.clear()
    client.create(GRANDCHILD_NODE, b"1")
    event_lock.wait(5)
    assert len(events) == 3
    assert events[-1]["path"] == GRANDCHILD_NODE
    assert events[-1]["type"] == "CREATED"
    assert events[-1]["state"] == "CONNECTED"

    event_lock.clear()
    client.delete(GRANDCHILD_NODE)
    event_lock.wait(5)
    assert len(events) == 4
    assert events[-1]["path"] == GRANDCHILD_NODE
    assert events[-1]["type"] == "DELETED"
    assert events[-1]["state"] == "CONNECTED"

    event_lock.clear()
    sequential_node = client.create(SEQUENTIAL_NODE_PREFIX, b"1", sequence=True)
    event_lock.wait(5)
    assert len(events) == 5
    assert events[-1]["path"] == sequential_node
    assert events[-1]["type"] == "CREATED"
    assert events[-1]["state"] == "CONNECTED"

    event_lock.clear()
    client.set(OTHER_PATH, b"x")
    time.sleep(0.3)
    assert len(events) == 5

    client.remove_all_watches(NODE_PATH, WatcherType.ANY)
    client.set(NODE_PATH, b"after")
    client.set(CHILD_NODE, b"after2")
    time.sleep(0.5)
    assert len(events) == 5

    if client.exists(sequential_node):
        client.delete(sequential_node)
    if client.exists(CHILD_NODE):
        client.delete(CHILD_NODE)
    if client.exists(NODE_PATH):
        client.delete(NODE_PATH)
    if client.exists(OTHER_PATH):
        client.delete(OTHER_PATH)

def test_persistent_watches_cleanup_on_close(started_cluster):
    node1.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node1)

    client = get_fake_zk(node1)
    NODE_PATH = "/testPersistentCleanup"

    if client.exists(NODE_PATH):
        client.delete(NODE_PATH)
    client.create(NODE_PATH, b"1")

    def cb(_):
        pass

    client.add_watch(NODE_PATH, cb, AddWatchMode.PERSISTENT)
    client.add_watch(NODE_PATH, cb, AddWatchMode.PERSISTENT_RECURSIVE)

    destroy_zk_client(client)
    for _ in range(20):
        data = keeper_utils.send_4lw_cmd(cluster, node1, cmd="mntr")
        if "zk_watch_count\t0" in data:
            break
        time.sleep(0.1)
    assert "zk_watch_count\t0" in data

def test_clear_watches(started_cluster):
    node1.restart_clickhouse()
    keeper_utils.wait_until_connected(cluster, node1)

    client = get_fake_zk(node1)
    NODE_PATH = "/testPersistentCleanup"

    def cb(_):
        pass

    client.add_watch(NODE_PATH, cb, AddWatchMode.PERSISTENT)
    client.add_watch(NODE_PATH, cb, AddWatchMode.PERSISTENT_RECURSIVE)
    destroy_zk_client(client)
    data = keeper_utils.send_4lw_cmd(cluster, node1, cmd="mntr")
    assert "zk_watch_count\t0" in data

def test_persistent_recursive_watch_checks_read_acl(started_cluster):
    owner, reader, anonymous = (get_fake_zk(node1) for _ in range(3))
    for client in (owner, reader):
        client.add_auth("digest", "user:password")

    ROOT = "/testRecursiveWatchACL"
    owner.create(ROOT, b"")

    reader_events = queue.Queue()
    anonymous_events = queue.Queue()
    for client, events in ((reader, reader_events), (anonymous, anonymous_events)):
        client.add_watch(
            ROOT,
            lambda event, events=events: events.put((event.type, event.path)),
            AddWatchMode.PERSISTENT_RECURSIVE,
        )

    owner.create(ROOT + "/secret", b"", acl=[make_acl("auth", "", all=True)])
    owner.create(ROOT + "/secret/child", b"")
    owner.set(ROOT + "/secret/child", b"1")
    owner.delete(ROOT + "/secret/child")
    owner.delete(ROOT + "/secret")
    owner.delete(ROOT)

    expected = [
        ("CREATED", ROOT + "/secret"),
        ("CREATED", ROOT + "/secret/child"),
        ("CHANGED", ROOT + "/secret/child"),
        ("DELETED", ROOT + "/secret/child"),
        ("DELETED", ROOT + "/secret"),
        ("DELETED", ROOT),
    ]
    assert [reader_events.get(timeout=30) for _ in expected] == expected
    first_anonymous_event = anonymous_events.get(timeout=30)
    assert first_anonymous_event == ("DELETED", ROOT)

CHECK_WATCH, REMOVE_WATCH, ADD_WATCH = 17, 18, 106
ZOK, ZBADARGUMENTS, ZNOWATCHER = 0, -8, -121
# (opnum, type or mode, expected error): types are 1..5 and modes 0..1, so the last request of each op is valid.
UNKNOWN_TYPE_REQUESTS = [
    (CHECK_WATCH, 0, ZBADARGUMENTS),
    (CHECK_WATCH, 6, ZBADARGUMENTS),
    (CHECK_WATCH, 1, ZNOWATCHER),
    (REMOVE_WATCH, 0, ZBADARGUMENTS),
    (REMOVE_WATCH, 6, ZBADARGUMENTS),
    (REMOVE_WATCH, 1, ZNOWATCHER),
    (ADD_WATCH, -1, ZBADARGUMENTS),
    (ADD_WATCH, 2, ZBADARGUMENTS),
    (ADD_WATCH, 0, ZOK),
]

def recv_exactly(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError("Keeper closed the connection")
        data += chunk
    return data

def send_unknown_type_requests():
    with get_keeper_socket(node1.name) as sock:
        handshake = struct.pack(">iqiqi16s", 0, 0, 30000, 0, 16, b"\0" * 16)
        sock.sendall(struct.pack(">i", len(handshake)) + handshake)
        reply = recv_exactly(sock, struct.unpack(">i", recv_exactly(sock, 4))[0])
        assert struct.unpack(">q", reply[8:16])[0] != 0
        path = b"/testUnknownWatchType"
        for xid, (opnum, value, expected) in enumerate(UNKNOWN_TYPE_REQUESTS, start=1):
            body = struct.pack(">iii", xid, opnum, len(path)) + path + struct.pack(">i", value)
            sock.sendall(struct.pack(">i", len(body)) + body)
            reply = recv_exactly(sock, struct.unpack(">i", recv_exactly(sock, 4))[0])
            reply_xid, _, error = struct.unpack(">iqi", reply[:16])
            assert (reply_xid, error) == (xid, expected), (opnum, value)

def test_watch_requests_with_unknown_type(started_cluster):
    # Through Raft (`quorum_reads`), then a restart that replays the logged requests, then through the local read path.
    config = "/etc/clickhouse-server/config.d/keeper_config1.xml"
    try:
        node1.replace_in_config(config, "<raft_logs_level>", "<quorum_reads>1</quorum_reads><raft_logs_level>")
        node1.restart_clickhouse()
        keeper_utils.wait_until_connected(cluster, node1)
        assert "quorum_reads=true" in keeper_utils.send_4lw_cmd(cluster, node1, cmd="conf")
        send_unknown_type_requests()
    finally:
        node1.replace_in_config(config, "<quorum_reads>1</quorum_reads>", "")
        node1.restart_clickhouse(kill=True)
    keeper_utils.wait_until_connected(cluster, node1)
    assert "quorum_reads=false" in keeper_utils.send_4lw_cmd(cluster, node1, cmd="conf")
    send_unknown_type_requests()
