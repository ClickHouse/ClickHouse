#!/usr/bin/env python3
# Checks that Keeper rejects out-of-range hint lengths in Raft peer responses
# and continues serving client requests.
import socket
import struct
import zlib

import pytest

import helpers.keeper_utils as keeper_utils
from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1", main_configs=["configs/keeper1.xml"], stay_alive=True
)

RAFT_PORT = 9234
ADD_SERVER_REQUEST = 6
JOIN_CLUSTER_RESPONSE = 13
CLUSTER_SERVER = 3
INCLUDE_HINT = 0x2


def crc32(data):
    return zlib.crc32(data, 0) & 0xFFFFFFFF


def add_server_request(src, dst, new_id, endpoint):
    srv = (
        struct.pack("<i", new_id) + struct.pack("<i", 0)
        + endpoint.encode() + b"\x00" + b"\x00"
        + struct.pack("<B", 0) + struct.pack("<i", 1)
    )
    # log entry: term(u64) val_type(u8=cluster_server) size(i32) data
    le = struct.pack("<Q", 0) + struct.pack("<B", CLUSTER_SERVER) + struct.pack("<i", len(srv)) + srv
    hdr = struct.pack("<BBiiQQQQi", 0x0, ADD_SERVER_REQUEST, src, dst, 0, 0, 0, 0, len(le))
    return hdr + struct.pack("<Q", crc32(hdr)) + le


def join_cluster_response(src, dst, hint_len, pad=4096):
    carried = struct.pack("<HH", 0, hint_len) + struct.pack("<q", 1) + (b"\x41" * pad)
    hdr = struct.pack("<BBiiQQBi", 0x1, JOIN_CLUSTER_RESPONSE, src, dst, 0, 0, 1, len(carried))
    return hdr + struct.pack("<Q", (INCLUDE_HINT << 32) | crc32(hdr)) + carried


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        keeper_utils.wait_until_connected(cluster, node1)
        yield cluster
    finally:
        cluster.shutdown()


def send_malformed_response(keeper_ip, peer_id, hint_len):
    # Determine the address Keeper will use to reach us, and listen on it.
    probe = socket.create_connection((keeper_ip, 9181), timeout=10)
    local_ip = probe.getsockname()[0]
    probe.close()

    listener = socket.socket(); listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind((local_ip, 0)); listener.listen(1); listener.settimeout(30)
    local_port = listener.getsockname()[1]

    # Ask Keeper to connect back to the test peer.
    s = socket.create_connection((keeper_ip, RAFT_PORT), timeout=10)
    s.sendall(
        add_server_request(
            src=peer_id, dst=1, new_id=peer_id, endpoint=f"{local_ip}:{local_port}"
        )
    )
    try:
        s.recv(256)
    except Exception:
        pass
    s.close()

    # Accept Keeper's join_cluster_request callback and reply with the crafted response.
    conn, _ = listener.accept()
    conn.settimeout(10)
    try:
        conn.recv(4096)
    except Exception:
        pass
    conn.sendall(join_cluster_response(src=peer_id, dst=1, hint_len=hint_len))
    conn.close()
    listener.close()


@pytest.mark.parametrize(
    "peer_id,hint_len",
    [
        pytest.param(2, 4105, id="oversized-hint"),
        pytest.param(3, 0, id="undersized-hint"),
    ],
)
def test_malformed_hint_length_is_rejected(started_cluster, peer_id, hint_len):
    keeper_ip = cluster.get_instance_ip(node1.name)

    send_malformed_response(keeper_ip, peer_id, hint_len)

    # A different peer ID for each case ties the log line to this response.
    node1.wait_for_log_line(
        f"received a malformed response from peer {peer_id}", timeout=30
    )

    # And it must stay up and keep serving.
    keeper_utils.wait_until_connected(cluster, node1)
    zk = keeper_utils.get_fake_zk(cluster, node1.name)
    try:
        path = f"/after_malformed_response_{peer_id}"
        zk.create(path, b"ok")
        assert zk.get(path)[0] == b"ok"
    finally:
        zk.stop()
        zk.close()

    # Wait for Keeper to finish retrying this join before the next case.
    node1.wait_for_log_line(
        rf"rpc failed again for the new coming server \({peer_id}\)", timeout=30
    )
