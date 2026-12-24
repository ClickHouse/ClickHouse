#!/usr/bin/env python3
# Tags: zookeeper, no-shared-merge-tree
"""Consumer groups of the Kafka protocol endpoint."""

import os
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(os.path.realpath(__file__)), "helpers"))

from kafka_protocol import TOPIC, Client, array, create, data, drop, encode, eventually, text

ILLEGAL_GENERATION, UNKNOWN_MEMBER, REBALANCE, MEMBER_ID_REQUIRED = 22, 25, 27, 79
GROUP = TOPIC


class Member:
    def __init__(self, session_ms=10000):
        self.client, self.id, self.generation, self.members, self.session_ms = Client(), "", -1, {}, session_ms

    def join(self):
        answer = self.client.request(11, 4, text(GROUP) + struct.pack(">ii", self.session_ms, 10000) + text(self.id) + text("consumer")
                                     + array([text("range") + data(b"meta")]))
        answer.number("i")
        error, generation, _, leader, member = answer.number("h"), answer.number("i"), answer.text(), answer.text(), answer.text()
        members = answer.array(lambda: (answer.text(), answer.bytes()))
        if error in (0, MEMBER_ID_REQUIRED):
            self.id = member
        if not error:
            self.generation, self.leader, self.members = generation, leader == member, [x for x, _ in members]
        return error

    def enter(self):
        eventually(lambda: self.join() == 0, "to join")
        return self

    def sync(self, assignment=()):
        answer = self.client.request(14, 2, self.head() + array([text(m) + data(a) for m, a in assignment]))
        answer.number("i")
        return answer.number("h"), answer.bytes()

    def head(self):
        return text(GROUP) + struct.pack(">i", self.generation) + text(self.id)

    def heartbeat(self):
        answer = self.client.request(12, 2, self.head())
        answer.number("i")
        return answer.number("h")

    def leave(self):
        answer = self.client.request(13, 2, text(GROUP) + text(self.id))
        answer.number("i")
        return answer.number("h")

    def commit(self, offset):
        answer = self.client.request(8, 5, self.head() + array([text(TOPIC) + array([struct.pack(">iq", 0, offset) + text("note")])]))
        answer.number("i"), answer.number("i"), answer.text(), answer.number("i"), answer.number("i")
        return answer.number("h")


def committed():
    answer = Client().request(9, 3, text(GROUP) + array([text(TOPIC) + array([struct.pack(">i", 0)])]))
    answer.number("i"), answer.number("i"), answer.text(), answer.number("i"), answer.number("i")
    offset, metadata, error = answer.number("q"), answer.text(), answer.number("h")
    assert error == 0
    return offset, metadata


def share(members):
    """All join again. The leader assigns."""
    with ThreadPoolExecutor(len(members)) as pool:
        list(pool.map(Member.enter, members))
        leader, = [m for m in members if m.leader]
        assert sorted(leader.members) == sorted(m.id for m in members)
        assert len({m.generation for m in members}) == 1
        plan = [(m.id, f"work of {m.id}".encode()) for m in members]
        assert list(pool.map(lambda m: m.sync(plan if m is leader else ()), members)) == [(0, work) for _, work in plan]


create()
try:
    def is_ready():
        answer = Client().request(10, 1, text(GROUP) + b"\0")
        answer.number("i")
        return answer.number("h") == 0

    eventually(is_ready, "a coordinator")
    assert committed() == (-1, "")

    first, second = Member(), Member()
    share([first])
    assert first.commit(5) == 0 and committed() == (5, "note")

    with ThreadPoolExecutor(1) as pool:
        joining = pool.submit(second.enter)
        eventually(lambda: first.heartbeat() == REBALANCE, "the rebalance")
        first.enter()
        joining.result()
    share([first, second])
    assert first.heartbeat() == second.heartbeat() == 0
    print("two members share the work")

    assert first.leave() == 0
    assert first.commit(1) == UNKNOWN_MEMBER
    eventually(lambda: second.heartbeat() == REBALANCE, "the rebalance after a member left")
    old = second.generation
    share([second])
    second.generation = old
    assert second.commit(1) == ILLEGAL_GENERATION and committed() == (5, "note")
    print("only a current member can commit")

    share([second])
    vanishing = Member(session_ms=6000)
    with ThreadPoolExecutor(1) as pool:
        joining = pool.submit(vanishing.enter)
        eventually(lambda: second.heartbeat() == REBALANCE, "the rebalance")
        second.enter()
        joining.result()
    share([second, vanishing])
    assert second.commit(6) == 0
    eventually(lambda: second.heartbeat() == REBALANCE, "the end of the session of the other member")
    share([second])
    assert second.commit(7) == 0 and committed() == (7, "note")
    print("a member that vanishes is replaced")
finally:
    drop()
