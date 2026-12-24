"""Contract tests of consumer groups, with the protocol by hand. What a consumer does with its assignment is not the business of the broker."""
import re
import signal
import struct
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from contract import eventually, put, test, values
from wire import Client

NOT_AVAILABLE, NOT_COORDINATOR, ILLEGAL_GENERATION, INCONSISTENT, UNKNOWN_MEMBER, REBALANCE = 15, 16, 22, 23, 25, 27
MEMBER_ID_REQUIRED, FENCED_INSTANCE, NON_EMPTY, NOT_FOUND = 79, 82, 68, 69


def text(value):
    value = value.encode() if isinstance(value, str) else value
    return struct.pack(">h", -1) if value is None else struct.pack(">h", len(value)) + value


def data(value):
    return struct.pack(">i", len(value)) + value


def array(items):
    return struct.pack(">i", len(items)) + b"".join(items)


class Answer:
    def __init__(self, body):
        self.body, self.at = body, 0

    def number(self, form):
        value, = struct.unpack_from(">" + form, self.body, self.at)
        self.at += struct.calcsize(">" + form)
        return value

    def bytes(self, form="h"):
        length = self.number(form)
        self.at += max(length, 0)
        return None if length < 0 else self.body[self.at - length:self.at]

    def text(self):
        value = self.bytes()
        return value if value is None else value.decode()

    def list(self, item):
        return [item() for _ in range(self.number("i"))]


def coordinator(host, group):
    """error, broker id, host"""
    client = Client(host)
    a = Answer(client.request(10, 1, text(group) + b"\0"))
    client.close()
    a.number("i")
    error, _ = a.number("h"), a.text()
    return error, a.number("i"), a.text()


def registered(c):
    """The replicas that can have groups."""
    names = c.a.query("SELECT name FROM system.zookeeper WHERE path = '/kafka_log/kafka_groups/servers'", ignore_error=True).split()
    return [r for i, r in enumerate(c.replicas) if str(i + 1) in names]


def owner(c, group, host=None):
    """The replica, once there is one."""
    def find():
        # Groups move while servers start.
        running = [r for r in c.replicas if r.process.poll() is None]
        if host is None and c.a in running and any(r not in registered(c) for r in running):
            return None
        error, broker, _ = coordinator(host or c.a.host, group)
        return error == 0 and c.replicas[broker - 1]
    return eventually(find, f"a coordinator of {group}", timeout=30)


class Member:
    def __init__(self, host, group, member="", instance=None, session_ms=10000, rebalance_ms=10000):
        self.client, self.group, self.id, self.instance = Client(host), group, member, instance
        self.session_ms, self.rebalance_ms, self.generation, self.leader, self.members = session_ms, rebalance_ms, -1, None, {}

    def join(self, protocols=(("range", b"meta"),), version=5):
        """error"""
        a = Answer(self.client.request(11, version, text(self.group) + struct.pack(">ii", self.session_ms, self.rebalance_ms) + text(self.id)
                                       + (text(self.instance) if version >= 5 else b"") + text("consumer")
                                       + array([text(name) + data(meta) for name, meta in protocols])))
        a.number("i")
        error, generation, self.protocol, leader, member = a.number("h"), a.number("i"), a.text(), a.text(), a.text()
        members = {}
        for _ in range(a.number("i")):
            key = a.text()
            if version >= 5:
                a.text()
            members[key] = a.bytes("i")
        assert a.at == len(a.body)
        if error in (0, MEMBER_ID_REQUIRED):
            self.id = member
        if not error:
            self.generation, self.leader, self.members = generation, leader, members
        return error

    def enter(self, **options):
        """Joins like a real client, until it is in a generation."""
        for _ in range(20):
            error = self.join(**options)
            if not error:
                return self
            assert error in (MEMBER_ID_REQUIRED, REBALANCE), error
        raise AssertionError("Cannot join")

    def sync(self, assignment=None):
        """error, assignment"""
        a = Answer(self.client.request(14, 3, text(self.group) + struct.pack(">i", self.generation) + text(self.id) + text(self.instance)
                                       + array([text(member) + data(value) for member, value in (assignment or {}).items()])))
        a.number("i")
        return a.number("h"), a.bytes("i")

    def heartbeat(self):
        return struct.unpack(">ih", self.client.request(12, 3, text(self.group) + struct.pack(">i", self.generation) + text(self.id) + text(self.instance)))[1]

    def leave(self):
        a = Answer(self.client.request(13, 3, text(self.group) + array([text(self.id) + text(self.instance)])))
        a.number("i")
        return a.number("h") or a.list(lambda: (a.text(), a.text(), a.number("h")))[0][2]

    def commit(self, offsets, metadata="", topic="orders"):
        """{partition: error}"""
        a = Answer(self.client.request(8, 7, text(self.group) + struct.pack(">i", self.generation) + text(self.id) + text(self.instance) + array(
            [text(topic) + array([struct.pack(">iqi", p, offset, -1) + text(metadata) for p, offset in offsets.items()])])))
        a.number("i")
        return a.list(lambda: (a.text(), dict(a.list(lambda: (a.number("i"), a.number("h"))))))[0][1]

    def committed(self, partitions=None, topic="orders"):
        """{partition: (offset, metadata)}, or the error. All that there are without `partitions`."""
        wanted = struct.pack(">i", -1) if partitions is None else array([text(topic) + array([struct.pack(">i", p) for p in partitions])])
        a = Answer(self.client.request(9, 5, text(self.group) + wanted))
        a.number("i")
        def partition():
            index, offset, _, metadata, error = a.number("i"), a.number("q"), a.number("i"), a.text(), a.number("h")
            assert not error or offset == -1
            return index, (offset, metadata)
        topics = dict(a.list(lambda: (a.text(), dict(a.list(partition)))))
        return a.number("h") or topics.get(topic, {})


def together(*calls):
    with ThreadPoolExecutor(len(calls)) as pool:
        return [f.result() for f in [pool.submit(call) for call in calls]]


def pair(c, group, **options):
    """Two members in one generation, the leader first."""
    host = owner(c, group).host
    members = [Member(host, group, **options) for _ in range(2)]
    together(*(m.enter for m in members))
    if members[0].generation != members[1].generation:  # The second one was late.
        late = max(members, key=lambda m: m.generation)
        together(*(m.enter for m in members if m is not late), late.enter)
    assert members[0].generation == members[1].generation
    members.sort(key=lambda m: m.id != m.leader)
    leader, follower = members
    assert set(leader.members) == {leader.id, follower.id} and not follower.members
    assert together(lambda: leader.sync({leader.id: b"L", follower.id: b"F"}), follower.sync) == [(0, b"L"), (0, b"F")]
    return members


@test(replicas=3)
def servers_agree_on_the_coordinator(c):
    for i in range(10):
        broker = owner(c, f"g{i}")
        assert [eventually(lambda: owner(c, f"g{i}", r.host), "an answer") for r in c.replicas] == [broker] * 3
        for r in c.replicas:
            assert Member(r.host, f"g{i}").commit({0: 5}) == {0: 0 if r is broker else NOT_COORDINATOR}
            assert Member(r.host, f"g{i}").committed([0]) == ({0: (5, "")} if r is broker else NOT_COORDINATOR) or r.host < broker.host
    assert coordinator(c.a.host, "")[0] == 24


@test(partitions=3)
def committed_offsets_survive_everything(c):
    host = owner(c, "g").host
    m = Member(host, "g")
    assert m.committed() == {} and m.committed([0, 1]) == {0: (-1, ""), 1: (-1, "")}
    assert m.commit({0: 1 << 60, 1: 7, 3: 1, -1: 1}, "Grüße\nund mehr") == {0: 0, 1: 0, 3: 3, -1: 3}
    assert m.commit({0: 1}, topic="unknown") == {0: 3} and m.commit({2: 1}, "x" * 5000) == {2: 12}
    expected = {0: (1 << 60, "Grüße\nund mehr"), 1: (7, "Grüße\nund mehr")}
    assert m.committed() == expected and m.committed([2, 1]) == {2: (-1, ""), 1: expected[1]}
    assert m.commit({1: 3}) == {1: 0}  # Backwards is fine.
    expected[1] = (3, "")
    for replica in c.replicas:
        replica.stop(kill=True)
    for replica in c.replicas:
        replica.start()
    for r in c.replicas:
        assert eventually(lambda: Member(owner(c, "g", r.host).host, "g").committed() == expected, "the offsets", timeout=30)


@test(partitions=1000, topics="guild-*,orders")
def all_offsets_of_a_group_include_topics_of_a_pattern(c):
    m = Member(owner(c, "g").host, "g")
    assert m.commit({5: 50, 999: 9}, topic="guild-7:x") == {5: 0, 999: 0} and m.commit({1: 10}) == {1: 0}
    assert m.committed(topic="guild-7:x") == {5: (50, ""), 999: (9, "")} and m.committed() == {1: (10, "")}


@test()
def members_share_the_work(c):
    leader, follower = pair(c, "g")
    assert [leader.heartbeat(), follower.heartbeat()] == [0, 0]
    assert leader.commit({0: 1}) == {0: 0}
    third = Member(leader.client.socket.getpeername()[0], "g")
    assert third.join() == MEMBER_ID_REQUIRED and leader.heartbeat() == 0
    before = leader.generation
    joining = threading.Thread(target=third.enter)
    joining.start()
    eventually(lambda: leader.heartbeat() == REBALANCE, "the rebalance")
    assert follower.heartbeat() == REBALANCE
    # The old assignment is valid until its members give it up.
    assert leader.commit({0: 2}) == {0: 0}
    together(leader.enter, follower.enter)
    joining.join()
    assert {leader.generation, follower.generation, third.generation} == {before + 1} and len(leader.members) == 3
    assert follower.commit({0: 3}) == {0: REBALANCE}
    waiting = ThreadPoolExecutor(1).submit(follower.sync)
    time.sleep(0.3)
    assert not waiting.done()
    assert leader.sync({m.id: m.id.encode() for m in (leader, follower, third)}) == (0, leader.id.encode())
    assert waiting.result() == (0, follower.id.encode()) and third.sync() == (0, third.id.encode())
    # Somebody who has missed the rebalance must not disturb.
    leader.generation -= 1
    assert leader.commit({0: 1}) == {0: ILLEGAL_GENERATION} and leader.heartbeat() == ILLEGAL_GENERATION and leader.sync()[0] == ILLEGAL_GENERATION
    stranger = Member(leader.client.socket.getpeername()[0], "g", "stranger")
    assert stranger.commit({0: 1}) == {0: UNKNOWN_MEMBER} and stranger.heartbeat() == UNKNOWN_MEMBER
    assert Member(leader.client.socket.getpeername()[0], "g").commit({0: 1}) == {0: UNKNOWN_MEMBER}
    assert third.committed([0]) == {0: (2, "")}


@test()
def members_can_leave_or_vanish(c):
    leader, follower = pair(c, "left")
    assert leader.leave() == 0 and leader.leave() == UNKNOWN_MEMBER and leader.commit({0: 1}) == {0: UNKNOWN_MEMBER}
    assert follower.heartbeat() == REBALANCE
    start = time.monotonic()
    assert follower.enter().leader == follower.id and list(follower.members) == [follower.id] and time.monotonic() - start < 1
    # Without a word.
    leader, follower = pair(c, "vanished", session_ms=2000)
    leader.client.close()
    start = time.monotonic()
    while follower.heartbeat() == 0:
        assert time.monotonic() - start < 10
        time.sleep(0.1)
    assert time.monotonic() - start > 1
    assert follower.enter().leader == follower.id and follower.sync({follower.id: b"all"}) == (0, b"all")
    # Alive, but does not join again.
    leader, follower = pair(c, "stuck", session_ms=2000, rebalance_ms=3000)
    third = Member(leader.client.socket.getpeername()[0], "stuck", session_ms=2000, rebalance_ms=3000)
    joining = ThreadPoolExecutor(1).submit(third.enter)
    eventually(lambda: follower.heartbeat() == REBALANCE, "the rebalance")
    joining = ThreadPoolExecutor(1).submit(lambda first=joining: (follower.enter(), first.result()))
    while not joining.done():
        leader.heartbeat()
        time.sleep(0.1)
    joining.result()
    assert third.generation == follower.generation and leader.heartbeat() == UNKNOWN_MEMBER


@test()
def leader_that_does_not_assign_is_replaced(c):
    host = owner(c, "g").host
    leader, follower = Member(host, "g", rebalance_ms=2000, session_ms=2000), Member(host, "g", rebalance_ms=2000, session_ms=2000)
    together(leader.enter, follower.enter)
    leader, follower = sorted((leader, follower), key=lambda m: m.id != m.leader)
    if leader.generation == follower.generation:
        waiting = ThreadPoolExecutor(1).submit(follower.sync)
        while not waiting.done():
            leader.heartbeat()
            time.sleep(0.1)
        assert waiting.result()[0] == REBALANCE
        assert follower.enter().leader == follower.id


@test()
def static_member_can_restart(c):
    host = owner(c, "g").host
    first, second = Member(host, "g", instance="one"), Member(host, "g", instance="two")
    together(first.enter, second.enter)
    if first.generation != second.generation:
        together(first.enter, second.enter)
    leader, follower = sorted((first, second), key=lambda m: m.id != m.leader)
    together(lambda: leader.sync({leader.id: b"L", follower.id: b"F"}), follower.sync)
    again = Member(host, "g", instance=follower.instance).enter()
    assert again.id != follower.id and again.generation == follower.generation and again.sync() == (0, b"F")
    assert leader.heartbeat() == 0, "There must be no rebalance"
    assert follower.heartbeat() == FENCED_INSTANCE and follower.commit({0: 1}) == {0: FENCED_INSTANCE} and follower.join() == FENCED_INSTANCE
    assert again.commit({0: 1}) == {0: 0}


@test()
def protocols_have_to_match(c):
    host = owner(c, "g").host
    first = Member(host, "g").enter(protocols=(("sticky", b"1"), ("range", b"2")))
    assert first.protocol == "sticky" and first.sync({first.id: b""}) == (0, b"")
    second = Member(host, "g")
    assert second.join(protocols=(("other", b""),), version=3) == INCONSISTENT and second.join(protocols=(), version=3) == INCONSISTENT
    joining = ThreadPoolExecutor(1).submit(lambda: second.enter(protocols=(("range", b"3"),)))
    eventually(lambda: first.heartbeat() == REBALANCE, "the rebalance")
    first.enter(protocols=(("sticky", b"1"), ("range", b"2")))
    joining.result()
    assert first.protocol == second.protocol == "range" and first.members == {first.id: b"2", second.id: b"3"}
    short = Member(host, "g", session_ms=10)
    assert short.join() == 26


@test(endpoint="<offset_expiration_seconds>3</offset_expiration_seconds>")
def administration(c):
    host = owner(c, "g").host
    m = Member(host, "g").enter()
    m.sync({m.id: b"work"})
    m.commit({0: 1})
    def described(name):
        a = Answer(m.client.request(15, 4, array([text(name)]) + b"\0"))
        a.number("i"), a.number("i")
        return a.number("h"), a.text(), a.text(), a.text(), a.text(), a.list(lambda: (a.text(), a.text(), a.text(), a.text(), a.bytes("i"), a.bytes("i")))
    def deleted(name):
        a = Answer(m.client.request(42, 1, array([text(name)])))
        a.number("i"), a.number("i")
        return a.text(), a.number("h")
    def listed():
        a = Answer(m.client.request(16, 2, b""))
        a.number("i"), a.number("h")
        return dict(a.list(lambda: (a.text(), a.text())))
    assert described("g") == (0, "g", "Stable", "consumer", "range", [(m.id, None, "wire", "", b"meta", b"work")])
    assert listed() == {"g": "consumer"} and deleted("g") == ("g", NON_EMPTY)
    for _ in range(50):  # Offsets of a group with members do not expire.
        assert m.heartbeat() == 0
        time.sleep(0.1)
    assert m.committed() == {0: (1, "")} and m.leave() == 0
    assert described("g")[2] == "Empty" and deleted("g") == ("g", 0) and deleted("g") == ("g", NOT_FOUND)
    assert m.committed() == {} and listed() == {} and described("g")[2] == "Dead"
    alone = Member(host, "g")
    for i in range(50):  # Nor those that are still being committed.
        assert alone.commit({0: i}) == {0: 0}
        time.sleep(0.1)
    assert alone.committed() == {0: (49, "")}
    eventually(lambda: alone.committed() == {}, "the expiration")


@test()
def listeners_share_the_groups(c):
    broker = owner(c, "g")
    second = broker.host + "0"
    broker.stop()
    broker.config.write_text(broker.config.read_text().replace("<tcp_port>", f"<listen_host>{second}</listen_host><tcp_port>"))
    broker.start()
    eventually(lambda: owner(c, "g") is broker, "the return")
    leader, follower = Member(broker.host, "g"), Member(second, "g")
    together(leader.enter, follower.enter)
    if leader.generation != follower.generation:
        together(leader.enter, follower.enter)
    assert leader.generation == follower.generation
    time.sleep(3)
    assert leader.commit({0: 1}) == follower.commit({0: 1}) == {0: REBALANCE}
    assert leader.leave() == 0 and follower.heartbeat() == REBALANCE


def supported(host, port):
    a = Answer(Client(host, port).request(18, 0, b""))
    a.number("h")
    return {key: (low, high) for key, low, high in a.list(lambda: (a.number("h"), a.number("h"), a.number("h")))}


@test()
def endpoints_share_the_groups(c):
    """For example for clients inside and outside of a network. Without `brokers`, clients could not find the coordinator."""
    for r in c.replicas:
        config = r.config.read_text()
        block = config[config.index("<kafka>"):config.index("</kafka>") + 8]
        outside = block.replace("kafka>", "outside>").replace("19092", "19093")
        alone = re.sub("<brokers>.*?</brokers>|<broker_id>.*?</broker_id>", "", block).replace("kafka>", "alone>").replace("19092", "19094")
        r.stop()
        r.config.write_text(config.replace("</protocols>", outside + alone + "</protocols>"))
        r.start()
    broker = owner(c, "g")
    a = Answer(Client(c.a.host, 19093).request(10, 1, text("g") + b"\0"))
    a.number("i"), a.number("h"), a.text(), a.number("i")
    assert (a.text(), a.number("i")) == (broker.host, 19093)
    m = Member(broker.host, "g")
    assert m.commit({0: 1}) == {0: 0}
    m.client = Client(broker.host, 19093)
    assert m.committed() == {0: (1, "")} and m.commit({0: 2}) == {0: 0}
    assert supported(broker.host, 19093)[11] == (1, 5) and 11 not in supported(broker.host, 19094)
    time.sleep(3)  # The endpoint without `brokers` has the same `broker_id` on both servers, and must not disturb.
    assert [r.name for r in registered(c)] == [r.name for r in c.replicas] and m.committed() == {0: (2, "")}


@test()
def second_server_with_the_same_id_has_no_groups(c):
    owner(c, "g")
    c.b.stop()
    c.b.config.write_text(c.b.config.read_text().replace("<broker_id>2<", "<broker_id>1<"))
    c.b.start()
    eventually(lambda: "Another server has the Kafka broker_id 1" in c.b.log.read_text(errors="replace"), "the message")
    eventually(lambda: Member(c.a.host, "g").commit({0: 1}) == {0: 0}, "a commit")
    for _ in range(30):
        assert Member(c.b.host, "g").commit({0: 9}) == {0: NOT_COORDINATOR} and Member(c.a.host, "g").commit({0: 1}) == {0: 0}
        time.sleep(0.1)


def start_groups(c, count):
    """{name: (server, member)}"""
    def start(name):
        broker = owner(c, name)
        m = Member(broker.host, name, session_ms=60000).enter()
        assert m.sync({m.id: b""})[0] == 0 and m.commit({0: 1}) == {0: 0}
        return name, (broker, m)
    with ThreadPoolExecutor(20) as pool:
        return dict(pool.map(start, [f"group-{i}" for i in range(count)]))


@test(replicas=3, session_timeout_ms=4000)
def groups_are_spread_and_only_move_from_a_dead_server(c):
    count = 60
    owner(c, "warm up")
    eventually(lambda: len({owner(c, f"group-{i}").host for i in range(30)}) == 3, "all servers")
    groups = start_groups(c, count)
    spread = Counter(broker.name for broker, _ in groups.values())
    assert len(spread) == 3 and min(spread.values()) >= count // 10, spread
    c.b.stop(kill=True)
    start, moved = time.monotonic(), {name for name, (broker, _) in groups.items() if broker is c.b}
    while waiting := [name for name in moved if coordinator(c.a.host, name)[1] in (2, -1)]:
        assert time.monotonic() - start < 20, waiting
        for name in groups.keys() - moved:
            assert groups[name][1].heartbeat() == 0 and groups[name][1].commit({0: 2}) == {0: 0}, name
    for name in moved:
        host = owner(c, name).host
        assert Member(host, name).committed() == {0: (1, "")}
        m = Member(host, name, session_ms=60000).enter()
        assert m.sync({m.id: b""})[0] == 0 and m.commit({0: 3}) == {0: 0}
    # They go back, and the others still do not notice anything.
    c.b.start()
    deadline = time.monotonic() + 60
    while back := [name for name in moved if coordinator(c.a.host, name)[1] != 2]:
        assert time.monotonic() < deadline, [(name, coordinator(c.a.host, name)) for name in back]
        for name in back:  # A real member would answer the rebalance.
            broker = owner(c, name)
            m = Member(broker.host, name, session_ms=1000, rebalance_ms=1000)
            m.join()
        time.sleep(0.2)
    for name in groups.keys() - moved:
        assert groups[name][1].heartbeat() == 0 and groups[name][1].commit({0: 2}) == {0: 0}, name
    for name in moved:
        assert eventually(lambda: Member(c.b.host, name).committed() == {0: (3, "")}, name)


@test(replicas=3, session_timeout_ms=30000)
def planned_stop_hands_groups_over(c):
    groups = start_groups(c, 12)
    name = next(name for name, (broker, _) in groups.items() if broker is c.b)
    c.b.signal(signal.SIGTERM)
    start = time.monotonic()
    eventually(lambda: coordinator(c.a.host, name)[1] in (1, 3), "another coordinator")
    host = owner(c, name).host
    assert eventually(lambda: Member(host, name).committed() == {0: (1, "")}, "the offsets") and time.monotonic() - start < 10


@test(replicas=3, session_timeout_ms=3000)
def frozen_coordinator_cannot_commit(c):
    broker = owner(c, "g")
    other = next(r for r in c.replicas if r is not broker)
    old = Member(broker.host, "g", session_ms=60000).enter()
    old.sync({old.id: b""})
    assert old.commit({0: 1}) == {0: 0}
    broker.signal(signal.SIGSTOP)
    eventually(lambda: coordinator(other.host, "g")[1] not in (-1, c.replicas.index(broker) + 1), "another coordinator", timeout=30)
    new = Member(owner(c, "g", other.host).host, "g", session_ms=60000).enter()
    new.sync({new.id: b""})
    assert new.committed() == {0: (1, "")} and new.commit({0: 2}) == {0: 0}
    broker.signal(signal.SIGCONT)
    assert old.commit({0: 99})[0] in (NOT_COORDINATOR, NOT_AVAILABLE, UNKNOWN_MEMBER)
    for _ in range(20):
        assert old.commit({0: 99})[0] != 0
        time.sleep(0.05)
    assert new.committed() == {0: (2, "")} or new.heartbeat() != 0
    eventually(lambda: Member(owner(c, "g", other.host).host, "g").committed() == {0: (2, "")}, "the offset")


@test(session_timeout_ms=10000)
def groups_survive_a_short_loss_of_keeper(c):
    m = Member(owner(c, "g").host, "g", session_ms=60000).enter()
    m.sync({m.id: b""})
    assert m.commit({0: 1}) == {0: 0}
    for keeper in c.keepers:
        keeper.stop(kill=True)
    assert m.commit({0: 2})[0] != 0
    for keeper in c.keepers:
        keeper.start(wait=False)
    eventually(lambda: m.commit({0: 3}) == {0: 0}, "a commit", timeout=60)
    assert m.heartbeat() == 0 and m.committed() == {0: (3, "")}
