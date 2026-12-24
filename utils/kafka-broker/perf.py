"""Paired performance comparison of two binaries.

Both clusters run at once and get the load in turns, in ABBA order, so that slow changes of the machine cancel out. For every metric the
slowdown of each pair gives a 95% confidence interval. A slowdown is a failure if it is certainly there and may exceed the limit, a pass
if it is certainly below the limit. Otherwise there are more pairs, up to a maximum, and then the result is inconclusive.
A slowdown also has to show up in all pairs, because the more often one looks, the more often there is one by chance.
"""
import json
import math
import statistics
import time

LIMIT = 1.10
TAIL_LIMIT = 1.50
PAIRS = (6, 12, 20)
T_975 = {5: 2.571, 11: 2.201, 19: 2.093}

# name: (cluster options, load options, metrics). Metrics are costs: lower is better.
CASES = {
    # Keeper 1 leads. The first list has the Keepers that the writer and the reader are connected to: these are the extremes.
    "small_writes": (dict(partitions=16, connect_to=[1, 2]), dict(producers=256, consumers=16, batch=10, seconds=2), ("time_per_record", "ack_p50", "e2e_p50", "cpu_per_record")),
    "small_writes_follower": (dict(partitions=16, connect_to=[2, 1]), dict(producers=256, consumers=16, batch=10, seconds=2), ("time_per_record", "ack_p50", "e2e_p50", "cpu_per_record")),
    "small_writes_all": (dict(partitions=16, connect_to=[1, 2]), dict(producers=256, consumers=16, batch=10, acks=-1, idempotent=True, seconds=2), ("time_per_record", "ack_p50", "e2e_p50", "cpu_per_record")),
    # Far from the limit of the broker, so the latency is not that of a queue.
    "steady_writes": (dict(partitions=16, connect_to=[1, 2]), dict(producers=500, consumers=16, batch=10, rate=5, seconds=3), ("ack_p50", "e2e_p50", "cores")),
    # Eight times as many parts to replicate.
    "buckets": (dict(partitions=16, buckets=8, connect_to=[1, 2]), dict(producers=8, consumers=32, batch=5, rate=5, per_request=8, per_fetch=8, seconds=3), ("ack_p50", "e2e_p50", "cores")),
    "bulk_writes": (dict(partitions=4), dict(producers=8, consumers=0, batch=5000, seconds=2), ("time_per_record", "cpu_per_record")),
    "tail_fan_out": (dict(partitions=1), dict(producers=1, consumers=1000, batch=10, rate=20, seconds=2), ("ack_p50", "e2e_p50", "cores")),
    # 2 million idle channels, 8 gateways that come at once after an absence and follow 30000 of them each, and messages from both servers.
    "chat": (dict(partitions=1000, topics="guild-*", connect_to=[1, 2]), dict(chat=True), ("start_ms", "caught_up_ms", "e2e_p50", "cores")),
    "replay": (dict(partitions=1), dict(mode="replay", consumers=64, seconds=2), ("time_per_consumed", "cpu_per_consumed")),
}


def metrics(r):
    result = {"cores": r["cores"]}
    if r["produced_s"]:
        result |= {"time_per_record": 1e6 / r["produced_s"], "ack_p50": r["ack_ms"][0], "ack_p99": r["ack_ms"][1]}
        result["cpu_per_record"] = r["cores"] * r["seconds"] * 1e6 / r["produced"]
    if r["e2e_ms"]:
        result |= {"e2e_p50": r["e2e_ms"][0], "e2e_p99": r["e2e_ms"][1]}
    if r["consumed_s"]:
        result |= {"time_per_consumed": 1e6 / r["consumed_s"], "cpu_per_consumed": r["cores"] * r["seconds"] * 1e6 / r["consumed"]}
    return result


def chat(c, channels=2_000_000, seconds=5):
    if not int(c.a.query("SELECT count() FROM kafka_log")):
        c.a.query(f"INSERT INTO kafka_log (topic, partition_id, value) SELECT concat('guild-', toString(intDiv(number, 1000))), number % 1000, 'idle' FROM numbers({channels})")
        c.sync()
    senders = [c.start_chat("send", r.host, channels=channels, rate=2000, seconds=seconds + 2, seed=i + 1) for i, r in enumerate(c.replicas)]
    time.sleep(1)
    cpu, start = sum(r.cpu() for r in c.replicas), time.monotonic()
    gateways = [c.start_chat("follow", c.replicas[i % 2].host, channels=channels, follow=30000, back=20, warm=2, seconds=seconds, seed=i + 10) for i in range(8)]
    outputs = []
    for process in gateways + senders:
        out, err = process.communicate(timeout=60)
        assert process.returncode == 0, err
        outputs.append(json.loads(out))
        if len(outputs) == len(gateways):
            cores = (sum(r.cpu() for r in c.replicas) - cpu) / (time.monotonic() - start)
    followed, sent = outputs[:len(gateways)], outputs[len(gateways):]
    assert not any(x["errors"] for x in sent) and all(x["e2e_ms"] for x in followed), outputs
    return {"start_ms": max(x["offsets_ms"] + x["first_fetch_ms"] for x in followed), "caught_up_ms": max(x["caught_up_ms"] for x in followed),
            "e2e_p50": statistics.median(x["e2e_ms"][0] for x in followed), "e2e_p99": max(x["e2e_ms"][1] for x in followed), "cores": cores}


def judge(ratios, limit=LIMIT):
    logs = [math.log(x) for x in ratios]
    half = T_975[len(logs) - 1] * statistics.stdev(logs) / math.sqrt(len(logs))
    low, high = (math.exp(statistics.mean(logs) + sign * half) for sign in (-1, 1))
    verdict = ("slower, within the limit" if low > 1 else "ok") if high < limit else "slower" if low > 1 else "inconclusive"
    return verdict, round(low, 3), round(high, 3)


def compare(make, baseline, binary, subnet, only=()):
    """Returns the exit code."""
    assert set(only) <= set(CASES), f"Unknown cases {set(only) - set(CASES)}, known: {list(CASES)}"
    verdicts = []

    def load(c):
        """Consumers start at the end of what their replica has, so it must have the records of the previous load."""
        c.sync()
        return chat(c) if "chat" in load_options else metrics(c.load(**load_options))

    for number, (name, (cluster_options, load_options, names)) in enumerate(CASES.items()):
        if only and name not in only:
            continue
        with make(baseline, subnet + 2 * number, timed=True, **cluster_options) as old, make(binary, subnet + 2 * number + 1, timed=True, **cluster_options) as new:
            samples = []
            for c in (old, new):  # Warm up, and give a replay something to read.
                if name != "chat":
                    c.load(producers=8, consumers=0, batch=1000, records=100000 if name == "replay" else 10000)
                load(c)
            for pairs in PAIRS:
                for pair in range(len(samples), pairs):
                    order = (old, new) if pair % 2 == 0 else (new, old)
                    results = {id(c): load(c) for c in order}
                    samples.append((results[id(old)], results[id(new)]))
                judged = {metric: judge([max(n[metric], 1e-3) / max(o[metric], 1e-3) for o, n in samples]) for metric in names}
                if not {"slower", "inconclusive"} & {x[0] for x in judged.values()}:
                    break
        for metric, (verdict, low, high) in judged.items():
            verdicts.append(verdict)
            print(json.dumps({"case": name, "metric": metric, "verdict": verdict, "new_to_old": [low, high], "pairs": len(samples),
                              "old": round(statistics.median(o[metric] for o, _ in samples), 2),
                              "new": round(statistics.median(n[metric] for _, n in samples), 2)}), flush=True)
        # Too noisy for the same limit, and to look at them again and again: they do not ask for more pairs.
        for metric in ("ack_p99", "e2e_p99"):
            if metric in samples[0][0]:
                verdict, low, high = judge([max(n[metric], 1e-3) / max(o[metric], 1e-3) for o, n in samples], TAIL_LIMIT)
                verdicts.append(verdict if verdict == "slower" else "ok")
                print(json.dumps({"case": name, "metric": metric, "verdict": verdict, "new_to_old": [low, high],
                                  "old": round(statistics.median(o[metric] for o, _ in samples), 1),
                                  "new": round(statistics.median(n[metric] for _, n in samples), 1)}), flush=True)
    return 1 if "slower" in verdicts else 2 if "inconclusive" in verdicts else 0
