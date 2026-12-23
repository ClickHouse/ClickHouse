"""Paired performance comparison of two binaries.

Both clusters run at once and get the load in turns, in ABBA order, so that slow changes of the machine cancel out. For every metric the
slowdown of each pair gives a 95% confidence interval. A slowdown is a failure if it is certainly there and may exceed the limit, a pass
if it is certainly below the limit, and otherwise the result is inconclusive.
"""
import json
import math
import statistics

LIMIT = 1.10
T_975 = {3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 11: 2.201, 13: 2.160, 15: 2.131, 19: 2.093}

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


def judge(ratios):
    logs = [math.log(x) for x in ratios]
    half = T_975[len(logs) - 1] * statistics.stdev(logs) / math.sqrt(len(logs))
    low, high = (math.exp(statistics.mean(logs) + sign * half) for sign in (-1, 1))
    verdict = ("slower, within the limit" if low > 1 else "ok") if high < LIMIT else "slower" if low > 1 else "inconclusive"
    return verdict, round(low, 3), round(high, 3)


def compare(make, baseline, binary, subnet, only=(), pairs=6):
    """Returns the exit code."""
    assert set(only) <= set(CASES), f"Unknown cases {set(only) - set(CASES)}, known: {list(CASES)}"
    verdicts = []

    def load(c):
        """Consumers start at the end of what their replica has, so it must have the records of the previous load."""
        c.sync()
        return c.load(**load_options)

    for number, (name, (cluster_options, load_options, names)) in enumerate(CASES.items()):
        if only and name not in only:
            continue
        with make(baseline, subnet + 2 * number, timed=True, **cluster_options) as old, make(binary, subnet + 2 * number + 1, timed=True, **cluster_options) as new:
            samples = []
            for c in (old, new):  # Warm up, and give a replay something to read.
                c.load(producers=8, consumers=0, batch=1000, records=100000 if name == "replay" else 10000)
                load(c)
            for pair in range(pairs):
                order = (old, new) if pair % 2 == 0 else (new, old)
                results = {id(c): metrics(load(c)) for c in order}
                samples.append((results[id(old)], results[id(new)]))
        for metric in names:
            verdict, low, high = judge([max(n[metric], 1e-3) / max(o[metric], 1e-3) for o, n in samples])
            verdicts.append(verdict)
            print(json.dumps({"case": name, "metric": metric, "verdict": verdict, "new_to_old": [low, high],
                              "old": round(statistics.median(o[metric] for o, _ in samples), 2),
                              "new": round(statistics.median(n[metric] for _, n in samples), 2)}), flush=True)
        tails = {m: [round(statistics.median(s[i][m] for s in samples), 1) for i in (0, 1)] for m in ("ack_p99", "e2e_p99") if m in samples[0][0]}
        if tails:  # Too noisy for a precise limit.
            verdict = "slower" if any(new > 1.5 * old for old, new in tails.values()) else "ok"
            verdicts.append(verdict)
            print(json.dumps({"case": name, "metric": "tails", "verdict": verdict, "old_and_new": tails}), flush=True)
    return 1 if "slower" in verdicts else 2 if "inconclusive" in verdicts else 0
