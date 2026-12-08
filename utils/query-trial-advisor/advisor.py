"""Offline advisor for matched query trials. Run: python3 advisor.py < trials.json.
Input is trusted, sealed benchmark evidence, not SQL or a database connection.
Each trial contains case, baseline_us, candidate_us, baseline_digest,
candidate_digest, and candidate_peak_bytes. Digests must encode equivalent
results using a caller-defined canonicalization. Times are pre-aggregated
measurements from repeated, comparable runs; this tool does not measure noise.
"""
import json
import sys
from fractions import Fraction
from statistics import median


def integer(value, minimum):
    return type(value) is int and minimum <= value <= 2**63 - 1


def advise(cases, trials, memory_limit, minimum_gain_bps=1000, max_regression_bps=500):
    if (not isinstance(cases, list) or not 1 <= len(cases) <= 1000
            or any(not isinstance(c, str) or not c or len(c) > 256 for c in cases)
            or len(set(cases)) != len(cases) or not integer(memory_limit, 1)
            or not integer(minimum_gain_bps, 0) or minimum_gain_bps > 10000
            or not integer(max_regression_bps, 0) or max_regression_bps > 10000):
        raise ValueError("invalid policy or case manifest")
    if not isinstance(trials, list) or len(trials) != len(cases):
        return {"action": "retain", "reason": "incomplete_trials"}
    seen = set()
    gains = []
    for row in trials:
        if not isinstance(row, dict):
            return {"action": "retain", "reason": "invalid_trial"}
        case = row.get("case")
        if not isinstance(case, str) or case not in cases or case in seen:
            return {"action": "retain", "reason": "unexpected_or_duplicate_case"}
        seen.add(case)
        b, c, m = (row.get(k) for k in ("baseline_us", "candidate_us", "candidate_peak_bytes"))
        if not integer(b, 1) or not integer(c, 1) or not integer(m, 0):
            return {"action": "retain", "reason": "invalid_trial"}
        digest = row.get("baseline_digest")
        if (not isinstance(digest, str) or len(digest) != 64
                or any(ch not in "0123456789abcdef" for ch in digest)
                or digest != row.get("candidate_digest")):
            return {"action": "retain", "reason": "result_mismatch"}
        if m > memory_limit:
            return {"action": "retain", "reason": "memory_limit"}
        gain = Fraction((b - c) * 10000, b)
        if gain < -max_regression_bps:
            return {"action": "retain", "reason": "case_regression"}
        gains.append(gain)
    gain = median(gains)
    eligible = gain >= minimum_gain_bps
    return {"action": "propose_canary" if eligible else "retain",
            "reason": "matched_trials" if eligible else "insufficient_gain",
            "median_gain_bps": str(gain), "requires_approval": eligible}


def main():
    try:
        raw = sys.stdin.buffer.read(4 * 1024 * 1024 + 1)
        if len(raw) > 4 * 1024 * 1024:
            raise ValueError("input too large")
        data = json.loads(raw)
        print(json.dumps(advise(**data)))
    except (ValueError, TypeError, RecursionError):
        print('{"action":"retain","reason":"invalid_input"}')
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
