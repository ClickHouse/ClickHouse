"""Names an x86-64 code-layout cause of a reproduced performance-comparison regression.

The branch predictor of the x86-64 runner tells branches apart by the low 24 bits of their
address (https://github.com/ClickHouse/ClickHouse/issues/137677), so two hot functions more than
16 MiB apart at addresses equal modulo 16 MiB are slower in one build than in another that runs
the same instructions. The check reads only what the job already has in its workdir: the artifacts
of compare.sh and the symbol tables of the two binaries.
"""

import bisect
import mmap
import os
import re
import statistics
import struct
from collections import Counter, defaultdict

ALIAS_PERIOD = 1 << 24
# One 32-byte fetch block: #137677's standalone program collides at 0x20 bytes and not at 0x40.
ALIAS_WINDOW = 32
HOT_MIN_SAMPLES = 3
HOT_MIN_SHARE = 0.01
MAX_INSTRUCTIONS_DIFF = 0.02
# Larger values are wrapped PMU counters, not instruction counts.
MAX_INSTRUCTIONS = 10**13
SIDES = ("left", "right")


def _cpu_leaves(path, keys):
    """{(test, query_index): Counter(leaf function -> CPU samples)} of report/stacks.<side>.tsv."""
    leaves = defaultdict(Counter)
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            test, index, trace_type, _, trace, count = line.rstrip("\n").split("\t")
            key = (test, int(index))
            if trace_type != "CPU" or key not in keys:
                continue
            leaf = trace.rsplit(";", 1)[-1]
            if leaf and not leaf.startswith("libunwind::"):
                leaves[key][leaf] += int(count)
    return leaves


def _sampled_addresses(path):
    """{function: [sampled address]} of <side>-addresses.tsv, names as in compare.sh's `addresses_src`."""
    addresses = defaultdict(list)
    with open(path, encoding="utf-8", errors="replace") as f:
        next(f), next(f)
        for line in f:
            addr, name = line.rstrip("\n").split("\t", 1)
            addresses[re.sub(r"[.]llvm[.][0-9]+", "", name.rsplit("#", 1)[-1], count=1)].append(int(addr))
    return addresses


def _function_symbols(path):
    """[(start, end, name offset)] of the defined functions in the ELF .symtab of `path`, and its string table."""
    with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m:
        shoff = struct.unpack_from("<Q", m, 0x28)[0]
        shentsize, shnum = struct.unpack_from("<HH", m, 0x3A)
        sections = [struct.unpack_from("<IIQQQQIIQQ", m, shoff + i * shentsize) for i in range(shnum)]
        symtab = next(s for s in sections if s[1] == 2)  # SHT_SYMTAB
        strtab = sections[symtab[6]]
        functions = [
            (value, value + size, name)
            for name, info, _, shndx, value, size in struct.iter_unpack("<IBBHQQ", m[symtab[4] : symtab[4] + symtab[5]])
            if info & 0xF == 2 and shndx and size  # defined STT_FUNC
        ]
        return functions, m[strtab[4] : strtab[4] + strtab[5]]


def _symbol_ranges(symbols, strings, names):
    """{name: {(start, end)}} of the symbols of `_function_symbols` whose name is in `names`."""
    ranges = defaultdict(set)
    for start, end, offset in symbols:
        name = strings[offset : strings.index(b"\0", offset)]
        if name in names:
            ranges[name].add((start, end))
    return ranges


def _folded_copies(workdir, tested, reference):
    """{function of `tested` ({function: [tested address]}): the `reference` addresses inside the reference binary's
    copies of the code that the tested binary has there}, matched by the mangled names of all the symbols of that code:
    identical code folding gives one copy several names, and each build reports one of them. A name that either binary
    defines at more than one address range (a local function of several translation units) identifies no copy and is
    not used. {} without symbol tables."""
    try:
        right, right_strings = _function_symbols(os.path.join(workdir, "right", "clickhouse"))
        left, left_strings = _function_symbols(os.path.join(workdir, "left", "clickhouse"))
    except (OSError, ValueError, IndexError, StopIteration, struct.error):
        return {}
    right.sort()
    starts = [start for start, _, _ in right]
    names = defaultdict(set)
    for f, lst in tested.items():
        for x in lst:
            i = bisect.bisect_right(starts, x) - 1
            j = i
            while j >= 0 and starts[j] == starts[i]:
                if x < right[j][1]:
                    names[f].add(right_strings[right[j][2] : right_strings.index(b"\0", right[j][2])])
                j -= 1
    wanted = set().union(*names.values())
    tested_ranges, ranges = _symbol_ranges(right, right_strings, wanted), _symbol_ranges(left, left_strings, wanted)
    unique = {n for n in wanted if len(tested_ranges[n]) == 1 and len(ranges[n]) == 1}
    sampled = sorted(a for lst in reference.values() for a in lst)
    return {
        f: [a for lo, hi in set().union(*(ranges[n] for n in ns & unique)) for a in sampled[bisect.bisect_left(sampled, lo) : bisect.bisect_left(sampled, hi)]]
        for f, ns in names.items()
    }


def _profile_timeouts(path):
    """{side: set(query_id)} of the profile runs listed in analyze/profile-timeouts.tsv."""
    timeouts = {side: set() for side in SIDES}
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            _, _, query_id, version, _ = line.rstrip("\n").split("\t")
            timeouts[SIDES[int(version)]].add(query_id)
    return timeouts


def _instructions(path, keys, timeouts):
    """{(test, query_index): mean PerfInstructions of the completed profile runs, as compare.sh's profile_run_counters}."""
    runs = defaultdict(Counter)
    with open(path, encoding="utf-8", errors="replace") as f:
        columns = next(f).rstrip("\n").split("\t")
        next(f)
        kind, query_id, events = (columns.index(c) for c in ("type", "query_id", "ProfileEvents"))
        for line in f:
            fields = line.rstrip("\n").split("\t")
            match = re.fullmatch(r"(.+)[.]query([0-9]+)[.](profile[0-9]+)", fields[query_id])
            if fields[kind] != "QueryFinish" or not match or fields[query_id] in timeouts or (match[1], int(match[2])) not in keys:
                continue
            value = re.search(r"'PerfInstructions':([0-9]+)", fields[events])
            if value:
                runs[match[1], int(match[2])][match[3]] += int(value[1])
    result = {}
    for key, by_run in runs.items():
        counts = [n for n in by_run.values() if 0 < n <= MAX_INSTRUCTIONS]
        if counts:
            result[key] = statistics.fmean(counts)
    return result


def _aliasing_pairs(addresses):
    """[(distance, f, x, g, y)]: sampled addresses x of f and y of g, >= 16 MiB apart, equal modulo 16 MiB."""
    points = sorted((a % ALIAS_PERIOD, a, f) for f, lst in addresses.items() for a in lst)
    points += [(m + ALIAS_PERIOD, a, f) for m, a, f in points if m < ALIAS_WINDOW]
    best = {}
    for i, (m, x, f) in enumerate(points):
        for n, y, g in points[i + 1 :]:
            if n - m > ALIAS_WINDOW:
                break
            if f != g and abs(x - y) >= ALIAS_PERIOD - ALIAS_WINDOW:
                pair = tuple(sorted((f, g)))
                if pair not in best or n - m < best[pair][0]:
                    best[pair] = (n - m, f, x, g, y)
    return list(best.values())


def _short_name(name):
    """`name` with the contents of balanced <...> and (...) elided, at most 100 characters."""
    closers = {"<": ">", "(": ")"}
    out, stack = [], []
    for c in name:
        if c in closers:
            if not stack:
                out.append(c + "...")
            stack.append(closers[c])
        elif c in closers.values():
            if not stack or stack.pop() != c:
                out, stack = [name], []
                break
            if not stack:
                out.append(c)
        elif not stack:
            out.append(c)
    short = "".join(out) if not stack else name
    return short if len(short) <= 100 else short[:97] + "..."


def branch_alias_notes(workdir, keys):
    """{(test, query_index): note} for the queries of `keys` whose slowdown matches a 16 MiB code alias.

    A note means: two functions hot in the query on either build, each with at least HOT_MIN_SAMPLES CPU samples
    of it in the tested (right) build and sampled in the reference (left) build, under its name or in the reference
    binary's copy of its code (`_folded_copies`), alias there; on the reference build no two of those hot functions
    do, and both run the same number of instructions. Never raises.
    """
    keys = set(keys)
    paths = [
        os.path.join(workdir, name)
        for side in SIDES
        for name in (f"report/stacks.{side}.tsv", f"{side}-addresses.tsv", f"{side}-query-log.tsv")
    ] + [os.path.join(workdir, "analyze/profile-timeouts.tsv")]
    if not keys or not all(os.path.isfile(p) for p in paths):
        return {}
    try:
        return _notes(workdir, keys)
    except Exception as e:  # The note is informational: a malformed artifact must not fail the job.
        print(f"WARNING: code layout check skipped: {e!r}")
        return {}


def _notes(workdir, keys):
    leaves = {side: _cpu_leaves(os.path.join(workdir, f"report/stacks.{side}.tsv"), keys) for side in SIDES}
    hot = {}
    for key in keys:
        hot[key] = {}
        for side in SIDES:
            samples = leaves[side].get(key, Counter())
            total = sum(samples.values())
            hot[key][side] = {f for f, n in samples.items() if n >= max(HOT_MIN_SAMPLES, HOT_MIN_SHARE * total)}
    all_hot = set().union(*(functions for by_side in hot.values() for functions in by_side.values()))
    addresses = {s: _sampled_addresses(os.path.join(workdir, f"{s}-addresses.tsv")) for s in SIDES}
    unmatched = {f: addresses["right"][f] for f in all_hot if f in addresses["right"] and f not in addresses["left"]}
    folded = _folded_copies(workdir, unmatched, addresses["left"]) if unmatched else {}
    timeouts = _profile_timeouts(os.path.join(workdir, "analyze/profile-timeouts.tsv"))
    instructions = {s: _instructions(os.path.join(workdir, f"{s}-query-log.tsv"), keys, timeouts[s]) for s in SIDES}

    notes = {}
    for key in sorted(keys):
        samples = leaves["right"].get(key, Counter())
        either = hot[key]["left"] | hot[key]["right"]
        reference_addresses = {f: addresses["left"].get(f) or folded.get(f) for f in either}
        # A count, not a share: the slowdown itself inflates the tested build's sample total.
        tested = _aliasing_pairs(
            {
                f: addresses["right"][f]
                for f in either
                if samples[f] >= HOT_MIN_SAMPLES and f in addresses["right"] and reference_addresses[f]
            }
        )
        reference = _aliasing_pairs({f: a for f, a in reference_addresses.items() if a})
        left, right = instructions["left"].get(key), instructions["right"].get(key)
        if not tested or reference or not left or not right:
            continue
        if abs(right - left) > MAX_INSTRUCTIONS_DIFF * left:
            continue
        _, f, x, g, y = max(tested, key=lambda p: samples[p[1]] + samples[p[3]])
        notes[key] = (
            f"Code layout: in the tested build {_short_name(f)} ({x:#x}) and {_short_name(g)} ({y:#x}) run at "
            f"addresses within {ALIAS_WINDOW} bytes of each other modulo 16 MiB, which the branch predictor of "
            "this CPU cannot tell apart (https://github.com/ClickHouse/ClickHouse/issues/137677); the reference "
            f"build has no such pair and both run the same number of instructions ({left / 1e9:.2f} vs {right / 1e9:.2f} billion)"
        )
    return notes
