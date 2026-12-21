"""Measure how many C++ compilation targets depend on each project header."""

import gzip
import json
import os
import re
import subprocess
from collections import defaultdict
from functools import cache
from pathlib import Path

SNAPSHOT = "header_dependencies.json.gz"
ROOTS = ("src/", "base/", "programs/")
HEADERS = (".h", ".hpp", ".inl")


def collect(build_dir, source_dir):
    """Read Ninja's depfile database, including dependencies restored by sccache.

    Keep object paths (including the CMake target) as identities. One bit per
    object keeps even the most widely included headers small in the report.
    """
    source_dir = Path(source_dir).resolve()
    prefixes = (f"{source_dir}/", ".clickhouse-source/", os.path.relpath(source_dir, build_dir) + "/")

    @cache
    def header(line):
        path = line.strip().decode()
        for prefix in prefixes:
            if path.startswith(prefix):
                path = path[len(prefix) :]
                if path.startswith(ROOTS) and path.endswith(HEADERS) and ".." not in path.split("/"):
                    return path
        return None

    targets = []
    masks = defaultdict(int)
    with subprocess.Popen(["ninja", "-t", "deps"], cwd=build_dir, stdout=subprocess.PIPE) as ninja:
        bit = 0
        for line in ninja.stdout:
            if line.startswith(b"    "):
                if bit and (name := header(line)):
                    masks[name] |= bit
            else:
                bit = 0
                target = line.partition(b": ")[0].decode()
                if target.startswith(ROOTS) and target.endswith((".cpp.o", ".cc.o", ".cxx.o")) and line.endswith(b"(VALID)\n"):
                    bit = 1 << len(targets)
                    targets.append(target)
        if ninja.wait():
            raise RuntimeError("Could not read Ninja dependencies")
    if not targets or not masks:
        raise RuntimeError("No project dependencies in Ninja's build log")

    # Ninja records the transitive closure. Literal include edges explain the
    # change to the reviewer, but never determine which objects are counted.
    includes = {}
    for name in masks:
        path = source_dir / name
        # A reused build directory may still mention deleted files.
        if not path.is_file():
            continue
        text = path.read_text(errors="replace")
        edges = set()
        for quote, dep in re.findall(r'^\s*#\s*include\s*([<"])([^">]+)', text, re.MULTILINE):
            roots = (os.path.dirname(name) + "/", *ROOTS) if quote == '"' else ROOTS
            for root in roots:
                resolved = os.path.normpath(root + dep)
                if resolved in masks:
                    edges.add(resolved)
                    break
        if edges:
            includes[name] = sorted(edges)

    # A compiler cache hit has a Ninja duration too, but no Clang time trace.
    # Only use times of objects for which the compiler actually ran.
    durations = {}
    with (Path(build_dir) / ".ninja_log").open() as log:
        for line in log:
            fields = line.rstrip().split("\t")
            if len(fields) >= 5 and fields[3].endswith(".o"):
                durations[fields[3]] = int(fields[1]) - int(fields[0])
    return {
        "targets": targets,
        "headers": {name: hex(mask) for name, mask in masks.items()},
        "includes": includes,
        "compile_ms": {t: durations[t] for t in targets if (Path(build_dir) / t).with_suffix(".json").is_file()},
    }


def write_snapshot(build_dir, source_dir, output):
    data = collect(build_dir, source_dir)
    with gzip.open(output, "wt", compresslevel=3) as stream:
        json.dump(data, stream)
    print(f"Saved dependencies of {len(data['targets'])} objects on {len(data['headers'])} headers in {output}")
