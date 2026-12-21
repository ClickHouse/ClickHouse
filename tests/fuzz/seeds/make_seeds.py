#!/usr/bin/env python3
"""Build seed corpora for the libFuzzer targets from upstream test suites, test data and generators.

The sources are listed in `sources.json` next to this script: test data of this repository,
upstream repositories at a fixed revision, public corpora of other fuzzing projects, and
generated inputs (DEFLATE and LZMA streams, blocks of the ClickHouse compression codecs,
Vortex files).
Every rule of a source maps files to a fuzz target through an adapter that writes the input
layout the target expects (for example, the structure line in front of the data for a
`format_fuzzer` instance pinned to one format).

The output is one zip per target and source, `<out>/<target>/<source>-<YYYY-MM-DD>.zip`,
with the inputs named by their SHA-1 (as libFuzzer names corpus units) and a `SOURCE.txt`
with the provenance: URL, revision or SHA-256, license, rules, the ClickHouse version that
was used, and the text of every `NOTICE`, `LICENSE` or `COPYING` file in a directory above
a file that gave an input of the zip (third-party fixtures in `tests/queries` keep theirs
next to the files). The zips are reproducible: the same sources and binary give the same bytes.

The seed sets are kept in S3 next to the live corpus, immutable, one zip per source:

    s3://clickhouse-builds/fuzzer/seeds/<target>/<source>-<YYYY-MM-DD>.zip

The weekly `libFuzzer corpus minimization` job (`WeeklyFuzzersCorpus`) merges all of them
into the live corpus `fuzzer/corpus/<target>.zip` with `-merge=1`, so a seed enters the
corpus exactly when it adds coverage; the seed sets themselves are never modified.

Usage (from the repository root; `--clickhouse` is a release binary, needed for the
structure lines of the format targets, for the codec blocks and for the Vortex files):

    python3 tests/fuzz/seeds/make_seeds.py --out tmp/seeds --cache tmp/seeds-cache \\
        --clickhouse ./clickhouse [--source <name> ...]

Then upload the result (with the CI credentials) and run the minimization once:

    aws s3 cp --recursive tmp/seeds/ s3://clickhouse-builds/fuzzer/seeds/
    gh workflow run weekly_fuzzers_corpus.yml --repo ClickHouse/ClickHouse --ref master

The corpora of targets that no longer exist are reported by the nightly job and can be
deleted after their content is imported as seeds (the `orphan-execute-query-corpus`
source imports `execute_query_fuzzer` into `clickhouse_fuzzer`):

    aws s3 rm s3://clickhouse-builds/fuzzer/corpus/execute_query_fuzzer.zip
    aws s3 rm s3://clickhouse-builds/fuzzer/corpus/tcp_protocol_fuzzer.zip
    aws s3 rm s3://clickhouse-builds/fuzzer/corpus/test_basic_fuzzer.zip
"""

import argparse
import bz2
import datetime
import fnmatch
import functools
import hashlib
import io
import json
import lzma
import random
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import urllib.request
import zipfile
import zlib
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[2]
SOURCES_FILE = SCRIPT_DIR / "sources.json"

# Larger inputs make libFuzzer slow for the whole run (it mutates up to the longest unit)
# and are truncated to `max_len` anyway.
DEFAULT_MAX_SIZE = 1 << 20
# A fixed timestamp for the zip entries, so the archives are reproducible.
ZIP_DATE_TIME = (2020, 1, 1, 0, 0, 0)
# The structure line for a file whose schema cannot be read: malformed files are the most
# interesting inputs of a reader, so they are kept with a trivial structure.
UNREADABLE_SCHEMA_STRUCTURE = "x String"
DESCRIBE_BATCH = 100
# License and notice files of third-party data, which a copy of the data must retain.
NOTICE_FILE = re.compile(r"(NOTICE|LICEN[CS]E|COPYING)(\.\w+)?", re.IGNORECASE)


class Seeds:
    """The inputs per target of one source, deduplicated by content."""

    def __init__(self):
        self.by_target = {}
        # The files that gave the inputs of a target, for their license and notice files.
        self.origins = {}

    def add(self, target: str, data: bytes, origin=None) -> None:
        self.by_target.setdefault(target, {})[hashlib.sha1(data).hexdigest()] = data
        if origin is not None:
            self.origins.setdefault(target, set()).add(origin)


def matches(path: str, patterns) -> bool:
    return any(fnmatch.fnmatch(path, pattern) or fnmatch.fnmatch(Path(path).name, pattern) for pattern in patterns)


def rule_files(root: Path, rule: dict, source_exclude=()) -> list:
    files = set()
    for pattern in rule["glob"]:
        files.update(p for p in root.glob(pattern) if p.is_file())
    max_size = rule.get("max_size", DEFAULT_MAX_SIZE)
    exclude = [*source_exclude, *rule.get("exclude", [])]
    result = []
    for path in sorted(files):
        relative = str(path.relative_to(root))
        if matches(relative, exclude) or "/.git/" in f"/{relative}":
            continue
        if path.stat().st_size > max_size:
            continue
        result.append(path)
    return result


@functools.lru_cache(maxsize=None)
def directory_notices(directory: Path) -> tuple:
    return tuple(sorted(p for p in directory.iterdir() if p.is_file() and NOTICE_FILE.fullmatch(p.name)))


def notice_files(root: Path, origins) -> list:
    """The license and notice files in the directories between `root` (not included: its license is the one of
    the source) and the files."""
    found = set()
    for path in origins:
        for directory in path.parents:
            if directory == root or root not in directory.parents:
                break
            found.update(directory_notices(directory))
    return sorted(found)


# ---------------------------------------------------------------------------
# Fetching the sources
# ---------------------------------------------------------------------------


def run(cmd, **kwargs):
    return subprocess.run(cmd, check=True, **kwargs)


def fetch_git(source: dict, cache: Path) -> Path:
    """A sparse, blobless clone of the paths the rules need, at the pinned revision."""
    path = cache / source["name"]
    if not path.exists():
        run(["git", "clone", "--quiet", "--filter=blob:none", "--no-checkout", "--depth", "1", source["url"], str(path)])
    run(["git", "-C", str(path), "fetch", "--quiet", "--depth", "1", "--filter=blob:none", "origin", source["revision"]])
    directories = sorted({pattern.split("/")[0] for rule in source["rules"] for pattern in rule["glob"]})
    run(["git", "-C", str(path), "sparse-checkout", "set", "--no-cone", *[f"/{d}/" for d in directories]])
    run(["git", "-C", str(path), "checkout", "--quiet", "--detach", source["revision"]])
    return path


def fetch_zip(source: dict, cache: Path) -> tuple:
    """Download and unpack the zip; returns the directory and the SHA-256 of the zip."""
    archive = cache / f"{source['name']}.zip"
    if not archive.exists():
        with urllib.request.urlopen(source["url"], timeout=600) as response, open(archive, "wb") as out:
            shutil.copyfileobj(response, out)
    sha256 = hashlib.sha256(archive.read_bytes()).hexdigest()
    if source.get("sha256") and source["sha256"] != sha256:
        raise RuntimeError(f"SHA-256 of {source['url']} is {sha256}, expected {source['sha256']}")
    path = cache / source["name"]
    if not path.exists():
        with zipfile.ZipFile(archive) as zf:
            zf.extractall(path)
    return path, sha256


# ---------------------------------------------------------------------------
# ClickHouse helpers
# ---------------------------------------------------------------------------


class ClickHouse:
    def __init__(self, binary: str):
        self.binary = str(Path(binary).resolve())
        self.version = self.query("SELECT version()").strip()

    def query(self, query: str, path: str = "", ignore_error: bool = False) -> str:
        cmd = [self.binary, "local", "--query", query]
        if path:
            cmd += ["--path", path]
        if ignore_error:
            cmd.append("--ignore-error")
        return run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL if ignore_error else None).stdout.decode(
            # Column names of malformed files are not always valid UTF-8; they are written back as they were.
            errors="surrogateescape"
        )


def quote_string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def unescape_tsv(value: str) -> str:
    replacements = {"\\t": "\t", "\\n": "\n", "\\\\": "\\", "\\'": "'", "\\0": "\0"}
    result = []
    i = 0
    while i < len(value):
        pair = value[i : i + 2]
        if pair in replacements:
            result.append(replacements[pair])
            i += 2
        else:
            result.append(value[i])
            i += 1
    return "".join(result)


def quote_identifier(name: str) -> str:
    """A back-quoted identifier on one line, for any name a file can have."""
    for char, escaped in (("\\", "\\\\"), ("`", "\\`"), ("\n", "\\n"), ("\r", "\\r"), ("\t", "\\t"), ("\0", "\\0")):
        name = name.replace(char, escaped)
    return f"`{name}`"


def describe_batch(clickhouse: ClickHouse, batch: list, format_name: str) -> dict:
    """The columns (`name Type`) of every file of the batch that has a readable schema, by index."""
    queries = []
    for index, path in enumerate(batch):
        queries.append(f"SELECT 'file {index}' FORMAT TSVRaw")
        queries.append(f"DESCRIBE file({quote_string(str(path))}, {quote_string(format_name)}) FORMAT TSV")
    try:
        output = clickhouse.query(";\n".join(queries), ignore_error=True)
    except subprocess.CalledProcessError as e:
        # An error of a query is ignored, so the process itself has died: find the file.
        if len(batch) == 1:
            print(f"WARNING: clickhouse local exited with {e.returncode} on DESCRIBE of {batch[0]}: this is a bug of the reader")
            return {}
        middle = len(batch) // 2
        first = describe_batch(clickhouse, batch[:middle], format_name)
        second = describe_batch(clickhouse, batch[middle:], format_name)
        return first | {index + middle: columns for index, columns in second.items()}
    current = None
    columns = {}
    # Not `splitlines`: TSV escapes only the line feed, other line breaks can be in a name.
    for line in output.split("\n"):
        if not line:
            continue
        if line.startswith("file "):
            current = int(line.split()[1])
            columns[current] = []
            continue
        fields = line.split("\t")
        if current is None or len(fields) < 2:
            raise RuntimeError(f"Unexpected output of DESCRIBE: {line!r}")
        # A type can be printed on several lines (`Tuple(\n    a String)`): its whitespace is collapsed.
        columns[current].append(f"{quote_identifier(unescape_tsv(fields[0]))} {' '.join(unescape_tsv(fields[1]).split())}")
    return {index: described for index, described in columns.items() if described}


def describe_structures(clickhouse: ClickHouse, files: list, format_name: str) -> dict:
    """The structure line `name Type, ...` of every file, by `DESCRIBE file(...)`."""
    structures = {}
    for start in range(0, len(files), DESCRIBE_BATCH):
        batch = files[start : start + DESCRIBE_BATCH]
        columns = describe_batch(clickhouse, batch, format_name)
        for index, path in enumerate(batch):
            structures[path] = ", ".join(columns[index]) if index in columns else UNREADABLE_SCHEMA_STRUCTURE
    return structures


# ---------------------------------------------------------------------------
# Adapters: files of a source to inputs of a target
# ---------------------------------------------------------------------------


def deflate_container(data: bytes) -> int:
    """`DB::Deflate::Format` of the stream: 0 raw, 1 zlib, 2 gzip."""
    if data[:2] == b"\x1f\x8b":
        return 2
    if len(data) >= 2 and data[0] & 0x0F == 8 and (data[0] << 8 | data[1]) % 31 == 0:
        return 1
    return 0


def deflate_inputs(stream: bytes, container=None) -> list:
    """`Parameters` of `deflate_decompress_fuzzer` (format, input chunk, output chunk, flush), then the stream."""
    container = deflate_container(stream) if container is None else container
    # Chunk code 0 is 1 byte, 71 is 128 KiB (`chunkSize`).
    return [bytes([container, chunk, chunk, flush]) + stream for chunk in (0, 71) for flush in (0, 1)]


def lzma_inputs(stream: bytes, container=None) -> list:
    """`lzma_decompress_fuzzer`: kind (0, 1 `.xz`, 2 `.lzma`), input piece, output piece, options, then the stream."""
    if container is None:
        container = "xz" if stream[:6] == b"\xfd7zXZ\x00" else "lzma"
    kinds = (0, 1) if container == "xz" else (2,)
    return [bytes([kind, piece, piece, 0]) + stream for kind in kinds for piece in (0, 7)]


def bzip2_inputs(stream: bytes) -> list:
    """`bzip2_decompress_fuzzer`: input piece, output piece (0 is everything at once), then the stream."""
    return [bytes([piece, piece]) + stream for piece in (0, 7)]


def varuint(value: int) -> bytes:
    """`writeVarUInt`: LEB128."""
    out = bytearray()
    while True:
        byte, value = value & 0x7F, value >> 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def avro_long(data: bytes, pos: int) -> tuple:
    """A zigzag varint of Avro at `pos`, and the position after it."""
    result, shift = 0, 0
    while True:
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return (result >> 1) ^ -(result & 1), pos


def avro_blocks(data: bytes):
    """The data blocks of an Avro object container file, decompressed and concatenated, or None."""
    try:
        if data[:4] != b"Obj\x01":
            return None
        pos, header = 4, {}
        while True:
            count, pos = avro_long(data, pos)
            if count == 0:
                break
            if count < 0:
                count = -count
                _, pos = avro_long(data, pos)
            for _ in range(count):
                size, pos = avro_long(data, pos)
                key = data[pos : pos + size]
                size, pos = avro_long(data, pos + size)
                header[key] = data[pos : pos + size]
                pos += size
        pos += 16
        codec = header.get(b"avro.codec", b"null")
        blocks = []
        while pos < len(data):
            _, pos = avro_long(data, pos)
            size, pos = avro_long(data, pos)
            block = data[pos : pos + size]
            pos += size + 16
            if codec == b"null":
                blocks.append(block)
            elif codec == b"deflate":
                blocks.append(zlib.decompress(block, -15))
            else:
                return None
        return b"".join(blocks)
    except (IndexError, zlib.error):
        return None


@functools.lru_cache(maxsize=None)
def iceberg_current_snapshot(directory: Path):
    """The newest metadata.json of an Iceberg metadata directory and its current snapshot, or None.
    The newest has the highest number in front of the name: `v12.metadata.json`, `00012-<uuid>.metadata.json`."""
    versions = []
    for path in directory.glob("*.metadata.json"):
        version = re.match(r"v?(\d+)", path.name)
        if version and not path.name.endswith(".gz.metadata.json"):
            versions.append((int(version.group(1)), path))
    if not versions:
        return None
    metadata = max(versions)[1].read_bytes()
    try:
        document = json.loads(metadata)
    except ValueError:
        return None
    current = document.get("current-snapshot-id")
    snapshot = next((s for s in document.get("snapshots") or [] if s.get("snapshot-id") == current), None)
    return None if snapshot is None else (metadata, snapshot)


def iceberg_manifest_input(path: Path, manifest: bytes, max_input: int):
    """`iceberg_manifest_fuzzer`: the metadata.json, manifest list and manifest of the current snapshot, or None
    for a manifest list and for a manifest that the current snapshot does not name."""
    current = iceberg_current_snapshot(path.parent)
    if b'"manifest_path"' in manifest or current is None:
        return None
    metadata, snapshot = current
    name = path.name.encode()
    if "manifest-list" in snapshot:
        list_path = path.parent / Path(snapshot["manifest-list"]).name
        manifest_list = list_path.read_bytes() if list_path.is_file() else b""
        if name not in (avro_blocks(manifest_list) or b""):
            return None
    elif any(entry == path.name or entry.endswith("/" + path.name) for entry in snapshot.get("manifests") or []):
        manifest_list = b""
    else:
        return None
    result = varuint(len(metadata)) + metadata + varuint(len(manifest_list)) + manifest_list + varuint(len(name)) + name + manifest
    return result if len(result) <= max_input else None


def apply_file_rule(rule: dict, files: list, seeds: Seeds, clickhouse) -> None:
    adapter = rule["adapter"]
    target = rule["target"]
    if adapter in ("format", "format_pinned"):
        if clickhouse is None:
            raise RuntimeError(f"--clickhouse is required for the {adapter} adapter")
        structures = describe_structures(clickhouse, files, rule["format"])
    for path in files:
        data = path.read_bytes()
        if adapter == "raw":
            seeds.add(target, data, path)
        elif adapter == "format":
            seeds.add(target, f"{rule['format']}\n{structures[path]}\n".encode(errors="surrogateescape") + data, path)
        elif adapter == "format_pinned":
            seeds.add(target, f"{structures[path]}\n".encode(errors="surrogateescape") + data, path)
        elif adapter == "strip_format":
            # An input of the generic `format_fuzzer` for this format, without its format line.
            first_line, _, rest = data.partition(b"\n")
            if first_line == rule["format"].encode():
                seeds.add(target, rest, path)
        elif adapter == "deflate":
            for item in deflate_inputs(data):
                seeds.add(target, item, path)
        elif adapter == "lzma":
            for item in lzma_inputs(data, rule.get("container")):
                seeds.add(target, item, path)
        elif adapter == "bzip2":
            for item in bzip2_inputs(data):
                seeds.add(target, item, path)
        elif adapter == "iceberg_manifest":
            item = iceberg_manifest_input(path, data, rule["max_input"])
            if item is not None:
                seeds.add(target, item, path)
        else:
            raise RuntimeError(f"Unknown adapter {adapter}")


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------


def sample_payloads() -> list:
    """Deterministic data of different compressibility."""
    rng = random.Random(42)
    text = b"".join(b"%d,the quick brown fox,%d\n" % (i, i * i) for i in range(2000))
    return [
        b"",
        b"a",
        b"\x00" * 70000,
        text,
        bytes(rng.getrandbits(8) for _ in range(5000)),
        bytes(rng.choice(b"ACGT") for _ in range(40000)),
        struct.pack("<2000I", *range(0, 6000, 3)),
    ]


def generate_deflate(seeds: Seeds, target: str) -> None:
    strategies = (zlib.Z_DEFAULT_STRATEGY, zlib.Z_FILTERED, zlib.Z_HUFFMAN_ONLY, zlib.Z_RLE, zlib.Z_FIXED)
    for payload in sample_payloads():
        for level in (0, 1, 6, 9):
            for strategy in strategies:
                for container, wbits in ((0, -15), (0, -9), (1, 15), (1, 10), (2, 31)):
                    compressor = zlib.compressobj(level, zlib.DEFLATED, wbits, 9, strategy)
                    # A full flush in the middle gives a stream of several blocks.
                    middle = len(payload) // 2
                    stream = (
                        compressor.compress(payload[:middle])
                        + compressor.flush(zlib.Z_FULL_FLUSH)
                        + compressor.compress(payload[middle:])
                        + compressor.flush()
                    )
                    for item in deflate_inputs(stream, container):
                        seeds.add(target, item)


def generate_bzip2(seeds: Seeds, target: str) -> None:
    payloads = sample_payloads()
    for payload in payloads:
        # The level is the size of a block: the largest payload takes several blocks at the level 1.
        for level in (1, 9):
            for item in bzip2_inputs(bz2.compress(payload * 3, level)):
                seeds.add(target, item)
    # Several streams one after another are read as one.
    for item in bzip2_inputs(b"".join(bz2.compress(payload, 1) for payload in payloads)):
        seeds.add(target, item)


# The first filters of the raw filter chain of `lzma_decompress_fuzzer`, in its order.
LZMA_FIRST_FILTERS = ("DELTA", "X86", "POWERPC", "IA64", "ARM", "ARMTHUMB", "SPARC", "ARM64", "RISCV")


def generate_lzma(seeds: Seeds, target: str) -> None:
    payloads = sample_payloads()
    for payload in payloads:
        for check in (lzma.CHECK_NONE, lzma.CHECK_CRC32, lzma.CHECK_CRC64, lzma.CHECK_SHA256):
            for preset in (0, 6 | lzma.PRESET_EXTREME):
                stream = lzma.compress(payload, format=lzma.FORMAT_XZ, check=check, preset=preset)
                for item in lzma_inputs(stream, "xz"):
                    seeds.add(target, item)
        stream = lzma.compress(payload, format=lzma.FORMAT_ALONE)
        for item in lzma_inputs(stream, "lzma"):
            seeds.add(target, item)
        # `.xz` with a filter in front of LZMA2.
        for name in LZMA_FIRST_FILTERS:
            filter_id = getattr(lzma, f"FILTER_{name}", None)
            if filter_id is None:
                continue
            first = {"id": filter_id, "dist": 4} if name == "DELTA" else {"id": filter_id}
            stream = lzma.compress(payload, format=lzma.FORMAT_XZ, filters=[first, {"id": lzma.FILTER_LZMA2}])
            for item in lzma_inputs(stream, "xz"):
                seeds.add(target, item)

    # Raw streams (`kind % 4 == 3`): the kind and the options byte describe the filter chain.
    for payload in payloads[1:5]:
        for lzma1 in (False, True):
            for dict_index in (0, 4):
                for lc, lp, pb in ((3, 0, 2), (0, 1, 0), (1, 1, 3)):
                    kind = 3 | (4 if lzma1 else 0) | (dict_index << 3) | (lc << 6)
                    for first_index in (None, 0, 1, 4):
                        options = lp | (pb << 1)
                        filters = []
                        if first_index is not None:
                            name = LZMA_FIRST_FILTERS[first_index]
                            filter_id = getattr(lzma, f"FILTER_{name}", None)
                            if filter_id is None:
                                continue
                            options |= 0x80 | first_index
                            filters.append({"id": filter_id, "dist": 1} if name == "DELTA" else {"id": filter_id})
                        filters.append(
                            {
                                "id": lzma.FILTER_LZMA1 if lzma1 else lzma.FILTER_LZMA2,
                                "dict_size": 1 << (12 + dict_index),
                                "lc": lc,
                                "lp": lp,
                                "pb": pb,
                            }
                        )
                        try:
                            stream = lzma.compress(payload, format=lzma.FORMAT_RAW, filters=filters)
                        except lzma.LZMAError:
                            # LZMA2 refuses lc + lp > 4: not a valid chain for the encoder.
                            continue
                        for piece in (0, 7):
                            seeds.add(target, bytes([kind, piece, piece, options]) + stream)


# Columns of the codec table: (target, column type, codec, header of the fuzzer input).
# The header is the `AuxiliaryRandomData` of the fuzzer, without `decompressed_size`, which
# is added per block: `B7x` is a `UInt8` field padded to the alignment of `size_t`.
CODEC_COLUMNS = [
    ("sz3_decompress_fuzzer", "Float32", "SZ3", struct.pack("<B7x", 0)),
    ("sz3_decompress_fuzzer", "Float64", "SZ3", struct.pack("<B7x", 1)),
    ("wallaby_decompress_fuzzer", "Float32", "Wallaby", struct.pack("<B7x", 0)),
    ("wallaby_decompress_fuzzer", "Float64", "Wallaby", struct.pack("<B7x", 1)),
    ("alp_decompress_fuzzer", "Float32", "ALP", struct.pack("<B7x", 4)),
    ("alp_decompress_fuzzer", "Float64", "ALP", struct.pack("<B7x", 8)),
    ("gorilla_decompress_fuzzer", "Float32", "Gorilla", b""),
    ("gorilla_decompress_fuzzer", "Float64", "Gorilla", b""),
    ("fpc_decompress_fuzzer", "Float32", "FPC", b""),
    ("fpc_decompress_fuzzer", "Float64", "FPC", b""),
    *[("gcd_decompress_fuzzer", t, "GCD", struct.pack("<B7x", w)) for t, w in (("UInt8", 1), ("UInt16", 2), ("Int32", 4), ("Int64", 8))],
    *[("delta_decompress_fuzzer", t, "Delta", struct.pack("<B7x", w)) for t, w in (("UInt8", 1), ("UInt16", 2), ("Int32", 4), ("Int64", 8))],
    *[("double_delta_decompress_fuzzer", t, "DoubleDelta", struct.pack("<B7x", w)) for t, w in (("UInt8", 1), ("UInt16", 2), ("Int32", 4), ("Int64", 8))],
    *[("t64_decompress_fuzzer", t, "T64", b"") for t in ("UInt8", "Int16", "UInt32", "Int64")],
    ("lz4_decompress_fuzzer", "String", "LZ4", struct.pack("<Q", 0)),
    ("multiple_decompress_fuzzer", "UInt32", "Delta, LZ4", b""),
    ("multiple_decompress_fuzzer", "Int64", "DoubleDelta, ZSTD", b""),
    ("multiple_decompress_fuzzer", "UInt64", "GCD, T64, LZ4", b""),
    ("multiple_decompress_fuzzer", "Float64", "Gorilla, ZSTD(3)", b""),
]

# Data of different shapes; `{x}` is `number`. Every expression is inserted as its own part.
CODEC_INT_PATTERNS = ["{x}", "{x} * 3 + 7", "intHash64({x})", "{x} % 17", "42", "toInt64({x}) - 10000", "bitShiftLeft({x}, 8)"]
CODEC_FLOAT_PATTERNS = [
    "sin({x} / 10) * 1000",
    "{x} / 7",
    "intHash64({x}) / 1e10",
    "1.5",
    "if({x} % 100 = 0, nan, {x} / 3)",
    "if({x} % 50 = 0, inf, -{x})",
    "exp({x} % 30)",
]
CODEC_STRING_PATTERNS = ["toString({x})", "repeat('ab', {x} % 20)", "hex(intHash64({x}))"]
CODEC_ROWS = 10000
# Small blocks give more inputs per column, and keep the decompressed size below the 64 KiB
# that the fuzzers take it modulo. A table per block size.
CODEC_BLOCK_SIZES = (1024, 8192)
# For `compressed_buffer_fuzzer`: the first blocks of a column file, a whole compressed stream.
COMPRESSED_BUFFER_BLOCKS = 3


def compressed_blocks(data: bytes) -> list:
    """(method byte, decompressed size, block) of every block of a compressed file."""
    blocks = []
    offset = 0
    while offset < len(data):
        # 16 bytes of checksum, then the method byte and the compressed and decompressed sizes.
        method, compressed_size, decompressed_size = struct.unpack_from("<BII", data, offset + 16)
        end = offset + 16 + compressed_size
        if compressed_size < 9 or end > len(data):
            raise RuntimeError(f"Invalid compressed block at offset {offset}")
        blocks.append((method, decompressed_size, data[offset:end]))
        offset = end
    return blocks


def generate_codecs(seeds: Seeds, clickhouse, cache: Path) -> None:
    if clickhouse is None:
        raise RuntimeError("--clickhouse is required for the codecs generator")
    with tempfile.TemporaryDirectory(dir=cache) as path:
        columns = [(column, block_size) for column in CODEC_COLUMNS for block_size in CODEC_BLOCK_SIZES]
        for index, ((target, type_name, codec, header), block_size) in enumerate(columns):
            if type_name.startswith("Float"):
                patterns = CODEC_FLOAT_PATTERNS
            elif type_name == "String":
                patterns = CODEC_STRING_PATTERNS
            else:
                patterns = CODEC_INT_PATTERNS
            table = f"t{index}"
            queries = [
                "SET allow_experimental_codecs = 1, allow_suspicious_codecs = 1, enable_sz3_codec = 1, enable_wallaby_codec = 1",
                f"CREATE TABLE {table} (c {type_name} CODEC({codec})) ENGINE = MergeTree ORDER BY tuple() "
                # A wide part with a full column file, not a sparse one.
                f"SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1, "
                f"max_compress_block_size = {block_size}, min_compress_block_size = {block_size // 4}",
            ]
            # One part per pattern: a merge would mix the shapes of the data in one block.
            queries.append(f"SYSTEM STOP MERGES {table}")
            for pattern in patterns:
                expression = pattern.replace("{x}", "number")
                queries.append(
                    f"INSERT INTO {table} SELECT CAST({expression} AS {type_name}) FROM numbers({CODEC_ROWS})"
                    if type_name != "String"
                    else f"INSERT INTO {table} SELECT {expression} FROM numbers({CODEC_ROWS})"
                )
            queries.append(f"SELECT path FROM system.parts WHERE table = '{table}' AND active FORMAT TSVRaw")
            parts = clickhouse.query(";\n".join(queries), path=path).split()
            if len(parts) != len(patterns):
                raise RuntimeError(f"Expected {len(patterns)} parts of {table}, got {parts}")
            for part in parts:
                data = (Path(path) / part / "c.bin").read_bytes()
                blocks = compressed_blocks(data)
                if not blocks or len({method for method, _, _ in blocks}) != 1:
                    raise RuntimeError(f"Blocks of different codecs in {part}c.bin of CODEC({codec})")
                for _, decompressed_size, block in blocks:
                    # The codec payload follows the checksum and the header of 9 bytes.
                    seeds.add(target, header + struct.pack("<Q", decompressed_size) + block[25:])
                seeds.add("compressed_buffer_fuzzer", b"".join(block for _, _, block in blocks[:COMPRESSED_BUFFER_BLOCKS]))


# Vortex files: (structure, query, settings of the writer...). Vortex chooses its encodings from the data, so the
# shapes of the data matter as much as the types. The structure has the column names of the file: with other names
# the reader returns default values and decodes nothing.
VORTEX_TABLES = [
    ("i8 Int8, i16 Int16, i32 Int32, i64 Int64",
     "SELECT toInt8(number % 100 - 50), toInt16(number * 7 - 300), toInt32(cityHash64(number) % 65536 - 32768), toInt64(number * number) FROM numbers(200)"),
    ("u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64",
     "SELECT toUInt8(number % 256), toUInt16(number * 13 % 65536), toUInt32(cityHash64(number) % 4294967296), cityHash64(number) FROM numbers(200)"),
    ("f32 Float32, f64 Float64", "SELECT toFloat32(number / 10), if(number % 17 = 0, nan, number * 1.25) FROM numbers(200)"),
    ("f Float64", "SELECT arrayJoin([0., -0., inf, -inf, nan, 1e308, -1e-308, 3.14159])"),
    ("d32 Decimal32(2), d64 Decimal64(4), d128 Decimal128(10), d256 Decimal256(20)",
     "SELECT toDecimal32(number / 7, 2), toDecimal64(number / 3, 4), toDecimal128(number / 11, 10), toDecimal256(number / 13, 20) FROM numbers(100)"),
    ("b Bool", "SELECT number % 3 = 0 FROM numbers(100)"),
    ("ip4 IPv4", "SELECT toIPv4(number * 16777259) FROM numbers(50)"),
    ("e Enum8('a' = 1, 'b' = 2)", "SELECT CAST(number % 2 + 1 AS Enum8('a' = 1, 'b' = 2)) FROM numbers(50)"),
    ("s String", "SELECT repeat('x', number % 20) || toString(number) FROM numbers(200)"),
    ("s String", "SELECT repeat('y', number % 7) || toString(number) FROM numbers(200)", "output_format_vortex_string_as_string = 0"),
    ("s String", "SELECT ['alpha', 'beta', 'gamma', 'delta'][number % 4 + 1] FROM numbers(1000)"),
    ("fs FixedString(4)", "SELECT toFixedString(toString(number % 10000), 4) FROM numbers(100)"),
    ("lc LowCardinality(String)", "SELECT toLowCardinality(['x', 'y', 'z'][number % 3 + 1]) FROM numbers(300)"),
    ("lc LowCardinality(Nullable(String))",
     "SELECT toLowCardinality(if(number % 4 = 0, NULL, ['x', 'y'][number % 2 + 1])) FROM numbers(300)"),
    ("n Nullable(Int32), ns Nullable(String)",
     "SELECT if(number % 3 = 0, NULL, toInt32(number)), if(number % 5 = 0, NULL, toString(number)) FROM numbers(200)"),
    ("n Nullable(Int64)", "SELECT CAST(NULL AS Nullable(Int64)) FROM numbers(50)"),
    ("n Nullable(Nothing)", "SELECT NULL FROM numbers(50)"),
    ("d Date, d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'), dt64_6 DateTime64(6, 'UTC')",
     "SELECT toDate('2020-01-01') + number, toDate32('1900-01-01') + number * 100, toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600, "
     "toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC') + number, toDateTime64('1960-01-01 00:00:00.123456', 6, 'UTC') + number FROM numbers(100)"),
    ("t Time64(3)", "SELECT toTime64(number * 600, 3) FROM numbers(100)"),
    ("a Array(Int32), sa Array(String), an Array(Nullable(Int64)), aa Array(Array(UInt8))",
     "SELECT CAST(range(number % 5) AS Array(Int32)), arrayMap(x -> toString(x), range(number % 3)), "
     "arrayMap(x -> if(x % 2 = 0, NULL, toInt64(x)), range(number % 4)), [CAST(range(number % 3) AS Array(UInt8)), []] FROM numbers(100)"),
    ("t Tuple(a Int32, b String)", "SELECT CAST((number, toString(number)) AS Tuple(a Int32, b String)) FROM numbers(100)"),
    ("m Map(String, Int64)", "SELECT map('k' || toString(number % 3), toInt64(number), 'z', -toInt64(number)) FROM numbers(100)"),
    ("m Map(String, Array(Int32))",
     "SELECT CAST(map('k' || toString(number % 3), range(number % 4)) AS Map(String, Array(Int32))) FROM numbers(50)"),
    ("x Array(Tuple(a Nullable(String), b Array(Int32)))",
     "SELECT CAST([(if(number % 2 = 0, NULL, toString(number)), range(number % 3))] AS Array(Tuple(a Nullable(String), b Array(Int32)))) FROM numbers(50)"),
    ("x Int64", "SELECT toInt64(number) FROM numbers(5000)"),
    ("x Int64, s String", "SELECT 7, 'const' FROM numbers(5000)"),
    ("x Int32", "SELECT toInt32(intDiv(number, 100)) FROM numbers(5000)"),
    ("x UInt64", "SELECT cityHash64(number) % 1000 FROM numbers(5000)"),
    ("x Nullable(Int64)", "SELECT if(number % 100 = 0, toInt64(number), NULL) FROM numbers(5000)"),
    ("x Float64", "SELECT round(number * 0.01, 2) FROM numbers(5000)"),
    ("x Int32", "SELECT toInt32(number) FROM numbers(0)"),
    ("x UInt64, s String", "SELECT 42, 'hello'"),
    ("c0 Int32, c1 String, c2 Float64, c3 Nullable(Int64), c4 Array(Int32), c5 Date",
     "SELECT toInt32(number), toString(number % 37), number / 3, if(number % 2 = 0, NULL, toInt64(number)), "
     "CAST(range(number % 4) AS Array(Int32)), toDate('2024-01-01') + number % 30 FROM numbers(500)"),
]


def generate_vortex(seeds: Seeds, target: str, clickhouse, cache: Path) -> None:
    if clickhouse is None:
        raise RuntimeError("--clickhouse is required for the vortex generator")
    with tempfile.TemporaryDirectory(dir=cache) as path:
        for index, (structure, query, *settings) in enumerate(VORTEX_TABLES):
            file = Path(path) / f"{index}.vortex"
            queries = [f"SET {setting}" for setting in settings]
            queries.append(f"INSERT INTO FUNCTION file({quote_string(str(file))}, 'Vortex', {quote_string(structure)}) {query}")
            clickhouse.query(";\n".join(queries))
            seeds.add(target, f"{structure}\n".encode() + file.read_bytes())


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------


def write_zip(path: Path, inputs: dict, provenance: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        entries = sorted(inputs.items()) + [("SOURCE.txt", provenance.encode())]
        for name, data in entries:
            info = zipfile.ZipInfo(name, date_time=ZIP_DATE_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            zf.writestr(info, data)
    path.write_bytes(buffer.getvalue())


def build_source(source: dict, cache: Path, clickhouse, repository: Path) -> tuple:
    """The seeds of a source, its provenance lines, and the lines of the license and notice files per target."""
    seeds = Seeds()
    provenance = [f"source: {source['name']}", f"license: {source['license']}"]
    kind = source["type"]
    if kind == "repository":
        root = repository
        revision = run(["git", "-C", str(root), "rev-parse", "HEAD"], stdout=subprocess.PIPE).stdout.decode().strip()
        provenance += ["url: https://github.com/ClickHouse/ClickHouse", f"revision: {revision}"]
    elif kind == "git":
        root = fetch_git(source, cache)
        provenance += [f"url: {source['url']}", f"revision: {source['revision']}"]
    elif kind == "zip":
        root, sha256 = fetch_zip(source, cache)
        provenance += [f"url: {source['url']}", f"sha256: {sha256}"]
    elif kind == "generated":
        root = None
        provenance.append(f"generator: {source['generator']} in tests/fuzz/seeds/make_seeds.py")
    else:
        raise RuntimeError(f"Unknown source type {kind}")
    if source.get("exclude"):
        provenance.append(f"exclude: {json.dumps(source['exclude'])}")

    if kind == "generated":
        generator = source["generator"]
        if generator == "deflate":
            generate_deflate(seeds, source["rules"][0]["target"])
        elif generator == "lzma":
            generate_lzma(seeds, source["rules"][0]["target"])
        elif generator == "bzip2":
            generate_bzip2(seeds, source["rules"][0]["target"])
        elif generator == "codecs":
            generate_codecs(seeds, clickhouse, cache)
        elif generator == "vortex":
            generate_vortex(seeds, source["rules"][0]["target"], clickhouse, cache)
        else:
            raise RuntimeError(f"Unknown generator {generator}")
    else:
        for rule in source["rules"]:
            files = rule_files(root, rule, source.get("exclude", []))
            if not files:
                raise RuntimeError(f"No files match {rule['glob']} in {source['name']}")
            apply_file_rule(rule, files, seeds, clickhouse)
            provenance.append(f"rule: {json.dumps(rule, sort_keys=True)} ({len(files)} files)")

    if clickhouse is not None:
        provenance.append(f"clickhouse: {clickhouse.version}")

    notices = {}
    for target, origins in seeds.origins.items():
        lines = []
        for path in notice_files(root, origins):
            lines.append(f"notice: {path.relative_to(root)}")
            lines += [f"    {line}".rstrip() for line in path.read_text().rstrip().splitlines()]
        notices[target] = lines
    return seeds, provenance, notices


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", required=True, help="output directory, <out>/<target>/<source>-<date>.zip")
    parser.add_argument("--cache", required=True, help="directory for the downloaded sources")
    parser.add_argument("--clickhouse", help="a ClickHouse binary, for the format and codec seeds")
    parser.add_argument("--source", action="append", help="build only this source (repeatable)")
    parser.add_argument("--repository", default=str(REPO_ROOT), help="checkout for the `repository` source")
    parser.add_argument("--date", default=datetime.date.today().isoformat(), help="date in the zip names, YYYY-MM-DD")
    args = parser.parse_args()

    sources = json.loads(SOURCES_FILE.read_text())["sources"]
    known = {source["name"] for source in sources}
    for name in args.source or []:
        if name not in known:
            sys.exit(f"Unknown source {name}, known: {', '.join(sorted(known))}")
    if args.source:
        sources = [source for source in sources if source["name"] in args.source]

    cache = Path(args.cache).resolve()
    cache.mkdir(parents=True, exist_ok=True)
    out = Path(args.out)
    clickhouse = ClickHouse(args.clickhouse) if args.clickhouse else None

    for source in sources:
        seeds, provenance, notices = build_source(source, cache, clickhouse, Path(args.repository).resolve())
        for target, inputs in sorted(seeds.by_target.items()):
            path = out / target / f"{source['name']}-{args.date}.zip"
            lines = provenance + [f"target: {target}", f"inputs: {len(inputs)}", f"date: {args.date}"] + notices.get(target, [])
            write_zip(path, inputs, "\n".join(lines) + "\n")
            print(f"{path}: {len(inputs)} inputs")


if __name__ == "__main__":
    main()
