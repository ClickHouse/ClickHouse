"""Parse upstream Prometheus ``promqltest`` files into eval scenarios.

The loader does not talk to ClickHouse. The integration test applies each
scenario with ``prometheusQuery`` / ``prometheusQueryRange``.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sys
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional, Union


SNAPSHOT_DIR = Path(__file__).resolve().parent / "promqltest"
TESTDATA_DIR = SNAPSHOT_DIR / "testdata"
TABLE_NAME = "promqltest_scenario"

FLOAT_FRACTION = 0.00001
FLOAT_MARGIN = 0.0001

_DURATION_TOKEN = re.compile(r"([0-9]*\.?[0-9]+)(ms|s|m|h|d|w|y)")
_UNITS_NS = {
    "ms": 1_000_000,
    "s": 1_000_000_000,
    "m": 60 * 1_000_000_000,
    "h": 3600 * 1_000_000_000,
    "d": 86400 * 1_000_000_000,
    "w": 604800 * 1_000_000_000,
    "y": 365 * 86400 * 1_000_000_000,
}
NS_PER_SECOND = 1_000_000_000
_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')
_MATCHER_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|!=|=)\s*"((?:[^"\\]|\\.)*)"')
_METRIC_NAME_RE = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
_NUMBER_RE = r"[+-]?(?:Inf|inf|NaN|nan|[0-9]*\.?[0-9]+(?:e[+-]?[0-9]+)?)"
_EXPAND_RE = re.compile(
    rf"^({_NUMBER_RE})([+-])({_NUMBER_RE})x([0-9]+)$",
    re.IGNORECASE,
)
_REPEAT_RE = re.compile(rf"^({_NUMBER_RE})x([0-9]+)$", re.IGNORECASE)
_OMITTED_REPEAT_RE = re.compile(r"^_x([0-9]+)$")
_DURATION_VALUE_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d+)?)(?:ms|s|m|h|d|w|y)")
_COMMAND_START = re.compile(
    r"^(load(?:_with_nhcb)?|clear|eval(?:_(?:fail|warn|info|ordered))?)\b", re.IGNORECASE
)


class PromqltestParseError(ValueError):
    pass


@dataclass(frozen=True)
class EvalError:
    message: str
    is_query_error: bool = True


@dataclass
class HistogramSample:
    schema: int = 0
    zero_threshold: float = 0.0
    zero_count: float = 0.0
    count: float = 0.0
    sum: float = 0.0
    positive: list[tuple[int, float]] = field(default_factory=list)
    negative: list[tuple[int, float]] = field(default_factory=list)
    custom_values: list[float] = field(default_factory=list)
    counter_reset_hint: str = "unknown"
    counter_reset_hint_set: bool = False


@dataclass
class Sample:
    offset_index: int
    value: Optional[float]
    missing: bool = False
    stale: bool = False
    native_histogram: bool = False
    histogram: Optional[HistogramSample] = None
    raw: str = ""


@dataclass
class SeriesSpec:
    metric: str
    labels: dict[str, str]
    samples: list[Sample]
    native_histogram: bool = False
    start_timestamp: bool = False

    def label_map(self) -> dict[str, str]:
        out = dict(self.labels)
        if self.metric and "__name__" not in out:
            out["__name__"] = self.metric
        return out


@dataclass
class EvalCase:
    eval_id: str
    file_name: str
    line: int
    kind: str
    expr: str
    time_s: float
    start_s: float = 0.0
    end_s: float = 0.0
    step_s: float = 0.0
    expect_fail: bool = False
    expect_fail_diagnostic: bool = False
    expect_ordered: bool = False
    expect_string: Optional[str] = None
    expect_range_vector: bool = False
    annotation_asserts: list[str] = field(default_factory=list)
    expected_series: list[SeriesSpec] = field(default_factory=list)
    expected_scalar: Optional[float] = None
    has_scalar: bool = False
    native_histogram: bool = False
    load_with_nhcb: bool = False
    native_hist_series: list[tuple[dict[str, str], str, tuple[float, ...]]] = field(default_factory=list)
    start_ts_metric_names: set[str] = field(default_factory=set)
    unparsed_expected: bool = False
    stale_markers: bool = False

    def required_native_histogram_kinds(self) -> frozenset[str]:
        kinds: set[str] = set()
        if self.native_hist_series:
            eval_start = self.start_s if self.kind == "range" else self.time_s
            eval_end = self.end_s if self.kind == "range" else self.time_s
            try:
                windows = _parse_selector_windows(self.expr)
            except PromqltestParseError:
                windows = []
            for (
                matchers,
                range_s,
                offset_s,
                subq_extra_s,
                unbounded,
            ) in windows:
                for labels, kind, timestamps_s in self.native_hist_series:
                    if not selector_matches(matchers, labels):
                        continue
                    if unbounded or -math.inf in timestamps_s:
                        kinds.add(kind)
                        continue
                    hi = eval_end - offset_s
                    if range_s is not None:
                        lo = eval_start - offset_s - range_s - subq_extra_s
                        in_scope = (
                            any(lo <= ts <= hi for ts in timestamps_s)
                            if subq_extra_s > 0.0
                            else any(lo < ts <= hi for ts in timestamps_s)
                        )
                    else:
                        lo = eval_start - offset_s - 300.0 - subq_extra_s
                        in_scope = any(lo <= ts <= hi for ts in timestamps_s)
                    if in_scope:
                        kinds.add(kind)
        for spec in self.expected_series:
            for sample in spec.samples:
                if not sample.missing and sample.histogram is not None:
                    kinds.add("cbh" if sample.histogram.schema == -53 else "exp")
        return frozenset(kinds)

    def exclusion_reason(self) -> Optional[str]:
        if self.stale_markers:
            return "stale_marker"
        if self.expect_string is not None:
            return "string_literal"
        if self.expect_range_vector:
            return "range_vector_instant"
        if self.expect_fail_diagnostic:
            return "expect_fail_diagnostic"
        if self.annotation_asserts:
            return "annotation_assertion"
        query_names = set(_METRIC_NAME_RE.findall(self.expr))
        if query_names & self.start_ts_metric_names or self.unparsed_expected:
            return "start_timestamp"
        if any(
            _histogram_http_json_unverifiable(sample.histogram)
            for spec in self.expected_series
            for sample in spec.samples
            if not sample.missing and sample.histogram is not None
        ):
            return "unverifiable_http_histogram"
        return None

    def annotation_excluded(self) -> bool:
        return bool(self.annotation_asserts)


@dataclass
class LoadBlock:
    interval_ns: int
    series: list[SeriesSpec]
    with_nhcb: bool = False
    line: int = 0


@dataclass
class Scenario:
    file_name: str
    line: int
    commands: list[LoadBlock | EvalCase]
    native_hist_series: list[tuple[dict[str, str], str, tuple[float, ...]]] = field(default_factory=list)
    start_ts_metric_names: set[str] = field(default_factory=set)
    load_with_nhcb: bool = False

    @property
    def loads(self) -> list[LoadBlock]:
        return [c for c in self.commands if isinstance(c, LoadBlock)]

    @property
    def evals(self) -> list[EvalCase]:
        return [c for c in self.commands if isinstance(c, EvalCase)]


def load_snapshot_meta(snapshot_dir: Path = SNAPSHOT_DIR) -> dict[str, Any]:
    path = snapshot_dir / "snapshot.json"
    return json.loads(path.read_text())


def snapshot_test_files(snapshot_dir: Path = SNAPSHOT_DIR) -> list[Path]:
    meta = load_snapshot_meta(snapshot_dir)
    testdata = snapshot_dir / "testdata"
    return [testdata / name for name in meta["included_files"]]


def parse_duration_ns(text: str) -> int:
    """Parse a promqltest duration into whole nanoseconds.

    The decimal digits of the text are kept exact, so a load interval such as
    ``1ms`` or ``10s53ms`` multiplies into exact sample timestamps.
    """
    s = text.strip()
    if not s:
        raise PromqltestParseError("empty duration")
    if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", s):
        return int(Decimal(s) * NS_PER_SECOND)
    total = Decimal(0)
    pos = 0
    for m in _DURATION_TOKEN.finditer(s):
        if m.start() != pos:
            raise PromqltestParseError(f"invalid duration {text!r}")
        total += Decimal(m.group(1)) * _UNITS_NS[m.group(2)]
        pos = m.end()
    if pos != len(s):
        raise PromqltestParseError(f"invalid duration {text!r}")
    return int(total)


def parse_duration(text: str) -> float:
    return parse_duration_ns(text) / NS_PER_SECOND


_LABEL_ESCAPE_RE = re.compile(r"\\(x[0-9a-fA-F]{2}|[0-7]{3}|u[0-9a-fA-F]{4}|U[0-9a-fA-F]{8}|.?)")
_LABEL_ESCAPES = {
    "a": "\a", "b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "v": "\v", "\\": "\\", '"': '"'
}


def _unescape_label_escape(m: re.Match) -> bytes:
    esc = m.group(1)
    if esc in _LABEL_ESCAPES:
        return _LABEL_ESCAPES[esc].encode()
    if len(esc) < 3:
        raise PromqltestParseError(f"invalid escape sequence {m.group(0)!r}")
    code = int(esc, 8) if esc[0].isdigit() else int(esc[1:], 16)
    if esc[0] not in "uU":
        # \x and octal escapes are raw bytes, which together must form valid UTF-8.
        if code > 0xFF:
            raise PromqltestParseError(f"invalid escape sequence {m.group(0)!r}")
        return bytes([code])
    if code > 0x10FFFF or 0xD800 <= code < 0xE000:
        raise PromqltestParseError(f"invalid escape sequence {m.group(0)!r}")
    return chr(code).encode()


def _unescape_label(value: str) -> str:
    # Decode a double-quoted PromQL string in one pass, as Prometheus does (strutil.Unquote).
    out = bytearray()
    pos = 0
    for m in _LABEL_ESCAPE_RE.finditer(value):
        out += value[pos:m.start()].encode()
        out += _unescape_label_escape(m)
        pos = m.end()
    out += value[pos:].encode()
    try:
        return out.decode()
    except UnicodeDecodeError as e:
        raise PromqltestParseError(f"invalid UTF-8 in label {value!r}") from e


def _skip_quoted_braces(s: str, start: int) -> int:
    if start >= len(s) or s[start] != "{":
        raise PromqltestParseError(f"expected '{{' in {s!r}")
    depth = 0
    in_str = False
    escape = False
    for j in range(start, len(s)):
        c = s[j]
        if in_str:
            if escape:
                escape = False
            elif c == "\\":
                escape = True
            elif c == '"':
                in_str = False
            continue
        if c == '"':
            in_str = True
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return j + 1
    raise PromqltestParseError(f"unterminated labels in {s!r}")


def split_ident_and_values(line: str) -> tuple[str, str, bool]:
    s = line.strip()
    i = 0
    if i < len(s) and (s[i].isalpha() or s[i] in "_:"):
        while i < len(s) and (s[i].isalnum() or s[i] in "_:"):
            i += 1
    if i < len(s) and s[i] == "{":
        i = _skip_quoted_braces(s, i)
    start_ts = False
    if s.startswith("@st", i):
        start_ts = True
        i += 3
    if i < len(s) and not s[i].isspace():
        return s[:i], s[i:].strip(), start_ts
    return s[:i], s[i:].strip(), start_ts


def parse_metric_and_labels(ident: str) -> tuple[str, dict[str, str]]:
    ident = ident.strip()
    if ident.endswith("@st"):
        ident = ident[:-3]
    if not ident:
        return "", {}
    if ident.startswith("{"):
        return "", {k: _unescape_label(v) for k, v in _LABEL_RE.findall(ident)}
    brace = ident.find("{")
    if brace < 0:
        return ident, {}
    name = ident[:brace]
    labels = {k: _unescape_label(v) for k, v in _LABEL_RE.findall(ident[brace:])}
    return name, labels


def _strip_quoted_strings(expr: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(expr):
        char = expr[i]
        if char in "\"'`":
            out.append(" ")
            i += 1
            while i < len(expr) and expr[i] != char:
                i += 2 if expr[i] == "\\" else 1
            i += 1
        else:
            out.append(char)
            i += 1
    return "".join(out)


def _parse_selector_windows(
    expr: str,
) -> list[tuple[list[tuple[str, str, str]], Optional[float], float, float, bool]]:
    stripped = _strip_quoted_strings(expr)
    unbounded_expr = bool(re.search(r"@|\boffset\s+-", stripped, re.IGNORECASE))
    subq_extra_s = 0.0
    for subq in re.finditer(
        r"\[([^\[\]]*:[^\[\]]*)\](?:\s+offset\b\s+([+-]?)([^\s()\[\]{},]+))?",
        stripped,
        re.IGNORECASE,
    ):
        range_part = subq.group(1).split(":", 1)[0].strip()
        try:
            subq_extra_s += parse_duration(range_part)
        except PromqltestParseError:
            unbounded_expr = True
        if subq.group(3):
            if subq.group(2) == "-":
                unbounded_expr = True
            else:
                try:
                    subq_extra_s += parse_duration(subq.group(3))
                except PromqltestParseError:
                    unbounded_expr = True

    selectors: list[
        tuple[list[tuple[str, str, str]], Optional[float], float, float, bool]
    ] = []
    i = 0
    while i < len(expr):
        char = expr[i]
        if char in "\"'`":
            i += 1
            while i < len(expr) and expr[i] != char:
                i += 2 if expr[i] == "\\" else 1
            i += 1
            continue
        matchers: list[tuple[str, str, str]] = []
        name = _METRIC_NAME_RE.match(expr, i)
        if name and (i == 0 or not (expr[i - 1].isalnum() or expr[i - 1] in "_:")):
            i = name.end()
            if i < len(expr) and expr[i] == "(":
                continue
            matchers.append(("__name__", "=", name.group(0)))
        elif char != "{":
            i += 1
            continue
        if i < len(expr) and expr[i] == "{":
            end = _skip_quoted_braces(expr, i)
            matchers.extend(
                (label, op, _unescape_label(value))
                for label, op, value in _MATCHER_RE.findall(expr[i:end])
            )
            i = end
        if not matchers:
            continue
        range_s: Optional[float] = None
        offset_s = 0.0
        unbounded = unbounded_expr
        j = i
        while j < len(expr) and expr[j].isspace():
            j += 1
        if j < len(expr) and expr[j] == "[":
            close_b = expr.find("]", j + 1)
            if close_b < 0:
                unbounded = True
            else:
                inner = expr[j + 1 : close_b].strip()
                if ":" not in inner:
                    try:
                        range_s = parse_duration(inner)
                    except PromqltestParseError:
                        unbounded = True
                    i = close_b + 1
                    j = i
                    while j < len(expr) and expr[j].isspace():
                        j += 1
        off_m = re.match(
            r"offset\b\s+([+-]?)([^\s()\[\]{},]+)", expr[j:], re.IGNORECASE
        )
        if off_m:
            if off_m.group(1) == "-":
                unbounded = True
            else:
                try:
                    offset_s = parse_duration(off_m.group(2))
                except PromqltestParseError:
                    unbounded = True
            i = j + off_m.end()
        selectors.append((matchers, range_s, offset_s, subq_extra_s, unbounded))
    return selectors


def parse_selectors(expr: str) -> list[list[tuple[str, str, str]]]:
    """Split a query into vector selectors, each a list of (label, op, value) matchers."""
    return [matchers for matchers, *_ in _parse_selector_windows(expr)]


def selector_matches(matchers: list[tuple[str, str, str]], labels: dict[str, str]) -> bool:
    for label, op, value in matchers:
        if op in ("=~", "!~"):
            hit = re.fullmatch(value, labels.get(label, "")) is not None
        else:
            hit = labels.get(label, "") == value
        if hit != (op in ("=", "=~")):
            return False
    return True


def _parse_number(token: str) -> float:
    low = token.lower()
    if low in ("+inf", "inf"):
        return float("inf")
    if low == "-inf":
        return float("-inf")
    if low == "nan":
        return float("nan")
    return float(token)


def tokenize_samples(raw: str) -> list[str]:
    tokens: list[str] = []
    i = 0
    s = raw.strip()
    while i < len(s):
        if s[i].isspace():
            i += 1
            continue
        hist = s.find("{{", i)
        if hist >= i and not any(c.isspace() for c in s[i:hist]):
            j = hist
            while True:
                close = s.find("}}", j)
                if close < 0:
                    raise PromqltestParseError(f"unterminated histogram in {raw!r}")
                j = close + 2
                rest = s[j:]
                space = re.search(r"\s", rest)
                nxt = rest.find("{{")
                plus_hist = rest.startswith("+{{") or rest.startswith("-{{")
                if plus_hist or (nxt >= 0 and (space is None or nxt < space.start())):
                    j = j + (0 if plus_hist else nxt)
                    if plus_hist:
                        pass
                    continue
                x_m = re.match(r"x[0-9]+", rest)
                if x_m:
                    j += x_m.end()
                tokens.append(s[i:j])
                i = j
                break
            continue
        j = i
        while j < len(s) and not s[j].isspace():
            j += 1
        tokens.append(s[i:j])
        i = j
    return tokens


_HIST_ITEM_RE = re.compile(r"([a-zA-Z_]+)\s*:\s*(\[[^\]]*\]|[^\s\}]+)")
_EXP_BOUNDS_0_TO_8 = [
    [0.5 * (2.0 ** (k / (1 << s))) for k in range(1 << s)] for s in range(9)
]


def _parse_single_histogram(body: str) -> HistogramSample:
    hist = HistogramSample()
    pos_buckets: list[float] = []
    neg_buckets: list[float] = []
    pos_offset = 0
    neg_offset = 0
    pos = 0
    s = body.strip()
    while pos < len(s):
        if s[pos].isspace():
            pos += 1
            continue
        m = _HIST_ITEM_RE.match(s, pos)
        if not m:
            raise PromqltestParseError(f"invalid histogram item at {s[pos:]!r} in {body!r}")
        key, raw_val = m.group(1), m.group(2)
        pos = m.end()
        if key == "schema":
            hist.schema = int(raw_val)
        elif key == "sum":
            hist.sum = _parse_number(raw_val)
        elif key == "count":
            hist.count = _parse_number(raw_val)
        elif key == "z_bucket":
            hist.zero_count = _parse_number(raw_val)
        elif key == "z_bucket_w":
            hist.zero_threshold = _parse_number(raw_val)
        elif key == "offset":
            pos_offset = int(raw_val)
        elif key == "n_offset":
            neg_offset = int(raw_val)
        elif key == "buckets":
            pos_buckets = [_parse_number(x) for x in raw_val[1:-1].split()]
        elif key == "n_buckets":
            neg_buckets = [_parse_number(x) for x in raw_val[1:-1].split()]
        elif key == "custom_values":
            hist.custom_values = [_parse_number(x) for x in raw_val[1:-1].split()]
        elif key == "counter_reset_hint":
            if raw_val not in ("unknown", "reset", "not_reset", "gauge"):
                raise PromqltestParseError(f"unknown counter_reset_hint {raw_val!r}")
            hist.counter_reset_hint = raw_val
            hist.counter_reset_hint_set = True
        else:
            raise PromqltestParseError(f"unknown histogram key {key!r}")
    hist.positive = [(pos_offset + i, val) for i, val in enumerate(pos_buckets)]
    hist.negative = [(neg_offset + i, val) for i, val in enumerate(neg_buckets)]
    return hist


def _get_bound_exponential(idx: int, schema: int) -> float:
    if schema < 0:
        exp = idx << (-schema)
        if exp == 1024:
            return sys.float_info.max
        if exp > 1024:
            return float("inf")
        return math.ldexp(1.0, exp)
    frac = _EXP_BOUNDS_0_TO_8[schema][idx & ((1 << schema) - 1)]
    exp = (idx >> schema) + 1
    if frac == 0.5 and exp == 1025:
        return sys.float_info.max
    if exp > 1024:
        return float("inf")
    return math.ldexp(frac, exp)


def _reduce_histogram_pairs(
    pairs: list[tuple[int, float]], origin_schema: int, target_schema: int
) -> list[tuple[int, float]]:
    acc: dict[int, float] = {}
    shift = origin_schema - target_schema
    for idx, val in pairs:
        target = ((idx - 1) >> shift) + 1
        acc[target] = acc.get(target, 0.0) + val
    return sorted(acc.items())


def _fold_into_zero_bucket(
    pairs: list[tuple[int, float]], schema: int, threshold: float
) -> tuple[list[tuple[int, float]], float]:
    kept: list[tuple[int, float]] = []
    folded = 0.0
    for idx, val in pairs:
        if _get_bound_exponential(idx, schema) <= threshold:
            folded += val
        else:
            kept.append((idx, val))
    return kept, folded


def _combine_histograms(
    left: HistogramSample, right: HistogramSample, sign: float, hint_set: bool
) -> HistogramSample:
    if left.schema != -53 and right.schema != -53 and left.schema > right.schema:
        raise PromqltestParseError(
            f"cannot merge histogram schema {right.schema} into {left.schema}"
        )
    if left.counter_reset_hint == right.counter_reset_hint:
        hint = left.counter_reset_hint
    elif left.counter_reset_hint == "gauge" or right.counter_reset_hint == "gauge":
        hint = "gauge"
    else:
        hint = "unknown"

    schema = left.schema
    pos_l, neg_l = list(left.positive), list(left.negative)
    pos_r, neg_r = list(right.positive), list(right.negative)
    zero_l = left.zero_count
    zero_r = right.zero_count
    zt = 0.0

    if schema != -53:
        if right.schema < schema:
            pos_l = _reduce_histogram_pairs(pos_l, schema, right.schema)
            neg_l = _reduce_histogram_pairs(neg_l, schema, right.schema)
            schema = right.schema
        elif right.schema > schema:
            pos_r = _reduce_histogram_pairs(pos_r, right.schema, schema)
            neg_r = _reduce_histogram_pairs(neg_r, right.schema, schema)
        zt = max(left.zero_threshold, right.zero_threshold)
        if left.zero_threshold < zt:
            pos_l, add_p = _fold_into_zero_bucket(pos_l, schema, zt)
            neg_l, add_n = _fold_into_zero_bucket(neg_l, schema, zt)
            zero_l += add_p + add_n
        if right.zero_threshold < zt:
            pos_r, add_p = _fold_into_zero_bucket(pos_r, schema, zt)
            neg_r, add_n = _fold_into_zero_bucket(neg_r, schema, zt)
            zero_r += add_p + add_n

    def merge_side(
        pa: list[tuple[int, float]], pb: list[tuple[int, float]]
    ) -> list[tuple[int, float]]:
        merged = {idx: val for idx, val in pa}
        for idx, val in pb:
            if schema != -53 and _get_bound_exponential(idx, schema) <= zt:
                continue
            merged[idx] = merged.get(idx, 0.0) + sign * val
        return sorted(merged.items())

    return HistogramSample(
        schema=schema,
        zero_threshold=zt,
        zero_count=(zero_l + sign * zero_r) if schema != -53 else 0.0,
        count=left.count + sign * right.count,
        sum=left.sum + sign * right.sum,
        positive=merge_side(pos_l, pos_r),
        negative=merge_side(neg_l, neg_r),
        custom_values=list(left.custom_values),
        counter_reset_hint=hint,
        counter_reset_hint_set=hint_set,
    )


def expand_histogram_token(token: str) -> list[HistogramSample]:
    s = token.strip()
    m_tail = re.search(r"x([0-9]+)$", s)
    times = int(m_tail.group(1)) if m_tail else None
    core = s[: m_tail.start()] if m_tail else s
    close1 = core.find("}}")
    if not core.startswith("{{") or close1 < 0:
        raise PromqltestParseError(f"invalid histogram token {token!r}")
    first = _parse_single_histogram(core[2:close1])
    rest = core[close1 + 2 :].strip()
    if not rest:
        count = (times + 1) if times is not None else 1
        return [
            HistogramSample(
                schema=first.schema,
                zero_threshold=first.zero_threshold,
                zero_count=first.zero_count,
                count=first.count,
                sum=first.sum,
                positive=list(first.positive),
                negative=list(first.negative),
                custom_values=list(first.custom_values),
                counter_reset_hint=first.counter_reset_hint,
                counter_reset_hint_set=first.counter_reset_hint_set,
            )
            for _ in range(count)
        ]
    if rest[0] not in "+-" or times is None:
        raise PromqltestParseError(f"invalid histogram series expression {token!r}")
    sign = 1.0 if rest[0] == "+" else -1.0
    second_raw = rest[1:].strip()
    if not (second_raw.startswith("{{") and second_raw.endswith("}}")):
        raise PromqltestParseError(f"invalid histogram increment in {token!r}")
    second = _parse_single_histogram(second_raw[2:-2])
    hint_set = second.counter_reset_hint_set
    cur = HistogramSample(
        schema=first.schema,
        zero_threshold=first.zero_threshold,
        zero_count=first.zero_count,
        count=first.count,
        sum=first.sum,
        positive=list(first.positive),
        negative=list(first.negative),
        custom_values=list(first.custom_values),
        counter_reset_hint=first.counter_reset_hint,
        counter_reset_hint_set=hint_set,
    )
    out = [cur]
    for _ in range(times):
        cur = _combine_histograms(cur, second, sign, hint_set)
        out.append(cur)
    return out


def expand_sample_token(token: str) -> list[Sample]:
    if token == "_":
        return [Sample(offset_index=0, value=None, missing=True, raw=token)]
    m = _OMITTED_REPEAT_RE.match(token)
    if m:
        # Unlike `axN`, which expands to N+1 values, `_xN` expands to exactly N omitted samples.
        count = int(m.group(1))
        return [Sample(offset_index=i, value=None, missing=True, raw=token) for i in range(count)]
    if token.lower() == "stale":
        return [Sample(offset_index=0, value=float("nan"), stale=True, raw=token)]
    if token.startswith("{{") or "{{" in token:
        histograms = expand_histogram_token(token)
        return [
            Sample(
                offset_index=i,
                value=None,
                native_histogram=True,
                histogram=hist,
                raw=token,
            )
            for i, hist in enumerate(histograms)
        ]
    m = _EXPAND_RE.match(token)
    if m:
        start = _parse_number(m.group(1))
        sign = 1.0 if m.group(2) == "+" else -1.0
        step = _parse_number(m.group(3)) * sign
        extra = int(m.group(4))
        out = []
        # The step is added repeatedly, as Prometheus does, not multiplied: `0+99.01x100` then ends at
        # 9901.000000000016, so a following 9901 is a counter reset.
        value = start
        for i in range(extra + 1):
            out.append(Sample(offset_index=i, value=value, raw=token))
            value += step
        return out
    m = _REPEAT_RE.match(token)
    if m:
        value = _parse_number(m.group(1))
        extra = int(m.group(2))
        return [Sample(offset_index=i, value=value, raw=token) for i in range(extra + 1)]
    if _DURATION_VALUE_RE.match(token):
        m = re.search(r"x([0-9]+)$", token)
        count = int(m.group(1)) + 1 if m else 1
        return [
            Sample(offset_index=i, value=None, raw=token) for i in range(count)
        ]
    return [Sample(offset_index=0, value=_parse_number(token), raw=token)]


def parse_series_line(line: str) -> SeriesSpec:
    ident, values, start_ts = split_ident_and_values(line)
    metric, labels = parse_metric_and_labels(ident)
    samples: list[Sample] = []
    native = False
    if not values and ident:
        raise PromqltestParseError(f"bad series line {line!r}")
    for token in tokenize_samples(values):
        part = expand_sample_token(token)
        for sample in part:
            sample.offset_index = len(samples)
            samples.append(sample)
            if sample.native_histogram:
                native = True
    return SeriesSpec(
        metric=metric,
        labels=labels,
        samples=samples,
        native_histogram=native,
        start_timestamp=start_ts,
    )


def nhcb_series_labels(series: SeriesSpec) -> Optional[dict[str, str]]:
    labels = series.label_map()
    name = labels.get("__name__", "")
    base = re.sub(r"_(bucket|count|sum)$", "", name)
    if base == name:
        return None
    labels.pop("le", None)
    labels["__name__"] = base
    return labels


def parse_expected_scalar_line(line: str) -> Optional[float]:
    token = line.strip()
    if not token or token.startswith("#") or token.startswith("expect "):
        return None
    if "{" in token or token.endswith("x") or " " in token:
        return None
    try:
        return _parse_number(token)
    except ValueError:
        return None


def _strip_comment(line: str) -> str:
    s = line.rstrip("\n")
    if s.lstrip().startswith("#"):
        return ""
    return s


def _split_eval_header(rest: str) -> tuple[str, str, dict[str, float]]:
    parts = rest.split()
    if not parts:
        raise PromqltestParseError(f"empty eval header {rest!r}")
    kind = parts[0]
    if kind == "instant":
        if len(parts) < 4 or parts[1] != "at":
            raise PromqltestParseError(f"bad instant eval {rest!r}")
        time_s = parse_duration(parts[2])
        expr = rest.split(None, 3)[3]
        return "instant", expr, {"time_s": time_s}
    if kind == "range":
        # eval range from <a> to <b> step <c> <expr>
        try:
            from_i = parts.index("from")
            to_i = parts.index("to")
            step_i = parts.index("step")
        except ValueError as e:
            raise PromqltestParseError(f"bad range eval {rest!r}") from e
        start_s = parse_duration(parts[from_i + 1])
        end_s = parse_duration(parts[to_i + 1])
        step_s = parse_duration(parts[step_i + 1])
        expr = rest.split(None, 7)[7]
        return "range", expr, {"start_s": start_s, "end_s": end_s, "step_s": step_s, "time_s": end_s}
    raise PromqltestParseError(f"unknown eval kind in {rest!r}")


def _add_native_hist_series(
    entries: list[tuple[dict[str, str], str, tuple[float, ...]]],
    labels: dict[str, str],
    kind: str,
    timestamps_s: tuple[float, ...],
) -> None:
    for idx, (existing_labels, existing_kind, existing_ts) in enumerate(entries):
        if existing_labels == labels and existing_kind == kind:
            entries[idx] = (
                labels,
                kind,
                tuple(sorted(set(existing_ts) | set(timestamps_s))),
            )
            return
    entries.append((labels, kind, tuple(sorted(set(timestamps_s)))))


def parse_test_file(path: Path) -> list[Scenario]:
    lines = path.read_text().splitlines()
    file_name = path.name
    scenarios: list[Scenario] = []
    current = Scenario(file_name=file_name, line=1, commands=[])
    pending_eval: Optional[EvalCase] = None
    eval_index = 0

    def finish_eval() -> None:
        nonlocal pending_eval
        if pending_eval is None:
            return
        pending_eval.native_hist_series = list(current.native_hist_series)
        pending_eval.start_ts_metric_names = set(current.start_ts_metric_names)
        pending_eval.load_with_nhcb = current.load_with_nhcb
        if any(s.native_histogram for s in pending_eval.expected_series):
            pending_eval.native_histogram = True
        pending_eval.stale_markers = any(
            sample.stale
            for block in current.loads
            for series in block.series
            for sample in series.samples
        ) or any(
            sample.stale
            for series in pending_eval.expected_series
            for sample in series.samples
        )
        current.commands.append(pending_eval)
        pending_eval = None

    def finish_scenario() -> None:
        nonlocal current
        finish_eval()
        if current.commands:
            scenarios.append(current)
        current = Scenario(file_name=file_name, line=1, commands=[])

    i = 0
    while i < len(lines):
        raw = lines[i]
        line_no = i + 1
        stripped = _strip_comment(raw).strip()
        if not stripped:
            i += 1
            continue
        cmd = _COMMAND_START.match(stripped)
        if cmd:
            finish_eval()
            name = cmd.group(1).lower()
            if name in ("load", "load_with_nhcb"):
                tokens = stripped.split()
                interval = parse_duration_ns(tokens[1]) if len(tokens) > 1 else 0
                with_nhcb = name == "load_with_nhcb" or "with_nhcb" in tokens
                block = LoadBlock(interval_ns=interval, series=[], with_nhcb=with_nhcb, line=line_no)
                i += 1
                while i < len(lines):
                    nxt = _strip_comment(lines[i]).strip()
                    if not nxt:
                        i += 1
                        continue
                    if _COMMAND_START.match(nxt) or nxt.startswith("expect "):
                        break
                    try:
                        series = parse_series_line(nxt)
                    except (PromqltestParseError, ValueError) as e:
                        # Evals that query a metric with start timestamps are excluded, so only `@st`
                        # lines may use syntax the loader can't parse; on any other line the lost
                        # samples would change the input of a scored eval.
                        if "@st" not in nxt:
                            raise PromqltestParseError(f"{file_name}:{i + 1}: cannot parse series {nxt!r}") from e
                        series = SeriesSpec(
                            metric="",
                            labels={},
                            samples=[],
                            native_histogram="{{" in nxt,
                            start_timestamp=True,
                        )
                        name_m = _METRIC_NAME_RE.match(nxt)
                        if name_m:
                            series.metric = name_m.group(0)
                    # The upstream loader keeps the series of one `load` block in a map keyed by their labels, so a repeated
                    # series line overwrites the earlier one. A line with start timestamps has the same labels as the line with
                    # its values and is not a repetition of it, so such lines neither overwrite nor get overwritten.
                    repeated_index = None
                    if not series.start_timestamp:
                        labels = series.label_map()
                        repeated_index = next(
                            (
                                index
                                for index, earlier in enumerate(block.series)
                                if not earlier.start_timestamp and earlier.label_map() == labels
                            ),
                            None,
                        )
                    if repeated_index is None:
                        block.series.append(series)
                    else:
                        block.series[repeated_index] = series

                    if series.start_timestamp:
                        current.start_ts_metric_names.add(series.metric)
                    i += 1
                # Collected after the block is read, so that an overwritten line does not mark its series.
                for series in block.series:
                    if series.native_histogram:
                        labels = series.label_map()
                        kinds = {
                            "cbh" if sample.histogram.schema == -53 else "exp"
                            for sample in series.samples
                            if sample.histogram is not None
                        }
                        if not kinds:
                            kinds = {"exp"}
                        for kind in sorted(kinds):
                            ts_vals = tuple(
                                sorted(
                                    {
                                        (sample.offset_index * interval) / NS_PER_SECOND
                                        for sample in series.samples
                                        if not sample.missing
                                        and sample.native_histogram
                                        and sample.histogram is not None
                                        and ("cbh" if sample.histogram.schema == -53 else "exp")
                                        == kind
                                    }
                                )
                            )
                            _add_native_hist_series(
                                current.native_hist_series,
                                labels,
                                kind,
                                ts_vals or (-math.inf,),
                            )
                    elif with_nhcb and not series.start_timestamp:
                        nhcb_labels = nhcb_series_labels(series)
                        if nhcb_labels is not None:
                            ts_vals = tuple(
                                sorted(
                                    {
                                        (sample.offset_index * interval) / NS_PER_SECOND
                                        for sample in series.samples
                                        if not sample.missing
                                        and not sample.native_histogram
                                        and sample.value is not None
                                    }
                                )
                            )
                            _add_native_hist_series(
                                current.native_hist_series,
                                nhcb_labels,
                                "cbh",
                                ts_vals or (-math.inf,),
                            )
                current.commands.append(block)
                if with_nhcb:
                    current.load_with_nhcb = True
                continue
            if name == "clear":
                finish_scenario()
                current.line = line_no
                i += 1
                continue
            # `eval_<modifier>` is the legacy spelling of `expect <modifier>` after a plain `eval`.
            modifier = name.partition("_")[2]
            rest = stripped.split(None, 1)[1]
            kind, expr, times = _split_eval_header(rest)
            eval_index += 1
            pending_eval = EvalCase(
                eval_id=f"{file_name}:{line_no}",
                file_name=file_name,
                line=line_no,
                kind=kind,
                expr=expr,
                time_s=times.get("time_s", 0.0),
                start_s=times.get("start_s", 0.0),
                end_s=times.get("end_s", 0.0),
                step_s=times.get("step_s", 0.0),
                expect_fail=modifier == "fail",
                expect_ordered=modifier == "ordered",
                annotation_asserts=[modifier] if modifier in ("warn", "info") else [],
            )
            i += 1
            continue

        if stripped.startswith("expect "):
            if pending_eval is None:
                raise PromqltestParseError(f"{file_name}:{line_no}: expect without eval")
            body = stripped[len("expect ") :].strip()
            if body.startswith("fail"):
                pending_eval.expect_fail = True
                if body[len("fail") :].strip():
                    pending_eval.expect_fail_diagnostic = True
            elif body.startswith("ordered"):
                pending_eval.expect_ordered = True
            elif body.startswith("string "):
                pending_eval.expect_string = _parse_expect_string(body[len("string ") :])
            elif body.startswith("range vector"):
                pending_eval.expect_range_vector = True
            elif body.startswith(("warn", "no_warn", "info", "no_info")):
                pending_eval.annotation_asserts.append(body)
            else:
                raise PromqltestParseError(f"{file_name}:{line_no}: unknown expect {body!r}")
            i += 1
            continue

        if pending_eval is not None:
            scalar = parse_expected_scalar_line(stripped)
            if (
                scalar is not None
                and "{" not in stripped
                and not pending_eval.expected_series
                and " " not in stripped.strip()
            ):
                pending_eval.expected_scalar = scalar
                pending_eval.has_scalar = True
            else:
                try:
                    spec = parse_series_line(stripped)
                except (PromqltestParseError, ValueError):
                    if "{{" in stripped:
                        pending_eval.native_histogram = True
                    else:
                        pending_eval.unparsed_expected = True
                    i += 1
                    continue
                pending_eval.expected_series.append(spec)
                if spec.native_histogram:
                    pending_eval.native_histogram = True
            i += 1
            continue

        raise PromqltestParseError(f"{file_name}:{line_no}: unexpected line {raw!r}")

    finish_scenario()
    return scenarios


def _parse_expect_string(text: str) -> str:
    text = text.strip()
    if len(text) >= 2 and text[0] in "\"'`" and text[-1] == text[0]:
        return text[1:-1]
    return text


def parse_all_files(snapshot_dir: Path = SNAPSHOT_DIR) -> list[Scenario]:
    scenarios: list[Scenario] = []
    for path in snapshot_test_files(snapshot_dir):
        scenarios.extend(parse_test_file(path))
    return scenarios


def manifest_eval_ids(scenarios: list[Scenario]) -> list[str]:
    return [ev.eval_id for sc in scenarios for ev in sc.evals]


def assert_manifest_complete(scenarios: list[Scenario], snapshot_dir: Path = SNAPSHOT_DIR) -> None:
    ids = manifest_eval_ids(scenarios)
    if len(ids) != len(set(ids)):
        raise PromqltestParseError("duplicate eval ids in manifest")
    eval_header = re.compile(r"^\s*eval\w*\b")
    expected = []
    for path in snapshot_test_files(snapshot_dir):
        for i, line in enumerate(path.read_text().splitlines(), 1):
            if eval_header.match(line) and not line.lstrip().startswith("#"):
                expected.append(f"{path.name}:{i}")
    missing = [eid for eid in expected if eid not in ids]
    extra = [eid for eid in ids if eid not in expected]
    if missing or extra:
        raise PromqltestParseError(
            f"manifest drift missing={missing[:10]} extra={extra[:10]} "
            f"counts expected={len(expected)} got={len(ids)}"
        )


def _sql_float(value: float) -> str:
    if math.isnan(value):
        return "nan"
    if math.isinf(value):
        return "inf" if value > 0 else "-inf"
    return repr(float(value))


def _histogram_tuple_sql(ts_ns: int, hist: HistogramSample) -> str:
    pos_sql = ", ".join(f"({idx}, {_sql_float(cnt)})" for idx, cnt in hist.positive)
    neg_sql = ", ".join(f"({idx}, {_sql_float(cnt)})" for idx, cnt in hist.negative)
    custom_sql = ", ".join(_sql_float(v) for v in hist.custom_values)
    return (
        f"(fromUnixTimestamp64Nano({ts_ns}), true, '{hist.counter_reset_hint}', "
        f"{hist.schema}, {_sql_float(hist.zero_threshold)}, {_sql_float(hist.sum)}, "
        f"0, 0, {_sql_float(hist.count)}, {_sql_float(hist.zero_count)}, "
        f"[], [], [{pos_sql}], [{neg_sql}], [{custom_sql}])"
    )


def _format_series_row_sql(
    metric: str,
    labels: dict[str, str],
    float_points: list[str],
    hist_points: list[str],
) -> str:
    tags = dict(labels)
    tags.pop("__name__", None)
    metric_name = metric or tags.pop("__name__", "")
    tag_items = ", ".join(
        f"{sql_literal(k)}: {sql_literal(v)}" for k, v in tags.items()
    )
    return (
        f"({sql_literal(metric_name)}, {{{tag_items}}}, "
        f"[{', '.join(float_points)}], [{', '.join(hist_points)}])"
    )


def series_insert_values(interval_ns: int, series: SeriesSpec) -> Optional[str]:
    if series.start_timestamp:
        return None
    float_points = []
    hist_points = []
    for sample in series.samples:
        if sample.missing:
            continue
        ts = sample.offset_index * interval_ns
        if sample.native_histogram:
            if sample.histogram is not None:
                hist_points.append(_histogram_tuple_sql(ts, sample.histogram))
            continue
        if sample.stale:
            val = "nan"
        elif sample.value is None:
            continue
        else:
            val = _sql_float(sample.value)
        float_points.append(f"(fromUnixTimestamp64Nano({ts}), {val})")
    if not float_points and not hist_points:
        return None
    return _format_series_row_sql(series.metric, series.labels, float_points, hist_points)


def nhcb_insert_values(block: LoadBlock) -> list[str]:
    groups: dict[tuple[str, tuple[tuple[str, str], ...]], tuple[str, dict[str, str], dict[int, dict[str, Any]]]] = {}
    for series in block.series:
        if series.start_timestamp:
            continue
        metric_name = series.metric or series.labels.get("__name__", "")
        kind = None
        base_name = ""
        for suffix in ("_bucket", "_sum", "_count"):
            if metric_name.endswith(suffix):
                kind = suffix
                base_name = metric_name[: -len(suffix)]
                break
        if kind is None:
            continue
        le_val: Optional[float] = None
        if kind == "_bucket":
            if "le" not in series.labels:
                continue
            try:
                le_val = _parse_number(series.labels["le"])
            except ValueError:
                continue
            if math.isnan(le_val):
                continue
        base_tags = {
            k: v for k, v in series.labels.items() if k not in ("le", "__name__")
        }
        group_key = (base_name, tuple(sorted(base_tags.items())))
        if group_key not in groups:
            groups[group_key] = (base_name, base_tags, {})
        by_offset = groups[group_key][2]
        for sample in series.samples:
            if sample.missing or sample.native_histogram or sample.value is None:
                continue
            entry = by_offset.setdefault(
                sample.offset_index, {"buckets": {}, "count": None, "sum": 0.0}
            )
            if kind == "_bucket" and le_val is not None:
                if le_val not in entry["buckets"]:
                    entry["buckets"][le_val] = float(sample.value)
            elif kind == "_count":
                entry["count"] = float(sample.value)
            elif kind == "_sum":
                entry["sum"] = float(sample.value)

    rows: list[str] = []
    for base_name, base_tags, by_offset in groups.values():
        hist_points: list[str] = []
        for offset_index in sorted(by_offset):
            entry = by_offset[offset_index]
            sorted_buckets = sorted(entry["buckets"].items(), key=lambda kv: kv[0])
            count = entry["count"]
            if count is None:
                if not sorted_buckets:
                    continue
                count = sorted_buckets[-1][1]
            if (
                not sorted_buckets
                or not math.isinf(sorted_buckets[-1][0])
                or sorted_buckets[-1][0] < 0
            ):
                sorted_buckets.append((float("inf"), count))
            custom_values = [le for le, _ in sorted_buckets[:-1]]
            positive: list[tuple[int, float]] = []
            prev = 0.0
            valid = count >= 0 and count == sorted_buckets[-1][1]
            for idx, (_, cum) in enumerate(sorted_buckets):
                delta = cum - prev
                if delta < 0:
                    valid = False
                    break
                prev = cum
                if delta != 0.0:
                    positive.append((idx, delta))
            if not valid:
                continue
            hist = HistogramSample(
                schema=-53,
                count=count,
                sum=float(entry["sum"]),
                positive=positive,
                custom_values=custom_values,
            )
            hist_points.append(_histogram_tuple_sql(offset_index * block.interval_ns, hist))
        if hist_points:
            rows.append(_format_series_row_sql(base_name, base_tags, [], hist_points))
    return rows


def load_insert_values(block: LoadBlock) -> list[str]:
    values: list[str] = []
    for series in block.series:
        row = series_insert_values(block.interval_ns, series)
        if row is not None:
            values.append(row)
    if block.with_nhcb:
        values.extend(nhcb_insert_values(block))
    return values


def series_insert_sql(table: str, interval_ns: int, series: SeriesSpec) -> Optional[str]:
    values = series_insert_values(interval_ns, series)
    if values is None:
        return None
    return f"INSERT INTO {table} (metric_name, tags, samples, histograms) VALUES {values}"


def sql_literal(expr: str) -> str:
    return "'" + expr.replace("\\", "\\\\").replace("'", "''") + "'"


def eval_sql(table: str, case: EvalCase) -> str:
    expr = sql_literal(case.expr)
    # The cases with native histograms are excluded (see `EvalCase.exclusion_reason`), so the `histogram` column of a vector is always
    # NULL and the `histograms` column of a matrix always empty; `parse_sql_result` expects the columns without them. An instant query
    # can return either kind of vector, a range query only a matrix. `EXCEPT` without `STRICT` also accepts the results without such a
    # column (a vector has no `histograms`, a matrix no `histogram`, scalars have neither).
    if case.kind == "range":
        return (
            f"SELECT * EXCEPT (histograms) FROM prometheusQueryRange({table}, {expr}, "
            f"{case.start_s}, {case.end_s}, {case.step_s})"
        )
    return f"SELECT * EXCEPT (histogram, histograms) FROM prometheusQuery({table}, {expr}, {case.time_s})"


def values_approx_equal(a: float, b: float) -> bool:
    if math.isnan(a) and math.isnan(b):
        return True
    if math.isinf(a) and math.isinf(b):
        return (a > 0) == (b > 0)
    if math.isinf(a) or math.isinf(b) or math.isnan(a) or math.isnan(b):
        return False
    if a == b:
        return True
    return abs(a - b) <= FLOAT_FRACTION * max(abs(a), abs(b)) + FLOAT_MARGIN


def _label_key(labels: dict[str, str]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((k, v) for k, v in labels.items() if k != "__name__" or True))


def normalize_labels(metric: str, labels: dict[str, str]) -> dict[str, str]:
    out = dict(labels)
    if metric and "__name__" not in out:
        out["__name__"] = metric
    return out


_SQL_QUOTED = r"'((?:[^'\\]|\\.)*)'"
_SQL_ESCAPES = {"b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "0": "\0"}


def _unescape_sql_quoted(value: str) -> str:
    # Undo the escaping of ClickHouse quoted strings (writeAnyEscapedString).
    return re.sub(
        r"\\(.)", lambda m: _SQL_ESCAPES.get(m.group(1), m.group(1)), value, flags=re.DOTALL
    )


def parse_sql_labels(cell: str) -> dict[str, str]:
    # The cell is a `Map(String, String)` in the text format: {'name':'value',...}
    return {
        _unescape_sql_quoted(k): _unescape_sql_quoted(v)
        for k, v in re.findall(rf"{_SQL_QUOTED}:{_SQL_QUOTED}", cell)
    }


def parse_sql_result(tsv: str) -> list[dict[str, Any]]:
    rows = []
    for line in tsv.split("\n"):
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) == 2:
            if parts[0].lstrip().startswith("{"):
                labels = parse_sql_labels(parts[0])
                for ts, val in re.findall(
                    rf"\('([^']+)',({_NUMBER_RE})\)", parts[1], re.IGNORECASE
                ):
                    rows.append(
                        {"metric": labels, "timestamp": ts, "value": _parse_number(val)}
                    )
            else:
                value = re.fullmatch(_NUMBER_RE, parts[1].strip(), re.IGNORECASE)
                if value and _sql_ts_to_seconds(parts[0]) is not None:
                    rows.append(
                        {
                            "metric": {},
                            "timestamp": parts[0],
                            "value": _parse_number(value.group()),
                            "scalar": True,
                        }
                    )
            continue
        if len(parts) < 3:
            continue
        labels = parse_sql_labels(parts[0])
        ts = parts[1]
        val = _parse_number(parts[2])
        rows.append({"metric": labels, "timestamp": ts, "value": val})
    return rows


def _sql_ts_to_seconds(ts: str) -> Optional[float]:
    try:
        return float(ts)
    except ValueError:
        pass
    m = re.match(
        r"(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?",
        ts,
    )
    if not m:
        return None
    from datetime import datetime, timezone

    micro = int((m.group(7) or "0").ljust(6, "0")[:6])
    dt = datetime(
        int(m.group(1)),
        int(m.group(2)),
        int(m.group(3)),
        int(m.group(4)),
        int(m.group(5)),
        int(m.group(6)),
        micro,
        tzinfo=timezone.utc,
    )
    return dt.timestamp()


_PARSER_ERROR_MARKERS = (
    "cannot_parse_promql_query",
    "antlr4::",
    "while parsing promql query",
    "mismatched input",
    "extraneous input",
    "no viable alternative",
)

_UNSUPPORTED_ERROR_MARKERS = (
    "not implemented",
    "not_implemented",
    "not supported",
    "does not support",
    "currently requires",
    "code: 48",
    "501",
)

_INFRASTRUCTURE_ERROR_MARKERS = (
    "unknown_table",
    "unknown_database",
    "authentication_failed",
    "connection refused",
    "read timed out",
)

_NATIVE_HISTOGRAM_FILES = frozenset({"histograms.test", "native_histograms.test"})


def is_infrastructure_error(message: str) -> bool:
    err_l = message.lower()
    return any(marker in err_l for marker in _INFRASTRUCTURE_ERROR_MARKERS)


def parse_http_api_response(
    status_code: int, body: Any, raw_text: str = ""
) -> tuple[Optional[dict[str, Any]], Optional[EvalError]]:
    if status_code == 200 and isinstance(body, dict) and body.get("status") == "success":
        return body.get("data"), None
    if isinstance(body, dict):
        error_msg = body.get("error", raw_text[:200])
        error_type = body.get("errorType", "")
        msg = (
            f"HTTP {status_code} {error_type}: {error_msg}"
            if error_type
            else f"HTTP {status_code}: {error_msg}"
        )
        is_query_error = (
            status_code == 400
            and body.get("status") == "error"
            and error_type == "bad_data"
        )
        return None, EvalError(msg, is_query_error=is_query_error)
    return None, EvalError(
        f"HTTP {status_code}: {raw_text[:200]}", is_query_error=False
    )


def _extract_error(error: Union[str, EvalError]) -> tuple[str, bool]:
    if isinstance(error, EvalError):
        return error.message, error.is_query_error and not is_infrastructure_error(
            error.message
        )
    return error, not is_infrastructure_error(error)


def _classify_error(case: EvalCase, error: Union[str, EvalError]) -> tuple[str, str]:
    msg, is_query_error = _extract_error(error)
    if not is_query_error:
        return "failed", f"Infrastructure error: {msg}"
    err_l = msg.lower()
    if any(marker in err_l for marker in _PARSER_ERROR_MARKERS):
        return "unsupported", msg
    if any(marker in err_l for marker in _UNSUPPORTED_ERROR_MARKERS):
        return "unsupported", msg
    if case.expect_fail:
        return "passed", ""
    return "failed", f"ClickHouse error: {msg}"


def _histogram_http_json_unverifiable(hist: HistogramSample) -> bool:
    if hist.counter_reset_hint_set:
        return True
    if hist.schema == -53:
        pos_nz = {k for k, cnt in hist.positive if cnt != 0.0}
        return pos_nz != set(range(len(hist.custom_values) + 1))
    if not (
        hist.zero_count > 0.0
        and math.isfinite(hist.zero_threshold)
        and hist.zero_threshold >= 0.0
    ):
        return True
    lower_floor = max(0.0, hist.zero_threshold)
    return not any(
        cnt != 0.0
        and lower_floor
        < _get_bound_exponential(idx - 1, hist.schema)
        < _get_bound_exponential(idx, hist.schema)
        < sys.float_info.max
        for side in (hist.positive, hist.negative)
        for idx, cnt in side
    )


def _expected_histogram_buckets(
    hist: HistogramSample,
) -> list[tuple[int, float, float, float]]:
    buckets: list[tuple[int, float, float, float]] = []
    if hist.schema == -53:
        bounds = hist.custom_values
        n = len(bounds)
        for k, cnt in hist.positive:
            if cnt == 0.0:
                continue
            rule = 3 if k == 0 else 0
            lower = float("-inf") if k == 0 else bounds[k - 1]
            upper = float("inf") if k >= n else bounds[k]
            buckets.append((rule, lower, upper, cnt))
        buckets.sort(key=lambda b: (b[1], b[2], b[0]))
        return buckets
    for idx, cnt in hist.negative:
        if cnt == 0.0:
            continue
        lo_pos = _get_bound_exponential(idx - 1, hist.schema)
        hi_pos = _get_bound_exponential(idx, hist.schema)
        if hist.zero_threshold > 0.0:
            if hi_pos <= hist.zero_threshold:
                continue
            lo_pos = max(lo_pos, hist.zero_threshold)
        buckets.append((1, -hi_pos, -lo_pos, cnt))
    if hist.zero_count > 0.0:
        buckets.append((3, -hist.zero_threshold, hist.zero_threshold, hist.zero_count))
    for idx, cnt in hist.positive:
        if cnt == 0.0:
            continue
        lower = _get_bound_exponential(idx - 1, hist.schema)
        upper = _get_bound_exponential(idx, hist.schema)
        if hist.zero_threshold > 0.0:
            if upper <= hist.zero_threshold:
                continue
            lower = max(lower, hist.zero_threshold)
        buckets.append((0, lower, upper, cnt))
    buckets.sort(key=lambda b: (b[1], b[2], b[0]))
    return buckets


def _parse_http_histogram_buckets(
    raw_buckets: Any,
) -> Optional[list[tuple[int, float, float, float]]]:
    if raw_buckets is None:
        return []
    if not isinstance(raw_buckets, list):
        return None
    buckets: list[tuple[int, float, float, float]] = []
    for entry in raw_buckets:
        if not isinstance(entry, (list, tuple)) or len(entry) != 4:
            return None
        try:
            rule = int(entry[0])
            lower = _parse_number(str(entry[1]))
            upper = _parse_number(str(entry[2]))
            cnt = _parse_number(str(entry[3]))
        except (TypeError, ValueError):
            return None
        if cnt != 0.0:
            buckets.append((rule, lower, upper, cnt))
    buckets.sort(key=lambda b: (b[1], b[2], b[0]))
    return buckets


def _http_histogram_approx_equal(expected: HistogramSample, actual_obj: Any) -> bool:
    if not isinstance(actual_obj, dict):
        return False
    try:
        actual_count = _parse_number(str(actual_obj["count"]))
        actual_sum = _parse_number(str(actual_obj["sum"]))
    except (KeyError, TypeError, ValueError):
        return False
    if not values_approx_equal(expected.count, actual_count):
        return False
    if not values_approx_equal(expected.sum, actual_sum):
        return False
    actual_buckets = _parse_http_histogram_buckets(actual_obj.get("buckets"))
    if actual_buckets is None:
        return False
    expected_buckets = _expected_histogram_buckets(expected)
    if len(expected_buckets) != len(actual_buckets):
        return False
    for (e_rule, e_low, e_high, e_cnt), (a_rule, a_low, a_high, a_cnt) in zip(
        expected_buckets, actual_buckets
    ):
        if e_rule != a_rule:
            return False
        if not values_approx_equal(e_low, a_low):
            return False
        if not values_approx_equal(e_high, a_high):
            return False
        if not values_approx_equal(e_cnt, a_cnt):
            return False
    return True


def _parse_http_pair(
    pair: Any, *, is_hist: bool, metric: dict[str, str]
) -> tuple[Optional[tuple[float, Any]], Optional[str]]:
    label = "histogram" if is_hist else "value"
    if not isinstance(pair, list) or len(pair) != 2:
        return None, f"malformed {label} for {metric}"
    try:
        ts = round(float(pair[0]), 6)
        val = pair[1] if is_hist else _parse_number(str(pair[1]))
    except (TypeError, ValueError):
        return None, f"malformed {label} for {metric}"
    return (ts, val), None


def parse_http_result(
    data: Optional[dict[str, Any]], kind: str
) -> tuple[Optional[list[dict[str, Any]]], Optional[str]]:
    if not isinstance(data, dict):
        return None, "missing Prometheus API data payload"
    result_type = data.get("resultType", "")
    result = data.get("result")

    if result_type == "scalar":
        parsed, err = _parse_http_pair(result, is_hist=False, metric={})
        if err is not None:
            return None, err
        return [{"metric": {}, "timestamp": parsed[0], "value": parsed[1], "scalar": True}], None

    if not isinstance(result, list):
        return None, f"unexpected result payload for resultType={result_type!r}"

    expected_type = "vector" if kind == "instant" else "matrix"
    if result_type != expected_type:
        return None, f"{expected_type} expected, got resultType={result_type!r}"

    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[tuple[str, str], ...]] = set()
    for item in result:
        if not isinstance(item, dict):
            return None, f"malformed {expected_type} item"
        metric = item.get("metric")
        if metric is None:
            metric = {}
        elif not isinstance(metric, dict):
            return None, f"malformed metric in {expected_type} item"
        key = tuple(sorted(metric.items()))
        if key in seen_keys:
            return None, f"duplicate series in result: {metric}"
        seen_keys.add(key)
        if kind == "instant":
            if item.get("histogram") is not None and item.get("value") is not None:
                return None, f"vector item has both value and histogram for {metric}"
            row: dict[str, Any] = {"metric": metric}
            for field_key, is_hist in (("histogram", True), ("value", False)):
                if item.get(field_key) is not None:
                    parsed, err = _parse_http_pair(
                        item[field_key], is_hist=is_hist, metric=metric
                    )
                    if err is not None:
                        return None, err
                    row["timestamp"], row[field_key] = parsed
            if "histogram" not in row and "value" not in row:
                return None, f"malformed value for {metric}"
            rows.append(row)
            continue
        series_rows: list[dict[str, Any]] = []
        for field_name, row_key, is_hist in (
            ("values", "value", False),
            ("histograms", "histogram", True),
        ):
            raw_points = item.get(field_name)
            if raw_points is None:
                continue
            if not isinstance(raw_points, list):
                return None, f"malformed {field_name} for {metric}"
            for pair in raw_points:
                parsed, err = _parse_http_pair(pair, is_hist=is_hist, metric=metric)
                if err is not None:
                    return None, err
                series_rows.append(
                    {"metric": metric, "timestamp": parsed[0], row_key: parsed[1]}
                )
        if not series_rows:
            return None, f"empty matrix item for {metric}"
        rows.extend(series_rows)
    return rows, None


def _row_ts_seconds(row: dict[str, Any]) -> Optional[float]:
    raw_ts = row["timestamp"]
    if isinstance(raw_ts, (int, float)):
        return round(float(raw_ts), 6)
    sec = _sql_ts_to_seconds(str(raw_ts))
    return round(sec, 6) if sec is not None else None


def _compare_sample(
    row: dict[str, Any],
    sample: Sample,
    key: tuple[tuple[str, str], ...],
    ts: Optional[float] = None,
) -> Optional[str]:
    loc = f"at {ts} for {dict(key)}" if ts is not None else f"for {dict(key)}"
    if sample.histogram is not None:
        if "histogram" not in row:
            return f"histogram expected {loc}"
        if not _http_histogram_approx_equal(sample.histogram, row["histogram"]):
            return f"histogram mismatch {loc}"
        return None
    if "histogram" in row and "value" not in row:
        return f"float expected {loc}, got histogram"
    if not values_approx_equal(float(row["value"]), float(sample.value)):
        if ts is not None:
            return f"value mismatch {loc}"
        return f"value mismatch {loc}: {row['value']} vs {sample.value}"
    return None


def _compare_rows(
    case: EvalCase,
    rows: list[dict[str, Any]],
    *,
    check_histogram_support: bool = False,
) -> tuple[str, str]:
    if case.has_scalar:
        if len(rows) != 1:
            return "failed", f"scalar expected, got {len(rows)} rows"
        if rows[0]["metric"]:
            return "failed", f"scalar expected, got labels {rows[0]['metric']}"
        if not rows[0].get("scalar"):
            return "failed", "scalar expected, got vector row"
        if not values_approx_equal(float(rows[0]["value"]), float(case.expected_scalar)):
            return "failed", f"scalar mismatch: {rows[0]['value']} vs {case.expected_scalar}"
        return "passed", ""
    if any(row.get("scalar") for row in rows):
        return "failed", "vector expected, got scalar row"

    if check_histogram_support:
        expects_histograms = any(
            sample.histogram is not None
            for spec in case.expected_series
            for sample in spec.samples
            if not sample.missing
        )
        if expects_histograms and not any("histogram" in row for row in rows):
            return "unsupported", "native histogram output is not supported"

    actual_series: dict[tuple, list[dict[str, Any]]] = {}
    actual_order = []
    for row in rows:
        key = tuple(sorted(row["metric"].items()))
        if key not in actual_series:
            actual_series[key] = []
            actual_order.append(key)
        actual_series[key].append(row)

    expected_order = []
    expected_series: dict[tuple, SeriesSpec] = {}
    for spec in case.expected_series:
        labels = normalize_labels(spec.metric, spec.labels)
        key = tuple(sorted(labels.items()))
        expected_order.append(key)
        expected_series[key] = spec

    if case.kind == "instant":
        if case.expect_ordered:
            if actual_order != expected_order:
                return "failed", f"order mismatch: {actual_order} vs {expected_order}"
        else:
            if set(actual_order) != set(expected_order):
                return (
                    "failed",
                    f"series set mismatch: {len(actual_order)} vs {len(expected_order)}",
                )
        for key, spec in expected_series.items():
            got = actual_series.get(key, [])
            want_vals = [s for s in spec.samples if not s.missing]
            if len(got) != len(want_vals):
                return "failed", f"value count mismatch for {dict(key)}"
            if not want_vals:
                continue
            mismatch = _compare_sample(got[0], want_vals[-1], key)
            if mismatch is not None:
                return "failed", mismatch
        return "passed", ""

    if set(actual_order) != set(expected_order):
        return (
            "failed",
            f"series set mismatch: {len(actual_order)} vs {len(expected_order)}",
        )
    for key, spec in expected_series.items():
        actual_rows = actual_series.get(key, [])
        actual_floats = [r for r in actual_rows if r.get("histogram") is None]
        actual_hists = [r for r in actual_rows if r.get("histogram") is not None]
        want_samples = [sample for sample in spec.samples if not sample.missing]
        want_floats = [s for s in want_samples if s.histogram is None]
        want_hists = [s for s in want_samples if s.histogram is not None]

        for kind_label, got_rows, expected_samples in (
            ("timestamp", actual_floats, want_floats),
            ("histogram timestamp", actual_hists, want_hists),
        ):
            actual_ts: list[float] = []
            for row in got_rows:
                sec = _row_ts_seconds(row)
                if sec is None:
                    return "failed", f"unparseable timestamp {row['timestamp']}"
                actual_ts.append(sec)
            want_ts = [
                round(case.start_s + sample.offset_index * case.step_s, 6)
                for sample in expected_samples
            ]
            if actual_ts != want_ts:
                return (
                    "failed",
                    f"{kind_label} mismatch for {dict(key)}: {actual_ts} vs {want_ts}",
                )
            for ts, row, sample in zip(actual_ts, got_rows, expected_samples):
                mismatch = _compare_sample(row, sample, key, ts=ts)
                if mismatch is not None:
                    return "failed", mismatch
    return "passed", ""


def compare_eval(
    case: EvalCase, tsv: str, error: Optional[Union[str, EvalError]]
) -> tuple[str, str]:
    """Return (status, reason) status in passed/failed/unsupported."""
    if error:
        return _classify_error(case, error)
    if case.expect_fail:
        return "failed", "expected failure but ClickHouse succeeded"
    return _compare_rows(case, parse_sql_result(tsv))


def compare_http_eval(
    case: EvalCase,
    data: Optional[dict[str, Any]],
    error: Optional[Union[str, EvalError]],
    *,
    supported_nh_kinds: Optional[frozenset[str]] = None,
) -> tuple[str, str]:
    """Compare a Prometheus HTTP v1 API response payload against ``case``."""
    missing_nh = (
        case.required_native_histogram_kinds() - supported_nh_kinds
        if supported_nh_kinds is not None
        else frozenset()
    )
    if error:
        _, is_query_error = _extract_error(error)
        status, reason = _classify_error(case, error)
        if not is_query_error or status == "unsupported":
            return status, reason
        if missing_nh:
            return "unsupported", "native histogram selector is not supported"
        return status, reason
    if missing_nh:
        return "unsupported", "native histogram selector is not supported"
    if case.expect_fail:
        return "failed", "expected failure but ClickHouse succeeded"
    rows, parse_err = parse_http_result(data, case.kind)
    if parse_err is not None:
        return "failed", parse_err
    return _compare_rows(case, rows, check_histogram_support=True)


def case_set_sha256(eval_ids: list[str]) -> str:
    return hashlib.sha256("\n".join(sorted(eval_ids)).encode("utf-8")).hexdigest()


def empty_suite_record(upstream_sha: str, excluded_files: list[str]) -> dict[str, Any]:
    return {
        "passed": 0,
        "failed": 0,
        "unsupported": 0,
        "total": 0,
        "pct": 0.0,
        "breakdown": {},
        "upstream_sha": upstream_sha,
        "excluded_native_histogram": 0,
        "excluded_assertions": 0,
        "excluded_files": excluded_files,
    }


def update_suite_record(record: dict[str, Any], status: str, reason: str = "") -> None:
    if status == "passed":
        record["passed"] += 1
    elif status == "unsupported":
        record["unsupported"] += 1
        key = reason or "unsupported"
        record["breakdown"][key] = record["breakdown"].get(key, 0) + 1
    elif status == "excluded_native_histogram":
        record["excluded_native_histogram"] += 1
        return
    elif status == "excluded_assertion":
        record["excluded_assertions"] += 1
        return
    else:
        record["failed"] += 1
        key = reason or "failed"
        record["breakdown"][key] = record["breakdown"].get(key, 0) + 1
    total = record["passed"] + record["failed"] + record["unsupported"]
    record["total"] = total
    record["pct"] = round((record["passed"] / total * 100) if total else 0.0, 4)


def is_native_histogram_eval(case: EvalCase) -> bool:
    if (
        case.file_name in _NATIVE_HISTOGRAM_FILES
        or case.load_with_nhcb
        or case.native_histogram
    ):
        return True
    if not case.native_hist_series:
        return False
    try:
        selectors = parse_selectors(case.expr)
    except PromqltestParseError:
        return False
    return any(
        selector_matches(matchers, labels)
        for matchers in selectors
        for labels, *_ in case.native_hist_series
    )


def classify_eval(case: EvalCase) -> Optional[str]:
    reason = case.exclusion_reason()
    if reason in {
        "string_literal",
        "range_vector_instant",
        "expect_fail_diagnostic",
        "annotation_assertion",
        "start_timestamp",
        "stale_marker",
        "unverifiable_http_histogram",
    }:
        return "excluded_assertion"
    return None
