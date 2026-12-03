#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

python3 - <<'PY'
import json
import os
import shlex
import subprocess
import uuid

client = shlex.split(os.environ["CLICKHOUSE_CLIENT"])
prefix = "fp_numeric_" + uuid.uuid4().hex
probe, build = prefix + "_p", prefix + "_b"
build_keys, probe_rows = 2048, 131072
settings = dict(
    enable_parallel_replicas=0, serialize_query_plan=0, join_algorithm="hash", hash_join_layout="serial",
    max_threads=1, max_block_size=65536, preferred_block_size_bytes=0,
    query_plan_join_swap_table=0, query_plan_optimize_join_order_limit=1, query_plan_optimize_join_order_randomize=0,
    query_plan_convert_join_to_in=0, query_plan_join_shard_by_pk_ranges=0,
    enable_join_runtime_filters=0, enable_join_fixed_hash_table_conversion=0, enable_join_key_only_hash_tables=1,
    max_bytes_ratio_before_external_join=0, max_bytes_before_external_join=0, any_join_distinct_right_table_keys=0,
    join_use_nulls=0, use_query_cache=0, aggregate_functions_null_for_empty=0, collect_hash_table_stats_during_joins=0,
    log_queries=1, log_profile_events=1, log_queries_probability=1, log_queries_min_query_duration_ms=0,
    log_queries_min_type="QUERY_FINISH",
)
query_args = client + [f"--{k}={v}" for k, v in settings.items()] + ["--format=TabSeparatedRaw"]


def query(sql, *args):
    return subprocess.check_output([*query_args, *args, "--query", sql], text=True).strip()


def expected(strictness, side, nullable):
    # SQL equality skips NULL on either side. A quarter of the build keys have two distinct payloads.
    right = {code: [2 * (code + 1) + i for i in range(1 + (code % 4 == 0))] for code in range(build_keys)}
    right_ids = {v for values in right.values() for v in values} | {999999}
    hits = {
        i + 1: (i // 32) % (build_keys // 2)
        for i in range(0, probe_rows, 32) if not (nullable and i % 17 == 1)
    }
    matched = set(hits.values())
    matched_right = {v for code in matched for v in right[code]}
    total_left = probe_rows * (probe_rows + 1) // 2
    if strictness in ("SEMI", "ANTI"):
        if side == "LEFT":
            return (len(hits), sum(hits)) if strictness == "SEMI" else (probe_rows - len(hits), total_left - sum(hits))
        ids = matched_right if strictness == "SEMI" else right_ids - matched_right
        return len(ids), sum(ids)
    if strictness == "ANY":
        # Either representative of a duplicate is valid. Project its shared code on the non-preserved side.
        if side == "INNER":
            total = sum(code + 1 for code in matched)
            return len(matched), total, total
        if side == "LEFT":
            return probe_rows, total_left, sum(code + 1 for code in hits.values())
        return len(right_ids), sum((code + 1) * len(right[code]) for code in matched), sum(right_ids)
    count = sum(len(right[code]) for code in hits.values())
    left_sum = sum(lid * len(right[code]) for lid, code in hits.items())
    right_sum = sum(sum(right[code]) for code in hits.values())
    if side in ("LEFT", "FULL"):
        count += probe_rows - len(hits)
        left_sum += total_left - sum(hits)
    if side in ("RIGHT", "FULL"):
        count += len(right_ids - matched_right)
        right_sum += sum(right_ids - matched_right)
    return count, left_sum, right_sum


def payload(strictness, side):
    if strictness in ("SEMI", "ANTI"):
        return "sum(l.id)" if side == "LEFT" else "sum(r.id)"
    left = "l.code" if strictness == "ANY" and side in ("INNER", "RIGHT") else "l.id"
    right = "r.code" if strictness == "ANY" and side in ("INNER", "LEFT") else "r.id"
    return f"sum({left}),sum({right})"


shapes = [("ALL", s) for s in ("INNER", "LEFT", "RIGHT", "FULL")]
shapes += [("ANY", s) for s in ("INNER", "LEFT", "RIGHT")]
shapes += [(s, side) for s in ("SEMI", "ANTI") for side in ("LEFT", "RIGHT")]
keys = "u32 UInt32, i32 Nullable(Int32), u64 UInt64, i64 Nullable(Int64)"
# Both multipliers are odd and preserve distinctness modulo their key width, including zero.
columns = """toUInt32(raw * 2654435761), if(skip, NULL, toInt32(raw * 2654435761)),
             raw * toUInt64(11400714819323198485), if(skip, NULL, toInt64(raw * toUInt64(11400714819323198485)))"""
try:
    for name in (probe, build):
        query(f"CREATE TABLE {name} ({keys}, code UInt64, id UInt64) ENGINE=Memory")
    query(f"""INSERT INTO {build} WITH number AS raw, 0 AS skip
              SELECT {columns}, number + 1, 2 * (number + 1) + copy FROM numbers({build_keys})
              ARRAY JOIN range(1 + (number % 4 = 0)) AS copy""")
    query(f"""INSERT INTO {build} WITH toUInt64({build_keys + probe_rows + 1}) AS raw, 1 AS skip
              SELECT {columns}, 999999, 999999""")
    query(f"""INSERT INTO {probe}
              WITH if(number % 32 = 0, intDiv(number, 32) % {build_keys // 2}, {build_keys} + number + 1) AS raw,
                   number % 17 = 1 AS skip
              SELECT {columns}, raw + 1, number + 1 FROM numbers({probe_rows})""")
    processor = query("SELECT lower(value) FROM system.build_options WHERE name='SYSTEM_PROCESSOR'")
    assert processor
    arm = processor in ("aarch64", "arm64")
    cases = {}
    for key in ("i32", "u32", "i64", "u64"):
        nullable = key in ("i32", "i64")
        for strictness, side in (shapes if key == "i32" else [("ALL", "INNER")]):
            sql = (f"SELECT count(),{payload(strictness, side)} FROM {probe} l {strictness} {side} JOIN {build} r "
                   f"ON l.{key}=r.{key}")
            result = expected(strictness, side, nullable)
            for mode in (0, 2, 4):
                qid = f"{prefix}_{key}_{strictness}_{side}_{mode}"
                actual = tuple(map(int, query(sql, f"--query_id={qid}", f"--experimental_join_fingerprint_mode={mode}").split("\t")))
                assert actual == result, (qid, actual, result)
                cases[qid] = (mode, nullable)

    query("SYSTEM FLUSH LOGS query_log")
    records = query(f"""SELECT query_id, toJSONString(ProfileEvents) FROM system.query_log
                        WHERE current_database = currentDatabase() AND type = 'QueryFinish'
                          AND startsWith(query_id, '{prefix}')""")
    for line in records.splitlines():
        qid, raw = line.split("\t")
        mode, nullable = cases.pop(qid)
        events = json.loads(raw)
        indexed = mode == 2 or (mode == 4 and arm)
        assert events.get("HashJoinFingerprintSIMDTables", 0) == int(indexed), (qid, events)
        expected_keys = build_keys + int(not nullable)
        assert events.get("HashJoinFingerprintRows", 0) == int(indexed) * expected_keys, (qid, events)
        assert events.get("HashJoinAutoFingerprintSelected", 0) == int(mode == 4 and arm), (qid, events)
        if mode == 4 and arm:
            sampled = events["HashJoinAutoFingerprintInitialSampleRows"]
            assert (0 < sampled < 4096 if nullable else sampled == 4096), (qid, events)
            assert events.get("HashJoinAutoFingerprintDisabled", 0) == 0, (qid, events)
    assert not cases, cases
    print("numeric keys and all serial join shapes")
finally:
    query(f"DROP TABLE IF EXISTS {probe}")
    query(f"DROP TABLE IF EXISTS {build}")
PY
