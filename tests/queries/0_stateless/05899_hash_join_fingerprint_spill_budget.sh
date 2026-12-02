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
prefix = "fp_budget_" + uuid.uuid4().hex
build, probe = prefix + "_build", prefix + "_probe"
build_rows, probe_rows = 131072, 4194304

settings = dict(
    join_algorithm="hash", hash_join_layout="serial", max_threads=1, max_insert_threads=1,
    max_block_size=build_rows, max_insert_block_size=build_rows, preferred_block_size_bytes=0,
    min_insert_block_size_bytes=0, min_insert_block_size_rows=0,
    max_bytes_ratio_before_external_join=0,
    grace_hash_join_initial_buckets=8, max_rows_in_join=0, max_bytes_in_join=0,
    enable_parallel_replicas=0, serialize_query_plan=0, query_plan_join_swap_table=0,
    query_plan_optimize_join_order_limit=1, query_plan_optimize_join_order_randomize=0,
    query_plan_convert_join_to_in=0, enable_join_runtime_filters=0,
    enable_join_fixed_hash_table_conversion=0, enable_hash_join_row_store=0,
    collect_hash_table_stats_during_joins=0, any_join_distinct_right_table_keys=0, use_query_cache=0,
    log_queries=1, log_queries_probability=1, log_queries_min_query_duration_ms=0,
    log_queries_min_type="QUERY_FINISH", log_query_plans=1, log_query_plans_probability=1, log_profile_events=1,
)


def query(sql, **overrides):
    args = [f"--{key}={value}" for key, value in {**settings, **overrides}.items()]
    return subprocess.check_output(client + args + ["--format=TabSeparatedRaw", "--query", sql], text=True).strip()


def run(label, budget, mode=4, **overrides):
    query_id = prefix + "_" + label
    answer = query(f"SELECT count(), sum(b.v) FROM {probe} AS p ALL INNER JOIN {build} AS b USING (k)",
                   query_id=query_id, max_bytes_before_external_join=budget, experimental_join_fingerprint_mode=mode, **overrides)
    assert answer == "1\t18", (label, answer)
    query("SYSTEM FLUSH LOGS query_log")
    result = query(f"""
        SELECT toJSONString(ProfileEvents), toJSONString(query_plan) FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id = '{query_id}'""")
    events, plan = map(json.loads, result.split("\t"))
    join, = [node for node in plan["Nodes"] if node["NodeType"] == "Join"]
    return {key: int(value) for key, value in events.items()}, join


try:
    arm = query("SELECT lower(value) FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR'") in ("arm64", "aarch64")
    query(f"CREATE TABLE {build} (k UInt64, v UInt64) ENGINE = Memory")
    query(f"CREATE TABLE {probe} (k UInt64) ENGINE = Memory")
    # Insert the entire build in one block so the wrapper decides whether to spill at build completion.
    query(f"INSERT INTO {build} SELECT number, number + 1 FROM numbers({build_rows})")
    query(f"INSERT INTO {probe} SELECT if(number = {probe_rows - 1}, 17, number + {build_rows}) FROM numbers({probe_rows})")

    ample = 1 << 30
    _, ordinary = run("ordinary", ample, mode=0)
    build_bytes = int(ordinary["Statistics"]["HashTable"]["Memory"])
    assert build_bytes > build_rows, ordinary
    # Leave space for the ordinary table, but less than one byte per occupied slot.
    tight = build_bytes + build_rows // 2
    for label, budget, fits in (("ample", ample, True), ("tight", tight, False)):
        events, _ = run(label, budget)
        assert events.get("JoinSpillingHashJoinSwitchedToGraceJoin", 0) == 0, (label, events)
        assert events.get("JoinSpillingHashJoinSwitchedToMergeJoin", 0) == 0, (label, events)
        assert events.get("HashJoinAutoFingerprintProbeEstimate", 0) == (probe_rows if arm else 0), (label, events)
        assert (events.get("HashJoinAutoFingerprintInitialSampleRows", 0) > 0) == arm, (label, events)
        assert events.get("HashJoinFingerprintTables", 0) == int(arm and fits), (label, events)
        assert events.get("HashJoinAutoFingerprintSelected", 0) == int(arm and fits), (label, events)

    # The result limit suppresses the estimate. The aggregate still consumes every probe row.
    # Late selection must respect the same memory budget as selection using an estimate.
    for label, budget, fits in (("limited_ample", ample, True), ("limited_tight", tight, False)):
        limited, _ = run(label, budget, max_result_rows=1, result_overflow_mode="break")
        assert limited.get("HashJoinAutoFingerprintCandidates", 0) == 1, (label, limited)
        assert limited.get("HashJoinAutoFingerprintProbeEstimate", 0) == 0, (label, limited)
        assert limited.get("JoinProbeTableRowCount", 0) == probe_rows, (label, limited)
        assert limited.get("HashJoinAutoFingerprintLateSelected", 0) == int(arm and fits), (label, limited)
        assert limited.get("HashJoinFingerprintTables", 0) == int(arm and fits), (label, limited)

    spilled, _ = run("spill", build_bytes // 2)
    assert spilled.get("JoinSpillingHashJoinSwitchedToGraceJoin", 0) == 1, spilled
    assert spilled.get("HashJoinAutoFingerprintProbeEstimate", 0) == 0, spilled
    assert spilled.get("HashJoinAutoFingerprintInitialSampleRows", 0) == 0, spilled
    assert spilled.get("HashJoinFingerprintTables", 0) == 0, spilled
    print("retained and spilled joins respected the fingerprint budget")
finally:
    query(f"DROP TABLE IF EXISTS {probe}")
    query(f"DROP TABLE IF EXISTS {build}")
PY
