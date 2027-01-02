#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so `DeltaLakeLocal` is absent.

# The statistics and partition values of a Delta table have the types of its Delta fields. When a column is declared
# with another type, a comparison with it must not skip a file or fail. Every condition below is true for one row.
# Each case prints the count with the engine predicate, the count over a full scan, and the number of scanned files.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

ROOT="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta_declared_type"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"

STRUCTURE="s String, i Int32, neg Int32, b Bool, ts DateTime64(6, \\'UTC\\'), d Date32, old Date32, t Tuple(x String, i Int32)"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${ROOT}/f0.parquet', Parquet, '${STRUCTURE}')
        SELECT 'x', 7, -1, true, '2026-01-01 12:00:00', '2026-01-01', '1960-01-01', ('x', 7);
    INSERT INTO FUNCTION file('${ROOT}/f1.parquet', Parquet, '${STRUCTURE}')
        SELECT 'y', 9, 1, false, '2026-02-01 12:00:00', '2026-02-01', '2026-02-01', ('y', 9);
" < /dev/null

# A hand-written Delta log, because ClickHouse's Delta writer emits no per-column stats. `p`, `q` and `r` are partition columns.
python3 - "${ROOT}" <<'EOF'
import json, os, sys

root = sys.argv[1]


def struct(**fields):
    return {
        "type": "struct",
        "fields": [{"name": name, "type": type_, "nullable": True, "metadata": {}} for name, type_ in fields.items()],
    }


schema = struct(
    s="string", i="integer", neg="integer", b="boolean", ts="timestamp", d="date", old="date",
    t=struct(x="string", i="integer"), p="string", q="integer", r="boolean",
)
rows = [
    {"s": "x", "i": 7, "neg": -1, "b": True, "ts": "2026-01-01T12:00:00.000Z", "d": "2026-01-01", "old": "1960-01-01", "t": {"x": "x", "i": 7}},
    {"s": "y", "i": 9, "neg": 1, "b": False, "ts": "2026-02-01T12:00:00.000Z", "d": "2026-02-01", "old": "2026-02-01", "t": {"x": "y", "i": 9}},
]
actions = [
    {"protocol": {"minReaderVersion": 1, "minWriterVersion": 4}},
    {"metaData": {
        "id": "declared", "format": {"provider": "parquet", "options": {}}, "schemaString": json.dumps(schema),
        "partitionColumns": ["p", "q", "r"], "configuration": {"delta.enableChangeDataFeed": "true"},
    }},
]
for number, row in enumerate(rows):
    path = f"f{number}.parquet"
    null_count = {name: {"x": 0, "i": 0} if name == "t" else 0 for name in row}
    actions.append({"add": {
        "path": path, "partitionValues": {"p": row["s"], "q": ["7", "0"][number], "r": ["true", "false"][number]},
        "size": os.path.getsize(os.path.join(root, path)),
        "modificationTime": 0, "dataChange": True,
        "stats": json.dumps({"numRecords": 1, "minValues": row, "maxValues": row, "nullCount": null_count}),
    }})
os.makedirs(os.path.join(root, "_delta_log"))
with open(os.path.join(root, "_delta_log", "00000000000000000000.json"), "w") as log:
    log.writelines(json.dumps(action) + "\n" for action in actions)
EOF

queries=""
number=0
# check <table> <condition> [<settings>]
check() {
    local settings="${3:+ SETTINGS $3}"
    number=$((number + 1))
    queries+="
    INSERT INTO with_predicate SELECT ${number}, '$1', '${2//\'/\\\'}${settings//\'/\\\'}', queryID(), count() FROM $1 WHERE $2${settings};
    INSERT INTO full_scan SELECT ${number}, countIf($2) FROM $1${settings};"
}

# Read with the Delta types, and a Delta `date` as `Date`: one of the two files is skipped.
check same "s = 'x'"
check same "i = 7"
check same "d = '2026-01-01'"
check same "t.x = 'x'"
check same "p = 'x'"
check same "NOT r"

# `delta-kernel` negates only a `boolean`.
check same "NOT q"

# Read with other types.
check other "s = 'x'"
check other "i = 7"
check other "neg > 100"
check other "b = 1"
check other "toDate(ts) < '2026-01-15'"
check other "t.x = 'x'"
check other "t.i = 7"
check other "p = 'x'"
check other "NOT q"
check other "s = 'x'" "delta_lake_snapshot_start_version = 0"
check other "i = 7" "delta_lake_snapshot_start_version = 0"

# The table reads the day 1960-01-01 as 1970-01-01.
check saturated "old = '1970-01-01'"
check saturated "old = '2026-02-01'"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE with_predicate (number UInt8, table String, condition String, query_id String, n UInt64) ENGINE = Memory;
    CREATE TABLE full_scan (number UInt8, n UInt64) ENGINE = Memory;
    CREATE TABLE same (s String, i Int32, d Date, t Tuple(x String, i Int32), p String, q Int32, r Bool)
        ENGINE = DeltaLakeLocal('${ROOT}', Parquet);
    CREATE TABLE other (s FixedString(2), i Int64, neg UInt16, b UInt8, ts Date32, t Tuple(x FixedString(2), i Int64), p FixedString(2), q Bool)
        ENGINE = DeltaLakeLocal('${ROOT}', Parquet);
    CREATE TABLE saturated (old Date)
        ENGINE = DeltaLakeLocal('${ROOT}', Parquet) SETTINGS date_time_overflow_behavior = 'saturate';

    -- Only delta-kernel may skip files here.
    SET delta_lake_throw_on_engine_predicate_error = 1, input_format_parquet_filter_push_down = 0,
        optimize_move_to_prewhere = 0, convert_query_to_cnf = 0, log_queries = 1;
    ${queries}

    SYSTEM FLUSH LOGS query_log;
    SELECT table, condition, with_predicate.n, full_scan.n, ProfileEvents['DeltaLakeScannedFiles']
    FROM with_predicate
    JOIN full_scan USING (number)
    JOIN system.query_log AS query_log ON query_log.query_id = with_predicate.query_id
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    ORDER BY number FORMAT TSVRaw;

    DROP TABLE with_predicate;
    DROP TABLE full_scan;
    DROP TABLE same;
    DROP TABLE other;
    DROP TABLE saturated;
" < /dev/null
