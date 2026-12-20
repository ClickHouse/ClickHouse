#!/usr/bin/env bash
# Tags: long, no-fasttest, no-msan
# Tag long: 100 reads of a 1003-column table; about 4 times slower with the thread fuzzer of the flaky check.
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.

# Once a delta-kernel expression visitor callback fails (here on an injected memory limit), the remaining
# callbacks of that expression must not run on its half-built lists and report a LOGICAL_ERROR.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$DIR"
mkdir -p "$DIR/t/_delta_log" "$DIR/t/p1=1/p2=2"

# Data columns c0 .. c{N-1} and cz; the partition columns p1 and p2 come after c{N-1} and cz.
N=1000
FILES=30
ITERATIONS=100

COLUMNS=$(python3 -c "print(', '.join([f'c{i} Nullable(String)' for i in range($N)] + ['cz Nullable(String)']))")
VALUES=$(python3 -c "print(', '.join([\"'v'\"] * ($N + 1)))")
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$DIR/t/p1=1/p2=2/f0.parquet', Parquet, '$COLUMNS') SELECT $VALUES"
for f in $(seq 1 $((FILES - 1))); do
    cp "$DIR/t/p1=1/p2=2/f0.parquet" "$DIR/t/p1=1/p2=2/f$f.parquet"
done

python3 - "$DIR/t" "$N" "$FILES" <<'EOF'
import json, os, sys

table_dir, n, files = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
field = lambda name, type_: {"name": name, "type": type_, "nullable": True, "metadata": {}}
fields = [field(f"c{i}", "string") for i in range(n)]
fields += [field("p1", "integer"), field("cz", "string"), field("p2", "integer")]
actions = [
    {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
    {"metaData": {"id": "00000000-0000-0000-0000-000000000001",
                  "format": {"provider": "parquet", "options": {}},
                  "schemaString": json.dumps({"type": "struct", "fields": fields}),
                  "partitionColumns": ["p1", "p2"],
                  "configuration": {},
                  "createdTime": 0}},
]
for f in range(files):
    path = f"p1=1/p2=2/f{f}.parquet"
    actions.append({"add": {
        "path": path, "partitionValues": {"p1": "1", "p2": "2"},
        "size": os.path.getsize(os.path.join(table_dir, path)),
        "modificationTime": 0, "dataChange": True}})
with open(os.path.join(table_dir, "_delta_log", "00000000000000000000.json"), "w") as log:
    for action in actions:
        log.write(json.dumps(action) + "\n")
EOF

$CLICKHOUSE_LOCAL -q "SELECT count(), any(p1), any(p2), any(cz) FROM deltaLakeLocal('$DIR/t')"

for _ in $(seq 1 "$ITERATIONS"); do
    echo "SELECT count(), any(p1), any(cz) FROM deltaLakeLocal('$DIR/t')
        SETTINGS memory_tracker_fault_probability = 0.00002, max_untracked_memory = 1 FORMAT Null;"
done > "$DIR/q.sql"
echo "SELECT 'alive';" >> "$DIR/q.sql"

# No read may log a LOGICAL_ERROR, and the process must survive.
$CLICKHOUSE_LOCAL --ignore-error --send_logs_level=error --queries-file "$DIR/q.sql" 2> "$DIR/stderr" < /dev/null
grep -c 'in list by id' "$DIR/stderr"
# Some faults (about 20 of 100 reads) must hit a visitor callback, or the check above proves nothing.
grep -c -m1 'visitorImpl.*fault injected' "$DIR/stderr"

# A failure while delta-kernel creates an expression list must not unwind into delta-kernel (it aborts the process).
$CLICKHOUSE_LOCAL --ignore-error --send_logs_level=error --query "
    SYSTEM ENABLE FAILPOINT delta_kernel_fail_expression_visitor_make_list;
    SELECT count() FROM deltaLakeLocal('$DIR/t') FORMAT Null;
    SELECT 'alive after makeNewList failure';" 2> "$DIR/stderr_make_list" < /dev/null
grep -c -m1 'Injecting fault for makeNewList' "$DIR/stderr_make_list"

rm -rf "$DIR"
