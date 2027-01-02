#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan
#
# A filter on a Delta Lake column whose name has a dot, or on a subcolumn that is not a Delta field, returns the same
# rows as without the engine predicate, and a filter on a nested field without dots in its names still skips files.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$DIR"
mkdir -p "$DIR/_delta_log"

# Data files use the physical names. The two files have disjoint values, so a skipped file is visible.
STRUCTURE='`c-id` Int32, `c-a` Tuple(`c-a-b` Nullable(Int32)), `c-ab` Nullable(Int32), `c-xy` Nullable(Int32),
    `c-d` Tuple(`c-d-xy` Nullable(Int32), `c-d-x` Tuple(`c-d-x-y` Nullable(Int32))),
    `c-s` Tuple(`c-s-x` Nullable(Int32)), `c-fg` Nullable(Bool),
    `c-pq` Tuple(`c-pq-r` Nullable(Int32))'
$CLICKHOUSE_LOCAL -q "
INSERT INTO FUNCTION file('$DIR/lo.parquet', Parquet, '$STRUCTURE')
    VALUES (1, (1), 100, 10, (20, (1)), (30), true, (40)), (2, (2), 101, 11, (21, (2)), (31), true, (41));
INSERT INTO FUNCTION file('$DIR/hi.parquet', Parquet, '$STRUCTURE')
    VALUES (3, (3), 300, 12, (22, (3)), (32), false, (42)), (4, (4), 301, 13, (23, (4)), (33), false, (43));
"

python3 - "$DIR" <<'EOF'
import json, os, sys

directory = sys.argv[1]

def field(name, type_, id_, physical):
    return {"name": name, "type": type_, "nullable": True,
            "metadata": {"delta.columnMapping.id": id_, "delta.columnMapping.physicalName": physical}}

def struct(*fields):
    return {"type": "struct", "fields": list(fields)}

# `a.b` is a column and also the path of the field `b` of the struct `a`, and `d` has the same pair of `x.y` and `x`.
# `x.y` and `f.g` are only columns, `s.x` is a nested field without dots in its names, and the struct `p.q` has a field `r`.
schema = struct(
    field("id", "integer", 1, "c-id"),
    field("a", struct(field("b", "integer", 3, "c-a-b")), 2, "c-a"),
    field("a.b", "integer", 4, "c-ab"),
    field("x.y", "integer", 5, "c-xy"),
    field("d", struct(field("x.y", "integer", 7, "c-d-xy"),
                      field("x", struct(field("y", "integer", 9, "c-d-x-y")), 8, "c-d-x")), 6, "c-d"),
    field("s", struct(field("x", "integer", 11, "c-s-x")), 10, "c-s"),
    field("f.g", "boolean", 12, "c-fg"),
    field("p.q", struct(field("r", "integer", 14, "c-pq-r")), 13, "c-pq"),
)

def values(id_, a_b, ab, xy, d_xy, d_x_y, s_x, p_q_r):
    return {"c-id": id_, "c-a": {"c-a-b": a_b}, "c-ab": ab, "c-xy": xy, "c-d": {"c-d-xy": d_xy, "c-d-x": {"c-d-x-y": d_x_y}},
            "c-s": {"c-s-x": s_x}, "c-pq": {"c-pq-r": p_q_r}}

def zeros(stats):
    return {k: zeros(v) if isinstance(v, dict) else 0 for k, v in stats.items()}

def add(path, min_values, max_values):
    stats = {"numRecords": 2, "minValues": min_values, "maxValues": max_values, "nullCount": zeros(min_values)}
    return {"add": {"path": path, "partitionValues": {}, "size": os.path.getsize(os.path.join(directory, path)),
                    "modificationTime": 1700000000000, "dataChange": True, "stats": json.dumps(stats)}}

actions = [
    {"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}},
    {"metaData": {"id": "t", "format": {"provider": "parquet", "options": {}}, "schemaString": json.dumps(schema),
                  "partitionColumns": [], "createdTime": 1700000000000,
                  "configuration": {"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "14"}}},
    add("lo.parquet", values(1, 1, 100, 10, 20, 1, 30, 40), values(2, 2, 101, 11, 21, 2, 31, 41)),
    add("hi.parquet", values(3, 3, 300, 12, 22, 3, 32, 42), values(4, 4, 301, 13, 23, 4, 33, 43)),
]
with open(os.path.join(directory, "_delta_log", "00000000000000000000.json"), "w") as log:
    for action in actions:
        log.write(json.dumps(action) + "\n")
EOF

# Prints the matching ids and the number of data files read.
check() {
    echo "$1"
    $CLICKHOUSE_LOCAL -q "
        SELECT id FROM deltaLakeLocal('$DIR') WHERE $1 ORDER BY id;
        SELECT 'files: ' || toString(sumIf(value, event = 'DeltaLakeScannedFiles')) FROM system.events;"
}

check '`a.b` = 100'
check '`a.b` >= 100'
check '`x.y` = 12'
check 'd.`x.y` = 21'
check 'NOT `f.g`'
check 's.x.null = 0'
check 's.x = 32'
check 's.x = 32 AND `a.b` = 300'
check '`p.q`.r = 42'

rm -rf "$DIR"
