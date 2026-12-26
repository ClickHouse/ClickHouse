#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# A format version 1 snapshot may list its manifest files in `manifests` instead of pointing to a manifest list file.
# Such a list does not tell which snapshot added a manifest, so a stream cannot read the rows appended after a cursor from it.
# `data_iceberg/duckdb/data/persistent/iceberg_v1_deprecated/default/legacy_v1` is from duckdb/duckdb-iceberg at b57f45c2c789 (MIT License).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORK"
mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT

# The table `location` is relative, so the table is addressed relative to the directory that contains `data`.
LEGACY='data/persistent/iceberg_v1_deprecated/default/legacy_v1'
SRC="$CUR_DIR/data_iceberg/duckdb/$LEGACY"

FIRST_SNAPSHOT=2456114553637229296
SECOND_SNAPSHOT=2456114553637229297

# `v3.metadata.json` is `v2.metadata.json` with the current fields and a second `append` snapshot,
# which lists the manifest of the first one again, as a snapshot with `manifests` lists the manifests it inherits.
mkdir -p "$WORK/$LEGACY/metadata"
cp -r "$SRC/data" "$WORK/$LEGACY/"
cp "$SRC/metadata/d65f86b0-b799-467f-b1f4-9c697e4c4fc7-m0.avro" "$WORK/$LEGACY/metadata/"
python3 - "$SRC/metadata/v2.metadata.json" "$WORK/$LEGACY/metadata/v3.metadata.json" "$FIRST_SNAPSHOT" "$SECOND_SNAPSHOT" <<'EOF'
import copy, json, sys
m = json.load(open(sys.argv[1]))
first_id, second_id = int(sys.argv[3]), int(sys.argv[4])
m["current-schema-id"] = 0
m["schemas"] = [m["schema"]]
m["default-spec-id"] = 0
m["partition-specs"] = [{"spec-id": 0, "fields": m["partition-spec"]}]
m["default-sort-order-id"] = 0
m["sort-orders"] = [{"order-id": 0, "fields": []}]
first = m["snapshots"][0]
assert first["snapshot-id"] == first_id
second = copy.deepcopy(first)
second["snapshot-id"] = second_id
second["parent-snapshot-id"] = first_id
second["timestamp-ms"] = first["timestamp-ms"] + 1
m["snapshots"].append(second)
m["current-snapshot-id"] = second_id
m["last-updated-ms"] = second["timestamp-ms"]
m["refs"] = {"main": {"snapshot-id": second_id, "type": "branch"}}
m["snapshot-log"] = [{"timestamp-ms": s["timestamp-ms"], "snapshot-id": s["snapshot-id"]} for s in m["snapshots"]]
json.dump(m, open(sys.argv[2], "w"), indent=4)
EOF

run()
{
    (cd "$WORK" && $CLICKHOUSE_LOCAL --enable_streaming_queries=1 "$@" < /dev/null)
}

echo '--- without a cursor'
run -q "SELECT count() FROM icebergLocal('$LEGACY') STREAM BOUNDED UNORDERED"

echo '--- from the current snapshot'
run -q "SELECT count() FROM icebergLocal('$LEGACY') STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': $SECOND_SNAPSHOT}"

echo '--- from the first snapshot'
run -q "SELECT count() FROM icebergLocal('$LEGACY') STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': $FIRST_SNAPSHOT}" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
