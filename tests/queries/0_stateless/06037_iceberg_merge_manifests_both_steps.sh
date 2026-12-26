#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# An INSERT into an Iceberg table merges manifests in two steps: its new manifest of a partition takes over the manifests
# of the same partition, and the small data manifests that are left are merged across partitions. A manifest taken over by
# the first step must not be merged by the second one as well, or its data files would be listed twice.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

T="t_${CLICKHOUSE_DATABASE}_${RANDOM}_both_steps"

trap 'rm -rf "${USER_FILES_PATH:?}/${T}"' EXIT

# Prints a field of the latest metadata file of the table: `manifest_list` of the current snapshot,
# or `snapshot <sequence number>` for the id of the snapshot with that sequence number.
metadata()
{
    python3 - "${USER_FILES_PATH}/${T}/metadata" "$@" <<'PY'
import glob, json, os, re, sys
directory = sys.argv[1]
latest = max(glob.glob(os.path.join(directory, "*.metadata.json")), key=lambda p: int(re.search(r"v(\d+)[^/]*\.metadata\.json$", p).group(1)))
meta = json.load(open(latest))
if sys.argv[2] == "manifest_list":
    snapshot = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    path = snapshot["manifest-list"]
    if path.startswith("file://"):
        path = path[len("file://"):]
    print(path)
elif sys.argv[2] == "snapshot":
    print(next(s["snapshot-id"] for s in meta["snapshots"] if s["sequence-number"] == int(sys.argv[3])))
PY
}

# The manifests of the current manifest list: the added and existing data files each of them lists.
manifests()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT added_files_count, existing_files_count
        FROM file('$(metadata manifest_list)', 'Avro')
        ORDER BY ALL"
}

# Both steps merge as soon as they can.
MERGE_CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_insert_manifest_min_count_to_merge=2 --iceberg_manifest_min_count_to_compact=2"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${T} (p Int32, v Int32) ENGINE = IcebergLocal('${USER_FILES_PATH}/${T}/', 'Parquet') PARTITION BY (p)"

echo "--- the setting disables both steps"
${MERGE_CLIENT} --iceberg_insert_merge_manifests=0 -m --query "
    INSERT INTO ${T} VALUES (1, 1);
    INSERT INTO ${T} VALUES (2, 2);
    INSERT INTO ${T} VALUES (3, 3);"
manifests

echo "--- both steps in one insert"
# The new manifest of partition 3 takes over the manifest of insert 3, and the manifests of inserts 1 and 2 are merged
# into one manifest spanning partitions 1 and 2.
${MERGE_CLIENT} --query "INSERT INTO ${T} VALUES (3, 4)"
manifests
${CLICKHOUSE_CLIENT} --query "SELECT p, count(), sum(v) FROM ${T} GROUP BY p ORDER BY p"
${CLICKHOUSE_CLIENT} --query "SELECT p, v FROM ${T} WHERE p = 3 ORDER BY v"
# The snapshot before the merges still sees its own manifests.
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(v) FROM ${T} SETTINGS iceberg_snapshot_id = $(metadata snapshot 3)"

echo "--- the next insert merges the manifests of both steps"
# The manifest of partition 4 has nothing to take over; the two manifests of the previous insert are small and are merged.
${MERGE_CLIENT} --query "INSERT INTO ${T} VALUES (4, 5)"
manifests
${CLICKHOUSE_CLIENT} --query "SELECT p, count(), sum(v) FROM ${T} GROUP BY p ORDER BY p"

echo "--- DROP PARTITION"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${T} DROP PARTITION 3"
manifests
${CLICKHOUSE_CLIENT} --query "SELECT p, count(), sum(v) FROM ${T} GROUP BY p ORDER BY p"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${T}"
