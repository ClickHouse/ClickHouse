#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Iceberg writes.

# A mutation of a format-version 3 Iceberg table replaces the previous deletion vector of a data file, or its position
# delete files. The `total-files-size` of the snapshot must then contain only what the snapshot still references: the
# data files and position delete files with their file size, and the deletion vectors with the size of their blob
# (many vectors share one Puffin file), as the Iceberg reference implementation counts them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE_RELATIVE="lakehouses/${CLICKHOUSE_DATABASE}_v3_size_totals"
LAKE="${CLICKHOUSE_USER_FILES}/${LAKE_RELATIVE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

SETTINGS="--allow_insert_into_iceberg=1 --max_insert_threads=1 --max_threads=1"

latest_metadata()
{
    python3 - "$1/metadata" <<'PY'
import glob, os, re, sys
print(max(glob.glob(os.path.join(sys.argv[1], "v*.metadata.json")),
          key=lambda path: int(re.search(r"/v(\d+)\.metadata\.json$", path).group(1))))
PY
}

# Compares the `total-files-size` of the current snapshot with the content size of the live entries of its manifests.
check_size()
{
    local table="$1"
    local metadata
    metadata=$(latest_metadata "${LAKE}/${table}")
    local summary
    summary=$(python3 - "${metadata}" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    metadata = json.load(f)
snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
summary = snapshot["summary"]
print(snapshot["manifest-list"].rsplit("/", 1)[-1], summary["total-files-size"], summary.get("removed-files-size", "0"))
PY
)
    local manifest_list total removed
    read -r manifest_list total removed <<< "${summary}"
    local manifests
    manifests=$(${CLICKHOUSE_CLIENT} --query "
        SELECT replaceRegexpOne(manifest_path, '.*/', '')
        FROM file('${LAKE_RELATIVE}/${table}/metadata/${manifest_list}', 'Avro')")
    for manifest in ${manifests}; do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT status, data_file FROM file('${LAKE_RELATIVE}/${table}/metadata/${manifest}', 'Avro') FORMAT JSONEachRow"
    done | python3 -c '
import json, sys
total, removed = int(sys.argv[1]), int(sys.argv[2])
live = 0
for line in sys.stdin:
    entry = json.loads(line)
    if entry["status"] == 2:
        continue
    data_file = entry["data_file"]
    if data_file["file_format"].lower() == "puffin":
        live += int(data_file["content_size_in_bytes"])
    else:
        live += int(data_file["file_size_in_bytes"])
print("total-files-size matches the live content" if total == live else f"total-files-size={total}, live content={live}",
      "removes replaced deletes" if removed > 0 else "removes nothing", sep=", ")
' "${total}" "${removed}"
}

echo "-- repeated DELETEs of the same data file"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "
    CREATE TABLE t (k Int32) ENGINE = IcebergLocal('${LAKE}/t') SETTINGS iceberg_format_version = 3;
    INSERT INTO t SELECT number FROM numbers(10);
    DELETE FROM t WHERE k = 0;"
check_size t
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM t WHERE k = 1;"
check_size t
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM t WHERE k = 2;"
check_size t

echo "-- UPDATE"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "ALTER TABLE t UPDATE k = k + 100 WHERE k IN (3, 4) SETTINGS mutations_sync = 1;"
check_size t
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(k) FROM (SELECT k FROM icebergLocal('${LAKE}/t') ORDER BY k)"

echo "-- several deletion vectors in one Puffin file"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "
    CREATE TABLE p (k Int32, r String) ENGINE = IcebergLocal('${LAKE}/p') PARTITION BY (r) SETTINGS iceberg_format_version = 3;
    INSERT INTO p SELECT number, if(number % 2 = 0, 'even', 'odd') FROM numbers(20);
    DELETE FROM p WHERE k < 4;"
check_size p
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM p WHERE k IN (4, 5, 11);"
check_size p
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM p WHERE k = 12;"
check_size p

echo "-- position delete files of a table upgraded from format-version 2"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "
    CREATE TABLE u (k Int32) ENGINE = IcebergLocal('${LAKE}/u') SETTINGS iceberg_format_version = 2;
    INSERT INTO u SELECT number FROM numbers(10);
    DELETE FROM u WHERE k < 2;
    DELETE FROM u WHERE k = 9;"
check_size u
python3 - "$(latest_metadata "${LAKE}/u")" <<'PY'
import json, os, re, sys
path = sys.argv[1]
version = int(re.search(r"/v(\d+)\.metadata\.json$", path).group(1))
with open(path) as f:
    metadata = json.load(f)
metadata["format-version"] = 3
metadata["next-row-id"] = 0
with open(os.path.join(os.path.dirname(path), f"v{version + 1}.metadata.json"), "w") as f:
    json.dump(metadata, f, indent=4)
PY
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM u WHERE k = 5;"
check_size u
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM u WHERE k = 6;"
check_size u
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(k) FROM (SELECT k FROM icebergLocal('${LAKE}/u') ORDER BY k)"

rm -rf "${LAKE}"
