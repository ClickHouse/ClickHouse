#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Iceberg writes.

# Iceberg allows promoting `date` to `timestamp` or `timestamp_ns` since format version 3,
# so a table of an earlier version does not read a data file written before such a change.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_date_promotion_below_format_version_3"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

# A new metadata version of the table $1 that declares the format version $2, the snapshots left untouched.
# With $3 and $4 it also gets a new current schema, where the type at the path $3 in the fields is $4.
add_metadata()
{
    python3 - "$@" <<'PY'
import copy, glob, json, os, re, sys
metadata_dir = os.path.join(sys.argv[1], "metadata")
latest = max(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")),
             key=lambda path: int(re.search(r"/v(\d+)\.metadata\.json$", path).group(1)))
number = int(re.search(r"/v(\d+)\.metadata\.json$", latest).group(1))
with open(latest) as f:
    metadata = json.load(f)
metadata["format-version"] = int(sys.argv[2])
if metadata["format-version"] == 3:
    metadata.setdefault("next-row-id", 0)
if len(sys.argv) > 3:
    schema = copy.deepcopy(metadata["schemas"][0])
    schema["schema-id"] = 1
    holder = schema["fields"]
    keys = [int(key) if key.isdigit() else key for key in sys.argv[3].split("/")]
    for key in keys[:-1]:
        holder = holder[key]
    holder[keys[-1]] = sys.argv[4]
    metadata["schemas"].append(schema)
    metadata["current-schema-id"] = 1
with open(os.path.join(metadata_dir, f"v{number + 1}.metadata.json"), "w") as f:
    json.dump(metadata, f, indent=4)
PY
}

expect_rejected()
{
    error=$(${CLICKHOUSE_CLIENT} --query "$1" 2>&1)
    if grep -q -F 'ICEBERG_SPECIFICATION_VIOLATION' <<< "$error" \
        && grep -q -F "Iceberg allows this promotion since format version 3" <<< "$error"; then
        echo 'rejected'
    else
        echo 'not rejected'
    fi
}

echo "date to timestamp"
T1="${LAKE}/top"
${CLICKHOUSE_CLIENT} --query "
    SET allow_insert_into_iceberg = 1;
    CREATE TABLE t_top (id Int32, d Date32) ENGINE = IcebergLocal('${T1}');
    INSERT INTO t_top VALUES (1, '2020-01-02');
"
add_metadata "${T1}" 2 "1/type" "timestamp"
expect_rejected "SELECT d FROM t_top"
expect_rejected "SELECT d FROM icebergLocal('${T1}')"
expect_rejected "SELECT d FROM icebergLocalCluster('test_cluster_two_shards_localhost', '${T1}')"
expect_rejected "ALTER TABLE t_top DELETE WHERE id = 1 SETTINGS allow_insert_into_iceberg = 1"

# The format version is the one of the metadata file that the query reads, not the one the table was opened with.
echo "the same table upgraded to version 3 by another writer"
add_metadata "${T1}" 3
${CLICKHOUSE_CLIENT} --query "SELECT id, toDate(d) FROM t_top"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_top"

# A table of version 2 still reads a data file written before another change of its schema.
echo "a column added in version 2"
T4="${LAKE}/added"
${CLICKHOUSE_CLIENT} --query "
    SET allow_insert_into_iceberg = 1;
    CREATE TABLE t_added (id Int32, d Date32) ENGINE = IcebergLocal('${T4}');
    INSERT INTO t_added VALUES (1, '2020-01-02');
    ALTER TABLE t_added ADD COLUMN extra Nullable(Int32);
    SELECT * FROM t_added;
    DROP TABLE t_added;
"

echo "date to timestamp_ns in a struct"
T2="${LAKE}/nested"
${CLICKHOUSE_CLIENT} --query "
    SET allow_insert_into_iceberg = 1;
    CREATE TABLE t_nested (s Tuple(d Date32)) ENGINE = IcebergLocal('${T2}');
    INSERT INTO t_nested VALUES (tuple('2020-01-02'));
    DROP TABLE t_nested;
"
add_metadata "${T2}" 2 "0/type/fields/0/type" "timestamp_ns"
expect_rejected "SELECT s FROM icebergLocal('${T2}')"

rm -rf "${LAKE}"
