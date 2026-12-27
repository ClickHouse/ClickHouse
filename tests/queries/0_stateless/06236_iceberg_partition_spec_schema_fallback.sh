#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Iceberg writes.

# A partition field names its source column by `source-id`, a field id of a schema of the table
# (https://iceberg.apache.org/spec/#partition-specs), and a partition spec outlives the schema its data files
# were written with. So a reader derives the types of the partition values from the schema of the data files,
# then from the current schema, then from any other schema of the table, and may only reject the spec when no
# schema of the table defines its source columns (`Iceberg::PartitionSpecResolver::resolve`). Here none does,
# so a `DELETE` has to be rejected: it could not give its deletion vectors a typed partition value.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_partition_spec_schema_fallback"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 --max_threads=1 --query "
    CREATE TABLE t (k Int32, p String) ENGINE = IcebergLocal('${LAKE}/t') PARTITION BY (p)
        SETTINGS iceberg_format_version = 3;
    INSERT INTO t SELECT number, 'first' FROM numbers(2);"

# Writes the next metadata file, in which the partition field of the data files names a column id that no
# schema of the table defines. Three schemas are kept, so that the search for it covers the schema of the data
# files (0), the current schema and a third one. The data files keep spec 0; new writes get the empty spec 1,
# so that the partition key of the table itself does not name the unknown column either.
python3 - "${LAKE}/t/metadata" <<'PY'
import glob, json, os, re, sys
directory = sys.argv[1]
version = lambda path: int(re.search(r"/v(\d+)\.metadata\.json$", path).group(1))
path = max(glob.glob(os.path.join(directory, "v*.metadata.json")), key=version)
with open(path) as f:
    metadata = json.load(f)
schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
metadata["schemas"] += [dict(schema, **{"schema-id": 1}), dict(schema, **{"schema-id": 2})]
metadata["current-schema-id"] = 1
metadata["partition-specs"][0]["fields"][0]["source-id"] = 99
metadata["partition-specs"].append({"spec-id": 1, "fields": []})
metadata["default-spec-id"] = 1
with open(os.path.join(directory, f"v{version(path) + 1}.metadata.json"), "w") as f:
    json.dump(metadata, f, indent=4)
PY

echo "-- a partition source column that no schema of the table defines"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_threads=1 --iceberg_metadata_staleness_ms=0 --query "
    CREATE TABLE t_evolved ENGINE = IcebergLocal('${LAKE}/t');
    DELETE FROM t_evolved WHERE k = 0 SETTINGS mutations_sync = 1;" 2>&1 \
    | grep -oF 'ICEBERG_SPECIFICATION_VIOLATION' | head -n1

echo "-- the rejected mutation kept every row"
${CLICKHOUSE_CLIENT} --max_threads=1 --iceberg_metadata_staleness_ms=0 --query "
    SELECT count(), groupArray(k), groupArray(p) FROM (SELECT k, p FROM t_evolved ORDER BY k)"

rm -rf "${LAKE}"
