#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `IcebergLocal` needs the USE_AVRO build option.

# Iceberg v3 allows promoting `date` to `timestamp`, also inside a struct, a list and a map.
# ClickHouse writes the table, then a schema with the promoted types is added to the metadata by hand,
# as an engine that writes this promotion adds it. The data file written before keeps its `date` values.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE_PATH="${TABLE_DIR}/t/"
rm -rf "${TABLE_DIR}"
mkdir -p "${TABLE_PATH}"
trap 'rm -rf "${TABLE_DIR}"' EXIT

# A `timestamp` is written and shown in the session time zone.
LOCAL="${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 --session_timezone=UTC"

${LOCAL} --query "
    CREATE TABLE t (id Int32, d Date32, old_name Date32, ns Nullable(Date32), st Tuple(x Date32, y Int32), arr Array(Date32), mp Map(String, Date32))
        ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_format_version = 3;
    INSERT INTO t VALUES
        (1, '1995-01-20', '1995-01-20', '1995-01-20', ('1995-01-20', 10), ['1995-01-20'], {'k': '1995-01-20'}),
        (2, '2024-06-15', '2024-06-15', NULL, ('2024-06-15', 20), [], {});
"

python3 - "${TABLE_PATH}metadata" <<'PYTHON'
import copy, glob, json, os, re, sys

metadata_dir = sys.argv[1]
version = lambda path: int(re.search(r"v(\d+)\.metadata\.json$", path).group(1))
latest = max(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")), key=version)
with open(latest) as f:
    metadata = json.load(f)

schema = copy.deepcopy(metadata["schemas"][0])
schema["schema-id"] = 1
fields = {field["name"]: field for field in schema["fields"]}
fields["d"]["type"] = "timestamp"
fields["old_name"]["type"] = "timestamp"
fields["old_name"]["name"] = "new_name"
fields["ns"]["type"] = "timestamp"
fields["st"]["type"]["fields"][0]["type"] = "timestamp"
fields["arr"]["type"]["element"] = "timestamp"
fields["mp"]["type"]["value"] = "timestamp"
metadata["schemas"].append(schema)
metadata["current-schema-id"] = 1
metadata["last-updated-ms"] += 60000

with open(os.path.join(metadata_dir, f"v{version(latest) + 1}.metadata.json"), "w") as f:
    json.dump(metadata, f)
PYTHON

${LOCAL} --query "
    CREATE TABLE t ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    INSERT INTO t VALUES (3, '2024-06-15 12:30:00', '2001-06-10 08:00:00', '2024-06-15 12:30:00.123456',
        ('2024-06-15 12:30:00', 30), ['2024-06-15 12:30:00'], {'k': '2024-06-15 12:30:00'});
"

echo "--- promoted columns"
${LOCAL} --query "
    CREATE TABLE t ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    DESCRIBE t SETTINGS describe_compact_output = 1, print_pretty_type_names = 0;
    SELECT * FROM t ORDER BY id;
"

echo "--- filters on promoted columns"
${LOCAL} --query "
    CREATE TABLE t ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    SELECT 'd after 06:00', id FROM t WHERE d > '2024-06-15 06:00:00' ORDER BY id;
    SELECT 'd before 06:00', id FROM t WHERE d < '2024-06-15 06:00:00' ORDER BY id;
    SELECT 'd in prewhere', id FROM t PREWHERE d = '2024-06-15 00:00:00' ORDER BY id;
    SELECT 'new_name', id FROM t WHERE new_name < '2001-06-10 08:00:01' ORDER BY id;
    SELECT 'ns', id FROM t WHERE ns > '1995-01-20 00:00:00' ORDER BY id;
    SELECT 'st.x', id FROM t WHERE st.x >= '2024-06-15 00:00:00' ORDER BY id;
    SELECT 'arr', id FROM t WHERE has(arr, toDateTime64('1995-01-20 00:00:00', 6)) ORDER BY id;
    SELECT 'mp', id FROM t WHERE mp['k'] < '2024-06-15 12:30:00' AND notEmpty(mp) ORDER BY id;
"
