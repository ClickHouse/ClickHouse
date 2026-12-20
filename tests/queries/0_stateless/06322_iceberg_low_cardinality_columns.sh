#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas
# `no-parallel-replicas`: see the comment in `04071_iceberg_orc_prewhere_crash.sh`.

# `LowCardinality` columns of an Iceberg table. Iceberg has no such type: a column is stored with the nested type, and the
# ids of the `LowCardinality` fields of every schema are kept in the table property `clickhouse.low-cardinality-field-ids`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_lc_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
PARTITIONED="t_lc_part_${CLICKHOUSE_DATABASE}_${RANDOM}"
PARTITIONED_PATH="${USER_FILES_PATH}/${PARTITIONED}/"

# The table function reads the types from the Iceberg metadata only.
TABLE_FUNCTION="icebergLocal('${TABLE_PATH}', 'Parquet')"

function drop_table()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS $1"
    rm -rf "${USER_FILES_PATH:?}/$1/"
}

function query()
{
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_suspicious_low_cardinality_types=1 \
        --allow_experimental_iceberg_compaction=1 --print_pretty_type_names=0 --query "$1"
}

function latest_metadata_file()
{
    ls "$1metadata/" | grep -E '^v[0-9]+\.metadata\.json$' | sort -t v -k2 -n | tail -1
}

# Prints the fields of the current schema as Iceberg has them, and the property.
function show_metadata()
{
    python3 - "$1metadata/$(latest_metadata_file "$1")" <<'PYEOF'
import json, sys

def type_name(t):
    if isinstance(t, str):
        return t
    if t["type"] == "list":
        return f"list<{t['element-id']}: {type_name(t['element'])}>"
    if t["type"] == "map":
        return f"map<{t['key-id']}: {type_name(t['key'])}, {t['value-id']}: {type_name(t['value'])}>"
    return "struct<" + ", ".join(f"{f['id']}: {f['name']} {type_name(f['type'])}" for f in t["fields"]) + ">"

with open(sys.argv[1]) as f:
    metadata = json.load(f)
schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
print("schema", schema["schema-id"])
for field in schema["fields"]:
    print(" ", field["id"], field["name"], type_name(field["type"]), "required" if field["required"] else "optional")
print("property", metadata.get("properties", {}).get("clickhouse.low-cardinality-field-ids"))
PYEOF
}

drop_table "${TABLE}"
drop_table "${PARTITIONED}"

echo "--- create ---"
query "
    CREATE TABLE ${TABLE}
    (
        i Int32,
        s LowCardinality(String),
        n LowCardinality(Nullable(String)),
        a Array(LowCardinality(String)),
        m Map(LowCardinality(String), LowCardinality(Nullable(String))),
        t Tuple(x LowCardinality(String), y Int32),
        k LowCardinality(Nullable(Int32))
    )
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
show_metadata "${TABLE_PATH}"
query "DESCRIBE ${TABLE_FUNCTION}" | cut -f1,2

echo "--- insert and select ---"
query "INSERT INTO ${TABLE} VALUES
    (1, 'a', 'x', ['p', 'q'], {'k1': 'v1', 'k2': NULL}, ('tx', 10), 100),
    (2, 'b', NULL, [], {}, ('ty', 20), NULL),
    (3, 'a', 'x', ['p'], {'k1': 'v1'}, ('tx', 30), 100)"
query "SELECT * FROM ${TABLE} ORDER BY i"
query "SELECT toTypeName(s), toTypeName(n), toTypeName(a), toTypeName(m), toTypeName(t), toTypeName(k) FROM ${TABLE} LIMIT 1"
query "SELECT i FROM ${TABLE} WHERE s = 'a' AND n = 'x' AND has(a, 'p') AND t.x = 'tx' AND k = 100 ORDER BY i"
query "SELECT s, count(), groupUniqArray(n) FROM ${TABLE} GROUP BY s ORDER BY s"

echo "--- add a column ---"
query "ALTER TABLE ${TABLE} ADD COLUMN x LowCardinality(String)" 2>&1 | grep -o -F "Iceberg spec doesn't allow to add non-nullable columns" | head -1
query "ALTER TABLE ${TABLE} ADD COLUMN x LowCardinality(Nullable(String))"
query "INSERT INTO ${TABLE} VALUES (4, 'c', 'y', ['r'], {'k3': 'v3'}, ('tz', 40), 200, 'new')"
show_metadata "${TABLE_PATH}"
query "SELECT i, s, x, toTypeName(x) FROM ${TABLE} ORDER BY i"

FIRST_SNAPSHOT=$(query "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY made_current_at LIMIT 1")

echo "--- a column stops being LowCardinality ---"
query "ALTER TABLE ${TABLE} MODIFY COLUMN s String"
query "INSERT INTO ${TABLE} VALUES (5, 'd', NULL, [], {}, ('tz', 50), NULL, NULL)"
show_metadata "${TABLE_PATH}"
query "SELECT i, s, toTypeName(s) FROM ${TABLE} ORDER BY i"
query "SELECT count() FROM ${TABLE} WHERE s = 'a'"

echo "--- the schema of an old snapshot has the types that it had ---"
query "SELECT i, s, toTypeName(s), toTypeName(n) FROM ${TABLE} ORDER BY i SETTINGS iceberg_snapshot_id = ${FIRST_SNAPSHOT}"
query "SELECT i, s, toTypeName(s) FROM ${TABLE_FUNCTION} ORDER BY i SETTINGS iceberg_snapshot_id = ${FIRST_SNAPSHOT}"

echo "--- a column becomes LowCardinality, another is widened ---"
query "ALTER TABLE ${TABLE} MODIFY COLUMN s LowCardinality(String)"
query "ALTER TABLE ${TABLE} MODIFY COLUMN k LowCardinality(Nullable(Int64))"
query "ALTER TABLE ${TABLE} MODIFY COLUMN n Nullable(String)"
show_metadata "${TABLE_PATH}"
query "SELECT i, s, n, k, toTypeName(s), toTypeName(n), toTypeName(k) FROM ${TABLE} ORDER BY i"
query "SELECT i FROM ${TABLE} WHERE s IN ('a', 'd') AND (k = 100 OR k IS NULL) ORDER BY i"

echo "--- rename and drop ---"
query "ALTER TABLE ${TABLE} RENAME COLUMN s TO s2"
query "ALTER TABLE ${TABLE} DROP COLUMN a"
show_metadata "${TABLE_PATH}"
query "SELECT i, s2, toTypeName(s2), m, t FROM ${TABLE} ORDER BY i"

echo "--- after the table is attached again ---"
query "DETACH TABLE ${TABLE}"
query "ATTACH TABLE ${TABLE}"
query "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY position"
query "SELECT i, s2, n, k, x FROM ${TABLE} ORDER BY i"
query "SELECT i, s, toTypeName(s) FROM ${TABLE} ORDER BY i SETTINGS iceberg_snapshot_id = ${FIRST_SNAPSHOT}"

echo "--- a schema added by another engine keeps the LowCardinality fields ---"
NEXT_METADATA=$(python3 - "${TABLE_PATH}metadata" "$(latest_metadata_file "${TABLE_PATH}")" <<'PYEOF'
import copy, json, os, re, sys

metadata_dir, latest_file = sys.argv[1], sys.argv[2]
with open(os.path.join(metadata_dir, latest_file)) as f:
    metadata = json.load(f)

current = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
renamed = copy.deepcopy(current)
renamed["schema-id"] = max(s["schema-id"] for s in metadata["schemas"]) + 1
for field in renamed["fields"]:
    if field["name"] == "s2":
        field["name"] = "s3"
metadata["schemas"].append(renamed)
metadata["current-schema-id"] = renamed["schema-id"]
metadata["last-updated-ms"] += 60000

version = int(re.match(r"v(\d+)\.metadata\.json", latest_file).group(1)) + 1
with open(os.path.join(metadata_dir, ".tmp_next"), "w") as f:
    json.dump(metadata, f)
os.rename(os.path.join(metadata_dir, ".tmp_next"), os.path.join(metadata_dir, f"v{version}.metadata.json"))
print(f"metadata/v{version}.metadata.json")

# And a table property that is not what ClickHouse writes.
metadata["properties"]["clickhouse.low-cardinality-field-ids"] = '{"0": "s"}'
with open(os.path.join(metadata_dir, "broken.metadata.json"), "w") as f:
    json.dump(metadata, f)
PYEOF
)
query "SELECT i, s3, toTypeName(s3), toTypeName(x) FROM icebergLocal('${TABLE_PATH}', 'Parquet', SETTINGS iceberg_metadata_file_path = '${NEXT_METADATA}') ORDER BY i"
query "SELECT count() FROM icebergLocal('${TABLE_PATH}', 'Parquet', SETTINGS iceberg_metadata_file_path = 'metadata/broken.metadata.json')" 2>&1 \
    | grep -o -F "Table property \`clickhouse.low-cardinality-field-ids\` is not a JSON object from schema ids to arrays of field ids" | head -1

echo "--- partitioned by LowCardinality columns ---"
query "
    CREATE TABLE ${PARTITIONED} (i Int32, s LowCardinality(String), n LowCardinality(Nullable(String)), v LowCardinality(String))
    ENGINE = IcebergLocal('${PARTITIONED_PATH}', 'Parquet') PARTITION BY (s, icebergTruncate(1, n))"
for offset in 0 12
do
    query "
        INSERT INTO ${PARTITIONED}
        SELECT number + ${offset}, ['a', 'b', 'c'][number % 3 + 1], if(number % 2 = 0, NULL, ['x1', 'y1'][if(number % 4 = 1, 1, 2)]), 'v'
        FROM numbers(12)"
done
show_metadata "${PARTITIONED_PATH}"
query "SELECT s, n, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n ORDER BY s, n"
query "SELECT i FROM ${PARTITIONED} WHERE s = 'b' AND n = 'x1' ORDER BY i"

echo "--- delete, compaction, update ---"
query "ALTER TABLE ${PARTITIONED} DELETE WHERE s = 'a' OR n = 'y1'"
query "SELECT s, n, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n ORDER BY s, n"
query "OPTIMIZE TABLE ${PARTITIONED}"
query "SELECT s, n, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n ORDER BY s, n"
query "ALTER TABLE ${PARTITIONED} UPDATE v = 'w' WHERE s = 'b'"
query "SELECT s, n, v, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n, v ORDER BY s, n, v"
query "SELECT toTypeName(s), toTypeName(n), toTypeName(v) FROM ${PARTITIONED} LIMIT 1"

drop_table "${TABLE}"
drop_table "${PARTITIONED}"
