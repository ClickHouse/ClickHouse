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

# The statements go to the server in a few batches: the start of a client is what takes the time of this test.
function query()
{
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_suspicious_low_cardinality_types=1 \
        --allow_experimental_iceberg_compaction=1 --print_pretty_type_names=0 --query "$1"
}

function drop_tables()
{
    query "DROP TABLE IF EXISTS ${TABLE}; DROP TABLE IF EXISTS ${PARTITIONED}"
    rm -rf "${USER_FILES_PATH:?}/${TABLE}/" "${USER_FILES_PATH:?}/${PARTITIONED}/"
}

function latest_metadata_file()
{
    ls "$1metadata/" | grep -E '^v[0-9]+\.metadata\.json$' | sort -t v -k2 -n | tail -1
}

# Prints the current schema as Iceberg has it, with the ids of the fields, and the property.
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
fields = ", ".join(f"{f['id']}: {f['name']} {type_name(f['type'])}{'' if f['required'] else '?'}" for f in schema["fields"])
print(f"schema {schema['schema-id']}: {fields}")
print("property", metadata.get("properties", {}).get("clickhouse.low-cardinality-field-ids"))
PYEOF
}

# Prints the schemas in the order of their ids, with the fields that the property makes `LowCardinality` in each of them.
# A schema that repeats the one before it is printed once: in a `Replicated` database every replica alters the table,
# so the number of schemas and their ids depend on the number of replicas.
function show_schemas()
{
    python3 - "$1metadata/$(latest_metadata_file "$1")" <<'PYEOF'
import json, sys

with open(sys.argv[1]) as f:
    metadata = json.load(f)
entries = json.loads(metadata.get("properties", {}).get("clickhouse.low-cardinality-field-ids", "{}"))

def low_cardinality_field_ids(schema_id):
    # An entry is for its schema and for the schemas after it up to the next entry.
    keys = [int(key) for key in entries if int(key) <= schema_id]
    return set(entries[str(max(keys))]) if keys else set()

def type_name(t, field_id, ids):
    mark = " LowCardinality" if field_id in ids else ""
    if isinstance(t, str):
        return t + mark
    if t["type"] == "list":
        return f"list<{type_name(t['element'], t['element-id'], ids)}>"
    if t["type"] == "map":
        return f"map<{type_name(t['key'], t['key-id'], ids)}, {type_name(t['value'], t['value-id'], ids)}>"
    return "struct<" + ", ".join(f"{f['name']} {type_name(f['type'], f['id'], ids)}" for f in t["fields"]) + ">"

previous = None
for schema in sorted(metadata["schemas"], key=lambda s: s["schema-id"]):
    ids = low_cardinality_field_ids(schema["schema-id"])
    line = ", ".join(f"{f['name']} {type_name(f['type'], f['id'], ids)}{'' if f['required'] else '?'}" for f in schema["fields"])
    if line != previous:
        print(line)
    previous = line
PYEOF
}

drop_tables

query "
    SELECT '--- create ---';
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
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    DESCRIBE ${TABLE_FUNCTION} SETTINGS describe_compact_output = 1;

    SELECT '--- insert and select ---';
    INSERT INTO ${TABLE} VALUES
        (1, 'a', 'x', ['p', 'q'], {'k1': 'v1', 'k2': NULL}, ('tx', 10), 100),
        (2, 'b', NULL, [], {}, ('ty', 20), NULL),
        (3, 'a', 'x', ['p'], {'k1': 'v1'}, ('tx', 30), 100);
    SELECT * FROM ${TABLE} ORDER BY i;
    SELECT toTypeName(s), toTypeName(n), toTypeName(a), toTypeName(m), toTypeName(t), toTypeName(k) FROM ${TABLE} LIMIT 1;
    SELECT i FROM ${TABLE} WHERE s = 'a' AND n = 'x' AND has(a, 'p') AND t.x = 'tx' AND k = 100 ORDER BY i;
    SELECT s, count(), groupUniqArray(n) FROM ${TABLE} GROUP BY s ORDER BY s"

echo "--- the schema and the property ---"
show_metadata "${TABLE_PATH}"

echo "--- add a column ---"
query "ALTER TABLE ${TABLE} ADD COLUMN x LowCardinality(String)" 2>&1 | grep -o -F "Iceberg spec doesn't allow to add non-nullable columns" | head -1
query "
    ALTER TABLE ${TABLE} ADD COLUMN x LowCardinality(Nullable(String));
    INSERT INTO ${TABLE} VALUES (4, 'c', 'y', ['r'], {'k3': 'v3'}, ('tz', 40), 200, 'new');
    SELECT i, s, x, toTypeName(x) FROM ${TABLE} ORDER BY i"

FIRST_SNAPSHOT=$(query "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY made_current_at LIMIT 1")

query "
    SELECT '--- a column stops being LowCardinality ---';
    ALTER TABLE ${TABLE} MODIFY COLUMN s String;
    INSERT INTO ${TABLE} VALUES (5, 'd', NULL, [], {}, ('tz', 50), NULL, NULL);
    SELECT i, s, toTypeName(s) FROM ${TABLE} ORDER BY i;
    SELECT count() FROM ${TABLE} WHERE s = 'a';

    SELECT '--- the schema of an old snapshot has the types that it had ---';
    SELECT i, s, toTypeName(s), toTypeName(n) FROM ${TABLE} ORDER BY i SETTINGS iceberg_snapshot_id = ${FIRST_SNAPSHOT};
    SELECT i, s, toTypeName(s) FROM ${TABLE_FUNCTION} ORDER BY i SETTINGS iceberg_snapshot_id = ${FIRST_SNAPSHOT};

    SELECT '--- a column becomes LowCardinality, another is widened, another stops being LowCardinality ---';
    ALTER TABLE ${TABLE} MODIFY COLUMN s LowCardinality(String);
    ALTER TABLE ${TABLE} MODIFY COLUMN k LowCardinality(Nullable(Int64));
    ALTER TABLE ${TABLE} MODIFY COLUMN n Nullable(String);
    SELECT i, s, n, k, toTypeName(s), toTypeName(n), toTypeName(k) FROM ${TABLE} ORDER BY i;
    SELECT i FROM ${TABLE} WHERE s IN ('a', 'd') AND (k = 100 OR k IS NULL) ORDER BY i;

    SELECT '--- rename and drop ---';
    ALTER TABLE ${TABLE} RENAME COLUMN s TO s2;
    ALTER TABLE ${TABLE} DROP COLUMN a;
    SELECT i, s2, toTypeName(s2), m, t FROM ${TABLE} ORDER BY i;

    SELECT '--- after the table is attached again ---';
    DETACH TABLE ${TABLE};
    ATTACH TABLE ${TABLE};
    SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY position;
    SELECT i, s2, n, k, x FROM ${TABLE} ORDER BY i;
    SELECT i, s, toTypeName(s) FROM ${TABLE} ORDER BY i SETTINGS iceberg_snapshot_id = ${FIRST_SNAPSHOT}"

echo "--- the LowCardinality fields of every schema ---"
show_schemas "${TABLE_PATH}"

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

query "
    SELECT '--- partitioned by LowCardinality columns ---';
    CREATE TABLE ${PARTITIONED} (i Int32, s LowCardinality(String), n LowCardinality(Nullable(String)), v LowCardinality(String))
    ENGINE = IcebergLocal('${PARTITIONED_PATH}', 'Parquet') PARTITION BY (s, icebergTruncate(1, n));
    INSERT INTO ${PARTITIONED}
        SELECT number, ['a', 'b', 'c'][number % 3 + 1], if(number % 2 = 0, NULL, ['x1', 'y1'][if(number % 4 = 1, 1, 2)]), 'v'
        FROM numbers(12);
    INSERT INTO ${PARTITIONED}
        SELECT number + 12, ['a', 'b', 'c'][number % 3 + 1], if(number % 2 = 0, NULL, ['x1', 'y1'][if(number % 4 = 1, 1, 2)]), 'v'
        FROM numbers(12);
    SELECT s, n, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n ORDER BY s, n;
    SELECT i FROM ${PARTITIONED} WHERE s = 'b' AND n = 'x1' ORDER BY i;

    SELECT '--- delete, compaction, update ---';
    ALTER TABLE ${PARTITIONED} DELETE WHERE s = 'a' OR n = 'y1';
    SELECT s, n, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n ORDER BY s, n;
    OPTIMIZE TABLE ${PARTITIONED};
    SELECT s, n, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n ORDER BY s, n;
    ALTER TABLE ${PARTITIONED} UPDATE v = 'w' WHERE s = 'b';
    SELECT s, n, v, count(), sum(i) FROM ${PARTITIONED} GROUP BY s, n, v ORDER BY s, n, v;
    SELECT toTypeName(s), toTypeName(n), toTypeName(v) FROM ${PARTITIONED} LIMIT 1"
show_metadata "${PARTITIONED_PATH}"

drop_tables
