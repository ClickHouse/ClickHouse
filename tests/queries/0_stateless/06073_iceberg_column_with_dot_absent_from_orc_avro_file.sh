#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# A column of an Iceberg table whose name has a dot, `address.extra`, is absent from the ORC and Avro data files, which have
# the struct `address`. The readers of these formats find such a column as an element of the struct of the file that has the
# first part of its name. The column reads as its own `initial-default`, or NULL if it has none:
# - `plain`: no field of the struct `address` has the name `extra`;
# - `fields`, `all`: the struct `address` has a struct `extra` with a field `zip`, absent from the files too. Each of the two
#   fields named `address.extra` has its own value: the column does not get the default of the struct (`fields`: only the
#   struct and its field have defaults), and the field `zip` of the struct has its default whatever the column has (`all`).
# The values do not depend on the order of the column and the struct `address` in the schema.
# ClickHouse writes the tables, and the fields are added to the schema in the metadata file the way another engine adds
# them: ClickHouse cannot add a field with a default or a field of a struct, and Iceberg libraries refuse a column that has
# the dot-joined name of a field of a struct.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TMP_DIR}"
mkdir -p "${TMP_DIR}"
trap 'rm -rf "${TMP_DIR}"' EXIT

FORMATS="ORC Avro"
VARIANTS="plain_after fields_after fields_before all_after all_before"

create_queries="SET allow_experimental_insert_into_iceberg = 1;"
tables=()
for format in $FORMATS; do
    for variant in $VARIANTS; do
        table="${format}_${variant}"
        tables+=("${TMP_DIR}/${table}")
        create_queries+="
            CREATE TABLE ${table} (id Int32, address Tuple(country Nullable(String), city Nullable(String)))
                ENGINE = IcebergLocal('${TMP_DIR}/${table}/', '${format}');
            INSERT INTO ${table} VALUES (1, ('fr', 'paris')), (2, ('fr', 'lyon'));"
    done
done
${CLICKHOUSE_LOCAL} -q "$create_queries"

# Adds the fields to the current schema of each table in $@, in place: the directory name ends with what is added
# (`plain`, `fields` or `all`) and the place of the column (`after` or `before` the struct `address`).
python3 - "${tables[@]}" <<'EOF'
import json, os, re, sys
for table in sys.argv[1:]:
    _, defaults, place = os.path.basename(table).split("_")
    metadata_dir = os.path.join(table, "metadata")
    latest = max(int(m.group(1)) for f in os.listdir(metadata_dir) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
    path = os.path.join(metadata_dir, f"v{latest}.metadata.json")
    with open(path) as f:
        metadata = json.load(f)
    [schema] = metadata["schemas"]
    fields = schema["fields"]
    address = next(field for field in fields if field["name"] == "address")
    last_id = metadata["last-column-id"]
    if defaults != "plain":
        address["type"]["fields"].append(
            {"id": last_id + 1, "name": "extra", "required": False, "initial-default": {}, "type": {"type": "struct", "fields": [
                {"id": last_id + 2, "name": "zip", "required": False, "type": "string", "initial-default": "zip-default"}]}})
    column = {"id": last_id + 3, "name": "address.extra", "required": False, "type": "string"}
    if defaults != "fields":
        column["initial-default"] = "column-default"
    fields.insert(fields.index(address) + (1 if place == "after" else 0), column)
    metadata["last-column-id"] = last_id + 3
    with open(path, "w") as f:
        json.dump(metadata, f)
EOF

queries=""
for format in $FORMATS; do
    for variant in $VARIANTS; do
        table="icebergLocal('${TMP_DIR}/${format}_${variant}/')"
        queries+="
            SELECT '${format}, ${variant}';
            SELECT id, \`address.extra\` FROM ${table} ORDER BY id;"
        # The Avro reader does not read a struct with a field that the file does not have.
        if [ "$format" != Avro ]; then
            queries+="
            SELECT id, address, \`address.extra\` FROM ${table} ORDER BY id;"
        fi
        if [ "$variant" != plain_after ]; then
            queries+="
            SELECT id, \`address.extra.zip\` FROM ${table} ORDER BY id;
            SELECT count() FROM ${table} WHERE \`address.extra.zip\` = 'zip-default';"
        fi
    done
done
${CLICKHOUSE_LOCAL} -q "$queries"
