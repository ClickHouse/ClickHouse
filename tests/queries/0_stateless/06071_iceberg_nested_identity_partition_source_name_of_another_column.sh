#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg (Avro) is not in fast test

# The dot-joined name of a field of a struct is also the name of a top-level column, for two fields of the struct `address`:
# `country`, an identity partition source, and `zip`, which is not one. The data file stores none of the four fields.
# Each field has its own value. A column has its own `initial-default`, or NULL if only the field of the struct has a default.
# The field `country` of the struct has the partition value, and the field `zip` has its own `initial-default`, or NULL if only
# the column has a default. The values do not depend on the order of the columns and the struct in the schema.
# The table is `nested_source` of `data_iceberg/duckdb` (see `05577_iceberg_nested_identity_partition_source_missing_from_file`)
# with the field `zip` and the two columns added to the schema in its metadata file: Iceberg libraries refuse to create
# such a schema.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table location is relative, so the queries run from the directory that has this path.
TABLE=data/persistent/partition_values_missing_from_files/warehouse/default/nested_source

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
trap 'rm -rf "$DIR"' EXIT

# Copies the table to the directory $1, adds the field `zip` to the struct `address`, and the columns `address.country` and
# `address.zip` to the schema: after the struct, or before it if $3 is `before`.
# $2 says which fields have an `initial-default`: `columns` (the two columns), `fields` (the two fields of the struct) or `all`.
make_table()
{
    mkdir -p "$DIR/$1/$(dirname "$TABLE")"
    cp -r "$CUR_DIR/data_iceberg/duckdb/$TABLE" "$DIR/$1/$(dirname "$TABLE")/"
    python3 - "$DIR/$1/$TABLE/metadata" "$2" "$3" <<'EOF'
import glob, json, os, sys
[path] = glob.glob(os.path.join(sys.argv[1], "00001-*.metadata.json"))
with open(path) as f:
    metadata = json.load(f)
[schema] = metadata["schemas"]
address = schema["fields"][1]
assert address["name"] == "address"
source = address["type"]["fields"][0]
assert source["name"] == "country" and source["id"] == 3
zip_field = {"id": 5, "name": "zip", "required": False, "type": "string"}
address["type"]["fields"].append(zip_field)
columns = [
    {"id": 6, "name": "address.country", "required": False, "type": "string"},
    {"id": 7, "name": "address.zip", "required": False, "type": "string"},
]
if sys.argv[2] in ("columns", "all"):
    columns[0]["initial-default"] = "column-default"
    columns[1]["initial-default"] = "zip-column-default"
if sys.argv[2] in ("fields", "all"):
    source["initial-default"] = "source-default"
    zip_field["initial-default"] = "zip-field-default"
position = 1 if sys.argv[3] == "before" else len(schema["fields"])
schema["fields"][position:position] = columns
metadata["last-column-id"] = 7
with open(path, "w") as f:
    json.dump(metadata, f)
EOF
}

# $1 says which fields have an `initial-default`, $2 is the place of the columns, $3 is the field `zip` of the struct in the rows.
read_table()
{
    local dir="${1}_${2}"
    make_table "$dir" "$1" "$2"
    cd "$DIR/$dir" || exit 1

    # With the columns before the struct, partition pruning takes a condition on the column `address.country` for a condition
    # on the partition source: `IcebergSchemaProcessor::tryGetColumnIDByName` has one field for a name, the last one in the
    # schema. It is not a matter of the defaults, so the conditions are checked without it.
    local settings=()
    if [ "$2" = before ]; then
        settings=(--use_iceberg_partition_pruning 0)
    fi

    $CLICKHOUSE_LOCAL "${settings[@]}" -q "
        SELECT 'initial-default: $1, the columns are $2 the struct';
        SELECT id, address, \`address.country\`, \`address.zip\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT id, \`address.country\`, \`address.zip\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT count() FROM icebergLocal('$TABLE') PREWHERE \`address.country\` = 'column-default';
        -- The condition is evaluated after the reader, not as PREWHERE.
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.country\` = 'column-default' SETTINGS optimize_move_to_prewhere = 0;
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.country\` IS NULL;
        SELECT count() FROM icebergLocal('$TABLE') PREWHERE \`address.zip\` = 'zip-column-default';
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.zip\` IS NULL;
        SELECT id FROM icebergLocal('$TABLE') PREWHERE toString(address) = \$\$('fr','lyon',$3)\$\$;
    "
}

for place in after before; do
    read_table columns "$place" NULL
    read_table fields "$place" "'zip-field-default'"
    read_table all "$place" "'zip-field-default'"
done
