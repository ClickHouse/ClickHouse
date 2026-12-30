#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg (Avro) is not in fast test

# The dot-joined name of a field of a struct is also the name of a top-level column, for two fields of the struct `address`:
# `country`, an identity partition source, and `zip`, which is not one. The data file stores none of the four fields.
# Each field has its own value. A column has its own `initial-default`, or NULL if only the field of the struct has a default.
# The field `country` of the struct has the partition value, and the field `zip` has its own `initial-default`, or NULL if only
# the column has a default. The values do not depend on the order of the columns and the struct in the schema.
# The same for a struct `extra` in the struct `address` and a column `address.extra`: the field `zip` of the struct `extra` has
# its `initial-default` only if the struct has one, whatever the column has, and a read of the subcolumn `address.extra.zip`
# alone returns what a read of the whole column `address` has in it.
# The table is `nested_source` of `data_iceberg/duckdb` (see `05577_iceberg_nested_identity_partition_source_missing_from_file`)
# with the fields and the columns added to the schema in its metadata file: Iceberg libraries refuse to create such a schema.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table location is relative, so the queries run from the directory that has this path.
TABLE=data/persistent/partition_values_missing_from_files/warehouse/default/nested_source

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
trap 'rm -rf "$DIR"' EXIT

# Copies the table to the directory $1 and adds to the schema the fields that have one dot-joined name. $2 says which ones:
# `leaves`: the field `zip` in the struct `address`, and the columns `address.country` and `address.zip`;
# `struct`: the struct `extra` with a field `zip` in the struct `address`, and the column `address.extra`.
# $3 says which of the added fields have an `initial-default`: `columns`, `fields` (the ones in the struct `address`; with
# `leaves`, its field `country` gets one too) or `all`.
# The columns are added after the struct `address`, or before it if $4 is `before`.
make_table()
{
    mkdir -p "$DIR/$1/$(dirname "$TABLE")"
    cp -r "$CUR_DIR/data_iceberg/duckdb/$TABLE" "$DIR/$1/$(dirname "$TABLE")/"
    python3 - "$DIR/$1/$TABLE/metadata" "$2" "$3" "$4" <<'EOF'
import glob, json, os, sys
[path] = glob.glob(os.path.join(sys.argv[1], "00001-*.metadata.json"))
with open(path) as f:
    metadata = json.load(f)
[schema] = metadata["schemas"]
address = schema["fields"][1]
assert address["name"] == "address"
source = address["type"]["fields"][0]
assert source["name"] == "country" and source["id"] == 3
columns_have_defaults = sys.argv[3] in ("columns", "all")
fields_have_defaults = sys.argv[3] in ("fields", "all")
if sys.argv[2] == "leaves":
    zip_field = {"id": 5, "name": "zip", "required": False, "type": "string"}
    address["type"]["fields"].append(zip_field)
    columns = [
        {"id": 6, "name": "address.country", "required": False, "type": "string"},
        {"id": 7, "name": "address.zip", "required": False, "type": "string"},
    ]
    if columns_have_defaults:
        columns[0]["initial-default"] = "column-default"
        columns[1]["initial-default"] = "zip-column-default"
    if fields_have_defaults:
        source["initial-default"] = "source-default"
        zip_field["initial-default"] = "zip-field-default"
else:
    zip_field = {"id": 6, "name": "zip", "required": False, "type": "string"}
    extra = {"id": 5, "name": "extra", "required": False, "type": {"type": "struct", "fields": [zip_field]}}
    address["type"]["fields"].append(extra)
    columns = [{"id": 7, "name": "address.extra", "required": False, "type": "string"}]
    if columns_have_defaults:
        columns[0]["initial-default"] = "column-default"
    if fields_have_defaults:
        extra["initial-default"] = {}
        zip_field["initial-default"] = "zip-field-default"
position = 1 if sys.argv[4] == "before" else len(schema["fields"])
schema["fields"][position:position] = columns
metadata["last-column-id"] = 7
with open(path, "w") as f:
    json.dump(metadata, f)
EOF
}

# Prints a query that reads the subcolumn $1 of the column `address` alone, and the column as a whole to take $2 from it: both
# must have the same values. The function `tupleElement` is not replaced with a read of a subcolumn there.
compare_with_whole_column()
{
    echo "
        WITH
            (SELECT toString(arraySort(groupArray((id, \`$1\`)))) FROM icebergLocal('$TABLE')) AS subcolumn,
            (SELECT toString(arraySort(groupArray((id, $2)))) FROM icebergLocal('$TABLE')) AS whole_column
        SELECT '$1', subcolumn, if(subcolumn = whole_column, 'as in the whole column', whole_column)
        SETTINGS optimize_functions_to_subcolumns = 0;"
}

# $1 says which fields have an `initial-default`, $2 is the place of the columns, $3 is the field `zip` of the struct in the rows.
read_table()
{
    local dir="leaves_${1}_${2}"
    make_table "$dir" leaves "$1" "$2"
    cd "$DIR/$dir" || exit 1

    # With the columns before the struct, partition pruning takes a condition on the column `address.country` for a condition
    # on the partition source: `IcebergSchemaProcessor::tryGetColumnIDByName` has one field for a name, the last one in the
    # schema. It is not a matter of the defaults, so the conditions are checked without it.
    local settings=()
    if [ "$2" = before ]; then
        settings=(--use_iceberg_partition_pruning 0)
    fi

    # The names `address.country` and `address.zip` are the columns, so the struct has one subcolumn to read alone: `address.city`.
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
        $(compare_with_whole_column address.city "tupleElement(address, 'city')")
    "
}

# The struct `extra` and the column `address.extra`: $1 says which fields have an `initial-default`, $2 is the place of the column.
read_table_with_struct()
{
    local dir="struct_${1}_${2}"
    make_table "$dir" struct "$1" "$2"
    cd "$DIR/$dir" || exit 1

    # The name `address.extra` is the column, and `address.extra.zip` is a subcolumn of the column `address`.
    $CLICKHOUSE_LOCAL -q "
        SELECT 'initial-default: $1, the column is $2 the struct';
        SELECT id, address, \`address.extra\`, \`address.extra.zip\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT id, \`address.extra\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT id, \`address.extra.zip\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.extra.zip\` = 'zip-field-default';
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.extra.zip\` IS NULL;
        $(compare_with_whole_column address.city "tupleElement(address, 'city')")
        $(compare_with_whole_column address.country "tupleElement(address, 'country')")
        $(compare_with_whole_column address.extra.zip "tupleElement(tupleElement(address, 'extra'), 'zip')")
    "
}

for place in after before; do
    read_table columns "$place" NULL
    read_table fields "$place" "'zip-field-default'"
    read_table all "$place" "'zip-field-default'"
done

for place in after before; do
    read_table_with_struct columns "$place"
    read_table_with_struct fields "$place"
    read_table_with_struct all "$place"
done
