#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test, and the test needs pyarrow

# An Iceberg table has a list `a` of structs with a field `b`, and a column whose name, `a.b`, is the dot-joined path of this
# field: the readers of the data files name a field of the structs of a list this way. The name `a.b` is the column (a column
# name is resolved before a subcolumn), so it has the values of the column, read alone or together with `a`:
# - `absent`: the data files do not have the column: NULL;
# - `default`: the same, and the column has an `initial-default`;
# - `stored`: the data files store the column;
# - `partition`: the column is the identity partition source, and the data files do not store it: the partition value;
# - `array`: the column, `a.c`, is a list that the data files do not have, and the structs of the list `a` have a field `c`
#   with an `initial-default`, which the data files do not have either: the column is empty, it has no values of the field.
# The values do not depend on the order of the column and the list in the schema.
# ClickHouse writes the tables, and their metadata files are changed the way another engine changes a schema: ClickHouse
# cannot add a column with a default or a field of a struct, and it refuses a column `a.b` next to a list `a` of structs.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TMP_DIR}"
mkdir -p "${TMP_DIR}"
trap 'rm -rf "${TMP_DIR}"' EXIT

# The Avro reader finds a column of a data file by its name, so it does not read a column that the file stores under
# another name (`stored`), and it does not read a struct with a field that the file does not have (the list `a` of `array`).
TABLES=""
for place in after before; do
    for variant in absent default stored partition array; do
        TABLES+=" Parquet_${variant}_${place}"
    done
    for variant in absent default stored array; do
        TABLES+=" ORC_${variant}_${place}"
    done
    for variant in absent default array; do
        TABLES+=" Avro_${variant}_${place}"
    done
done

create_queries="SET allow_insert_into_iceberg = 1;"
paths=()
for table in $TABLES; do
    IFS=_ read -r format variant _ <<< "$table"
    paths+=("${TMP_DIR}/${table}")
    columns="id Nullable(Int64), a Array(Tuple(b Nullable(Int64)))"
    values="(1, [(11)]), (2, [(22), (23)])"
    partition_by=""
    if [ "$variant" = stored ] || [ "$variant" = partition ]; then
        columns+=", p Nullable(Int64)"
        values="(1, [(11)], 100), (2, [(22), (23)], 200)"
    fi
    if [ "$variant" = partition ]; then
        partition_by="PARTITION BY (p)"
    fi
    create_queries+="
        CREATE TABLE ${table} (${columns}) ENGINE = IcebergLocal('${TMP_DIR}/${table}/', '${format}') ${partition_by};
        INSERT INTO ${table} VALUES ${values};"
done
${CLICKHOUSE_LOCAL} -q "$create_queries"

# Changes the current schema of each table in $@, in place: the directory name ends with the variant and the place of the
# column, `after` or `before` the list `a`. The column `p` becomes the column `a.b` (`stored`, `partition`), and the data files
# of `partition` are written again without it.
python3 - "${paths[@]}" <<'EOF'
import glob, json, os, re, sys
for table in sys.argv[1:]:
    _, variant, place = os.path.basename(table).split("_")
    metadata_dir = os.path.join(table, "metadata")
    latest = max(int(m.group(1)) for f in os.listdir(metadata_dir) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
    path = os.path.join(metadata_dir, f"v{latest}.metadata.json")
    with open(path) as f:
        metadata = json.load(f)
    [schema] = metadata["schemas"]
    fields = schema["fields"]
    a = next(field for field in fields if field["name"] == "a")
    last_id = metadata["last-column-id"]
    if variant in ("absent", "default"):
        column = {"id": last_id + 1, "name": "a.b", "required": False, "type": "long"}
        if variant == "default":
            column["initial-default"] = 7
        metadata["last-column-id"] = last_id + 1
    elif variant == "array":
        a["type"]["element"]["fields"].append(
            {"id": last_id + 1, "name": "c", "required": False, "type": "long", "initial-default": 5})
        column = {"id": last_id + 2, "name": "a.c", "required": False,
                  "type": {"type": "list", "element-id": last_id + 3, "element-required": False, "element": "long"}}
        metadata["last-column-id"] = last_id + 3
    else:
        column = next(field for field in fields if field["name"] == "p")
        column["name"] = "a.b"
        fields.remove(column)
    fields.insert(fields.index(a) + (1 if place == "after" else 0), column)
    with open(path, "w") as f:
        json.dump(metadata, f)

    if variant == "partition":
        import pyarrow.parquet as pq
        files = glob.glob(os.path.join(table, "data", "**", "*.parquet"), recursive=True)
        assert len(files) == 2, files
        for file in files:
            data = pq.read_table(file)
            kept = [field.name for field in data.schema if field.metadata[b"PARQUET:field_id"] != str(column["id"]).encode()]
            assert len(kept) == len(data.schema) - 1, data.schema
            pq.write_table(data.select(kept), file)
EOF

queries=""
for table in $TABLES; do
    IFS=_ read -r format variant _ <<< "$table"
    source="icebergLocal('${TMP_DIR}/${table}/')"
    case "$variant" in
        absent) column='`a.b`'; condition='`a.b` IS NULL' ;;
        default) column='`a.b`'; condition='`a.b` = 7' ;;
        array) column='`a.c`'; condition='length(`a.c`) = 0' ;;
        *) column='`a.b`'; condition='`a.b` = 200' ;;
    esac
    queries+="
        SELECT '${table}';
        SELECT id, ${column} FROM ${source} ORDER BY id;
        SELECT id FROM ${source} WHERE ${condition} ORDER BY id SETTINGS optimize_move_to_prewhere = 1;
        SELECT id FROM ${source} WHERE ${condition} ORDER BY id SETTINGS optimize_move_to_prewhere = 0;"
    if [ "$format" != Avro ] || [ "$variant" != array ]; then
        queries+="
        SELECT id, a FROM ${source} ORDER BY id;
        SELECT id, ${column}, a FROM ${source} ORDER BY id;
        SELECT id, a, ${column} FROM ${source} ORDER BY id;
        SELECT id, a FROM ${source} WHERE ${condition} ORDER BY id SETTINGS optimize_move_to_prewhere = 0;"
    fi
done
${CLICKHOUSE_LOCAL} -q "$queries"
