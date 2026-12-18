#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the Parquet and Arrow formats, and `pyarrow`.

# `GeometryCollection` columns, and `Geometry` columns with collections, in the Parquet and Arrow formats.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}"

QUERY="
SELECT
    number AS id,
    readWKT(['POINT(1 2)', 'GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))', 'GEOMETRYCOLLECTION EMPTY', 'MULTIPOINT((1 1),(2 2))', 'GEOMETRYCOLLECTION(MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 20,30 20,30 30,20 20))),MULTILINESTRING((0 0,1 1),(2 2,3 3)),POINT(7 8))'][number + 1]) AS geom,
    readWKTGeometryCollection(['GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION(MULTIPOINT(1 1,2 2),POLYGON((0 0,10 0,10 10,0 10,0 0)),POINT(5 6))', 'GEOMETRYCOLLECTION(LINESTRING(0 0,1 1),LINESTRING(2 2,3 3))', 'GEOMETRYCOLLECTION(POINT(-9 10),POINT(11 -12))'][number + 1]) AS gc
FROM numbers(5)"

echo "--- Parquet: GeoParquet metadata"
$CLICKHOUSE_LOCAL -q "$QUERY INTO OUTFILE '${DATA_DIR}/geo.parquet' FORMAT Parquet"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/geo.parquet', Parquet)"
$CLICKHOUSE_LOCAL -q "SELECT id, wkt(readWKB(geom)), wkt(gc) FROM file('${DATA_DIR}/geo.parquet', Parquet) ORDER BY id"
echo "--- Parquet: the requested types"
$CLICKHOUSE_LOCAL -q "SELECT id, variantType(geom), wkt(geom), variantType(gc), wkt(gc) FROM file('${DATA_DIR}/geo.parquet', Parquet, 'id UInt64, geom Geometry, gc Geometry') ORDER BY id"
$CLICKHOUSE_LOCAL -q "SELECT id, hex(gc) FROM file('${DATA_DIR}/geo.parquet', Parquet, 'id UInt64, gc String') ORDER BY id"

echo "--- Parquet: the GEOMETRY logical type"
$CLICKHOUSE_LOCAL -q "$QUERY INTO OUTFILE '${DATA_DIR}/geo_logical.parquet' FORMAT Parquet SETTINGS output_format_parquet_geometry_logical_type = 1"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/geo_logical.parquet', Parquet)"
$CLICKHOUSE_LOCAL -q "SELECT id, variantType(geom), wkt(geom), wkt(gc) FROM file('${DATA_DIR}/geo_logical.parquet', Parquet) ORDER BY id"
$CLICKHOUSE_LOCAL -q "
    SELECT count() FROM
    (
        SELECT id, wkt(geom), wkt(gc) FROM file('${DATA_DIR}/geo_logical.parquet', Parquet)
        EXCEPT
        SELECT id, wkt(geom), wkt(gc) FROM ($QUERY)
    )"
echo "--- Parquet: the other reader"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/geo_logical.parquet', Parquet) SETTINGS input_format_parquet_use_native_reader_v3 = 0"
$CLICKHOUSE_LOCAL -q "SELECT id, variantType(geom), wkt(geom), wkt(gc) FROM file('${DATA_DIR}/geo_logical.parquet', Parquet) ORDER BY id SETTINGS input_format_parquet_use_native_reader_v3 = 0"

echo "--- ParquetMetadata: logical types and statistics"
$CLICKHOUSE_LOCAL -q "
    SELECT c.name, c.physical_type, c.logical_type
    FROM file('${DATA_DIR}/geo_logical.parquet', ParquetMetadata) ARRAY JOIN columns AS c"
$CLICKHOUSE_LOCAL -q "
    SELECT c.name, c.have_geospatial_statistics, c.geospatial_statistics
    FROM file('${DATA_DIR}/geo_logical.parquet', ParquetMetadata) ARRAY JOIN row_groups AS rg ARRAY JOIN rg.columns AS c"

echo "--- GeoParquet metadata"
python3 - "${DATA_DIR}/geo.parquet" "${DATA_DIR}/geo_logical.parquet" <<'PY'
import json
import sys

import pyarrow.parquet as pq

for path in sys.argv[1:]:
    geo = json.loads(pq.ParquetFile(path).metadata.metadata[b"geo"])
    for name, column in sorted(geo["columns"].items()):
        print(name, column["encoding"], column["geometry_types"])
PY

echo "--- Files of another writer: WKB and WKT, with and without the types of geometries"
python3 - "${DATA_DIR}" <<'PY'
import json
import struct
import sys

import pyarrow as pa
import pyarrow.feather
import pyarrow.parquet as pq


def header(geometry_type, little_endian=True):
    return (b"\x01" if little_endian else b"\x00") + struct.pack("<I" if little_endian else ">I", geometry_type)


def point(x, y, little_endian=True):
    return header(1, little_endian) + struct.pack("<dd" if little_endian else ">dd", x, y)


def line_string(points):
    return header(2) + struct.pack("<I", len(points)) + b"".join(struct.pack("<dd", x, y) for x, y in points)


def collection(members, little_endian=True):
    return header(7, little_endian) + struct.pack("<I" if little_endian else ">I", len(members)) + b"".join(members)


wkb = [
    collection([point(1, 2), line_string([(0, 0), (1, 1)])]),
    collection([]),
    # Nested collections, one of them is big-endian.
    collection([point(1, 2), collection([line_string([(0, 0), (1, 1)]), collection([point(3, 4, False)], False), collection([])]), point(5, 6)]),
    None,
]
wkt = [
    "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))",
    "GEOMETRYCOLLECTION EMPTY",
    "GeometryCollection(Point(1 2), GeometryCollection(LineString(0 0, 1 1), GeometryCollection(Point(3 4)), GeometryCollection Empty), Point(5 6))",
    None,
]
# A column of mixed geometries with a collection.
wkb_mixed = [point(1, 2), collection([point(3, 4)]), line_string([(0, 0), (1, 1)]), None]

table = pa.table(
    {
        "id": pa.array([0, 1, 2, 3], pa.int32()),
        "wkb_gc": pa.array(wkb, pa.binary()),
        "wkb_any": pa.array(wkb, pa.binary()),
        "wkb_mixed": pa.array(wkb_mixed, pa.binary()),
        "wkt_gc": pa.array(wkt, pa.string()),
        "wkt_any": pa.array(wkt, pa.string()),
    }
)
geo = {
    "version": "1.1.0",
    "primary_column": "wkb_gc",
    "columns": {
        "wkb_gc": {"encoding": "WKB", "geometry_types": ["GeometryCollection"]},
        "wkb_any": {"encoding": "WKB", "geometry_types": []},
        "wkb_mixed": {"encoding": "WKB", "geometry_types": ["Point", "LineString", "GeometryCollection"]},
        "wkt_gc": {"encoding": "WKT", "geometry_types": ["GeometryCollection"]},
        "wkt_any": {"encoding": "WKT", "geometry_types": []},
    },
}
table = table.replace_schema_metadata({"geo": json.dumps(geo)})
pq.write_table(table, sys.argv[1] + "/other.parquet")
pyarrow.feather.write_feather(table, sys.argv[1] + "/other.arrow", compression="uncompressed")
with pa.ipc.new_stream(sys.argv[1] + "/other.arrowstream", table.schema) as writer:
    writer.write_table(table)
PY

READ="SELECT id, wkt(wkb_gc), variantType(wkb_any), wkt(wkb_any), variantType(wkb_mixed), wkt(wkb_mixed), wkt(wkt_gc), variantType(wkt_any), wkt(wkt_any)"
echo "Parquet"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/other.parquet', Parquet)"
$CLICKHOUSE_LOCAL -q "$READ FROM file('${DATA_DIR}/other.parquet', Parquet) ORDER BY id FORMAT Vertical" | tee "${DATA_DIR}/other.parquet.out"
echo "Parquet, the other reader"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/other.parquet', Parquet) SETTINGS input_format_parquet_use_native_reader_v3 = 0"
$CLICKHOUSE_LOCAL -q "$READ FROM file('${DATA_DIR}/other.parquet', Parquet) ORDER BY id FORMAT Vertical SETTINGS input_format_parquet_use_native_reader_v3 = 0" \
    | diff "${DATA_DIR}/other.parquet.out" - && echo "the same rows"
echo "Arrow"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/other.arrow', Arrow)"
$CLICKHOUSE_LOCAL -q "$READ FROM file('${DATA_DIR}/other.arrow', Arrow) ORDER BY id FORMAT Vertical" \
    | diff "${DATA_DIR}/other.parquet.out" - && echo "the same rows"
echo "ArrowStream"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('${DATA_DIR}/other.arrowstream', ArrowStream)"
$CLICKHOUSE_LOCAL -q "$READ FROM file('${DATA_DIR}/other.arrowstream', ArrowStream) ORDER BY id FORMAT Vertical" \
    | diff "${DATA_DIR}/other.parquet.out" - && echo "the same rows"

echo "--- Empty members, malformed and too deep collections"
python3 - "${DATA_DIR}" <<'PY'
import json
import sys

import pyarrow as pa
import pyarrow.parquet as pq

deep_wkb = bytes.fromhex("010700000001000000") * 1000 + bytes.fromhex("0101000000000000000000F03F0000000000000040")
deep_wkt = "GEOMETRYCOLLECTION(" * 1000 + "POINT(1 2)" + ")" * 1000
for name, encoding, values, value_type in [
    ("deep_wkb", "WKB", [deep_wkb], pa.binary()),
    ("deep_wkt", "WKT", [deep_wkt], pa.string()),
    ("empty_members_wkt", "WKT", ["GEOMETRYCOLLECTION (LINESTRING EMPTY, POINT (1 2), POLYGON EMPTY, GEOMETRYCOLLECTION EMPTY, MULTIPOINT EMPTY)"], pa.string()),
    ("empty_point_wkt", "WKT", ["GEOMETRYCOLLECTION (POINT EMPTY)"], pa.string()),
    ("z_wkt", "WKT", ["GEOMETRYCOLLECTION Z (POINT Z (1 2 3))"], pa.string()),
    ("bad_wkt", "WKT", ["GEOMETRYCOLLECTION(POINT(1 2), CIRCLE(1 2))"], pa.string()),
]:
    table = pa.table({"g": pa.array(values, value_type)})
    geo = {"version": "1.1.0", "primary_column": "g", "columns": {"g": {"encoding": encoding, "geometry_types": ["GeometryCollection"]}}}
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), sys.argv[1] + "/" + name + ".parquet")
PY
for name in empty_members_wkt empty_point_wkt deep_wkb deep_wkt z_wkt bad_wkt
do
    echo "${name}: $($CLICKHOUSE_LOCAL -q "SELECT wkt(g) FROM file('${DATA_DIR}/${name}.parquet', Parquet)" 2>&1 | grep -o -m1 -E "^GEOMETRYCOLLECTION.*|TOO_DEEP_RECURSION|BAD_ARGUMENTS|CANNOT_PARSE_TEXT|INCORRECT_DATA|LOGICAL_ERROR")"
done

rm -rf "${DATA_DIR}"
