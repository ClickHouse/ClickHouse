#!/usr/bin/env bash
# Tags: no-fasttest
#       ^ no Parquet support in fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A NULL geometry read from Parquet into a type that holds NULL itself (`Geometry`, `Dynamic`, `Variant`)
# stays NULL: a column DEFAULT does not replace it, and `input_format_null_as_default = 0` does not throw.
# A type that cannot hold NULL (`Point`) keeps the DEFAULT / the exception.

G="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_g.parquet"
GL="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gl.parquet"
X="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_x.parquet"
N="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_n.parquet"
T="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_t.parquet"
U="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_u.parquet"
V="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_v.parquet"
W="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_w.parquet"
A="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_a.parquet"
AN="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_an.parquet"
POINT="$CUR_DIR/data_parquet/03445_geoparquet_null_point.parquet"
POLYGON="$CUR_DIR/data_parquet/03445_geoparquet_null_polygon.parquet"

# WKB without geo metadata (read as `String` unless `Geometry` is requested), and with the `GEOMETRY` logical type.
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$G', Parquet) SELECT 1::Int32 AS id, CAST(NULL, 'Geometry') AS g UNION ALL SELECT 2::Int32, CAST((3., 4.)::Point, 'Geometry') SETTINGS engine_file_truncate_on_insert = 1"
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$GL', Parquet) SELECT 1::Int32 AS id, CAST(NULL, 'Geometry') AS g UNION ALL SELECT 2::Int32, CAST((3., 4.)::Point, 'Geometry') SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_geometry_logical_type = 1"
# WKB strings nested in Array and Tuple, read with a nested `Geometry` type.
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$N', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, [NULL, w]::Array(Nullable(String)) AS a, tuple(NULL)::Tuple(g Nullable(String)) AS t UNION ALL SELECT 2::Int32, [w]::Array(Nullable(String)), tuple(w)::Tuple(g Nullable(String)) SETTINGS engine_file_truncate_on_insert = 1"
# An OPTIONAL struct with a REQUIRED WKB leaf: row 1 is a NULL struct.
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$T', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, CAST(NULL, 'Nullable(Tuple(g String))') AS t UNION ALL SELECT 2::Int32, CAST(tuple(w), 'Nullable(Tuple(g String))') SETTINGS engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1"
# An OPTIONAL struct with a REQUIRED WKB leaf and an OPTIONAL sibling: row 1 is a NULL struct.
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$U', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, CAST(NULL, 'Nullable(Tuple(g String, x Nullable(String)))') AS t UNION ALL SELECT 2::Int32, CAST(tuple(w, NULL), 'Nullable(Tuple(g String, x Nullable(String)))') SETTINGS engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1"
# An OPTIONAL struct with an OPTIONAL WKB leaf: row 1 is a NULL struct in $V and a NULL leaf in $W.
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$V', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, CAST(NULL, 'Nullable(Tuple(g Nullable(String)))') AS t UNION ALL SELECT 2::Int32, CAST(tuple(w), 'Nullable(Tuple(g Nullable(String)))') SETTINGS engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1"
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$W', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, CAST(tuple(NULL), 'Nullable(Tuple(g Nullable(String)))') AS t UNION ALL SELECT 2::Int32, CAST(tuple(w), 'Nullable(Tuple(g Nullable(String)))') SETTINGS engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1"
# The same in arrays: an empty array and a NULL leaf in $A, a NULL struct element in $AN.
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$A', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, CAST([], 'Array(Nullable(Tuple(g Nullable(String))))') AS a UNION ALL SELECT 2::Int32, CAST([tuple(NULL), tuple(w)], 'Array(Nullable(Tuple(g Nullable(String))))') SETTINGS engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1"
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$AN', Parquet) WITH (SELECT g FROM file('$G', Parquet, 'id Int32, g String') WHERE id = 2) AS w SELECT 1::Int32 AS id, CAST([NULL, tuple(w)], 'Array(Nullable(Tuple(g Nullable(String))))') AS a SETTINGS engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1"

for s in 1 0; do
    SETTINGS="input_format_null_as_default = $s, input_format_defaults_for_omitted_fields = 1"
    echo "=== input_format_null_as_default = $s"

    echo "--- Geometry DEFAULT"
    $CLICKHOUSE_LOCAL -q "SELECT id, g, variantType(g) FROM file('$G', Parquet, 'id Int32, g Geometry DEFAULT CAST((1., 1.)::Point, ''Geometry'')') ORDER BY id SETTINGS $SETTINGS"

    echo "--- GEOMETRY logical type, inferred Geometry"
    $CLICKHOUSE_LOCAL -q "SELECT id, g, variantType(g), toTypeName(g) FROM file('$GL') ORDER BY id SETTINGS $SETTINGS"

    echo "--- Dynamic DEFAULT: Geometry, Point, Polygon"
    $CLICKHOUSE_LOCAL -q "SELECT id, g, dynamicType(g) FROM file('$GL', Parquet, 'id Int32, g Dynamic DEFAULT 42') ORDER BY id SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT name, geometry, dynamicType(geometry) FROM file('$POINT', Parquet, 'geometry Dynamic DEFAULT 42, name Nullable(String)') ORDER BY name SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT name, geometry, dynamicType(geometry) FROM file('$POLYGON', Parquet, 'geometry Dynamic DEFAULT 42, name Nullable(String)') ORDER BY name SETTINGS $SETTINGS"

    echo "--- Geometry DEFAULT: Point"
    $CLICKHOUSE_LOCAL -q "SELECT name, geometry, variantType(geometry) FROM file('$POINT', Parquet, 'geometry Geometry DEFAULT CAST((7., 7.)::Point, ''Geometry''), name Nullable(String)') ORDER BY name SETTINGS $SETTINGS"

    echo "--- Variant DEFAULT: Polygon"
    $CLICKHOUSE_LOCAL -q "SELECT name, geometry, variantType(geometry) FROM file('$POLYGON', Parquet, 'geometry Variant(Polygon, String) DEFAULT ''x'', name Nullable(String)') ORDER BY name SETTINGS $SETTINGS"

    echo "--- IS NULL, filter push-down on and off"
    $CLICKHOUSE_LOCAL -q "SELECT countIf(g IS NULL), countIf(g IS NOT NULL) FROM file('$GL') SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT id FROM file('$GL') WHERE g IS NULL SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT countIf(g IS NULL), countIf(g IS NOT NULL) FROM file('$GL') SETTINGS $SETTINGS, input_format_parquet_filter_push_down = 0, input_format_parquet_page_filter_push_down = 0, input_format_parquet_bloom_filter_push_down = 0"

    echo "--- nested Array(Geometry) and Tuple(g Geometry)"
    $CLICKHOUSE_LOCAL -q "SELECT id, a, arrayMap(x -> variantType(x), a) FROM file('$N', Parquet, 'id Int32, a Array(Geometry)') ORDER BY id SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT id, t, variantType(t.g) FROM file('$N', Parquet, 'id Int32, t Tuple(g Geometry)') ORDER BY id SETTINGS $SETTINGS"

    echo "--- NULL struct read as Tuple(g Geometry) and Nullable(Tuple(g Geometry))"
    $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$T', Parquet, 'id Int32, t Nullable(Tuple(g Geometry))') ORDER BY id SETTINGS $SETTINGS"
    if [ "$s" = 1 ]; then
        $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$T', Parquet, 'id Int32, t Tuple(g Geometry)') ORDER BY id SETTINGS $SETTINGS"
    else
        $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$T', Parquet, 'id Int32, t Tuple(g Geometry)') ORDER BY id SETTINGS $SETTINGS" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1
    fi

    echo "--- NULL struct with an OPTIONAL sibling read as Tuple(g Geometry, x Nullable(String))"
    if [ "$s" = 1 ]; then
        $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$U', Parquet, 'id Int32, t Tuple(g Geometry, x Nullable(String))') ORDER BY id SETTINGS $SETTINGS"
    else
        $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$U', Parquet, 'id Int32, t Tuple(g Geometry, x Nullable(String))') ORDER BY id SETTINGS $SETTINGS" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1
    fi

    echo "--- OPTIONAL WKB leaf: NULL struct and NULL leaf read as Tuple(g Geometry), also in arrays"
    if [ "$s" = 1 ]; then
        $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$V', Parquet, 'id Int32, t Tuple(g Geometry)') ORDER BY id SETTINGS $SETTINGS"
        $CLICKHOUSE_LOCAL -q "SELECT id, a FROM file('$AN', Parquet, 'id Int32, a Array(Tuple(g Geometry))') ORDER BY id SETTINGS $SETTINGS"
    else
        $CLICKHOUSE_LOCAL -q "SELECT id, t FROM file('$V', Parquet, 'id Int32, t Tuple(g Geometry)') ORDER BY id SETTINGS $SETTINGS" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1
        $CLICKHOUSE_LOCAL -q "SELECT id, a FROM file('$AN', Parquet, 'id Int32, a Array(Tuple(g Geometry))') ORDER BY id SETTINGS $SETTINGS" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1
    fi
    $CLICKHOUSE_LOCAL -q "SELECT id, t, variantType(t.g) FROM file('$W', Parquet, 'id Int32, t Tuple(g Geometry)') ORDER BY id SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT id, a FROM file('$A', Parquet, 'id Int32, a Array(Tuple(g Geometry))') ORDER BY id SETTINGS $SETTINGS"

    echo "--- geometry subcolumn of a NULL struct read alone: REQUIRED leaf, OPTIONAL leaf, struct element of an array"
    $CLICKHOUSE_LOCAL -q "SELECT id, \`t.g\`, variantType(\`t.g\`) FROM file('$T', Parquet, 'id Int32, \`t.g\` Geometry DEFAULT CAST((7., 7.)::Point, ''Geometry'')') ORDER BY id SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT id, \`t.g\`, variantType(\`t.g\`) FROM file('$V', Parquet, 'id Int32, \`t.g\` Geometry') ORDER BY id SETTINGS $SETTINGS"
    $CLICKHOUSE_LOCAL -q "SELECT id, \`a.g\`, arrayMap(x -> variantType(x), \`a.g\`) FROM file('$AN', Parquet, 'id Int32, \`a.g\` Array(Geometry)') ORDER BY id SETTINGS $SETTINGS"
done

echo "=== Point cannot hold NULL"
$CLICKHOUSE_LOCAL -q "SELECT name, geometry FROM file('$POINT', Parquet, 'geometry Point DEFAULT (7., 7.), name Nullable(String)') ORDER BY name SETTINGS input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$POINT') SETTINGS input_format_null_as_default = 0" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1

echo "=== https://github.com/ClickHouse/ClickHouse/issues/145462"
$CLICKHOUSE_LOCAL -q "
SET engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file('$X', Parquet)
SELECT NULL::Nullable(String) AS x;

SELECT x IS NULL
FROM file('$X', Parquet, 'x Geometry')
SETTINGS input_format_null_as_default = 1;

SELECT x, variantType(x)
FROM file('$X', Parquet,
          'x Geometry DEFAULT CAST((1., 2.), \'Point\')')
SETTINGS input_format_null_as_default = 1,
         input_format_defaults_for_omitted_fields = 1;
"

rm -f "$G" "$GL" "$X" "$N" "$T" "$U" "$V" "$W" "$A" "$AN"

S="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_s.parquet"
P="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_p.parquet"
L="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_l.parquet"
PA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_pa.parquet"
LA="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_la.parquet"

echo "=== many pages: a NULL struct after pages without NULL, setting 0"
# An OPTIONAL struct with an OPTIONAL WKB leaf: no NULL in $P and $PA; in $L and $LA only a struct of the last row is NULL.
# The queries read the whole tuple: `t.g` alone accepts a NULL struct.
$CLICKHOUSE_LOCAL -q "
SET engine_file_truncate_on_insert = 1, allow_experimental_nullable_tuple_type = 1;
SET output_format_parquet_data_page_row_limit = 10000, output_format_parquet_batch_size = 1000;
INSERT INTO FUNCTION file('$S', Parquet) SELECT number AS id, CAST((toFloat64(number), 1.)::Point, 'Geometry') AS g FROM numbers(100000);
INSERT INTO FUNCTION file('$P', Parquet) SELECT CAST(tuple(g), 'Nullable(Tuple(g Nullable(String)))') AS t FROM file('$S', Parquet, 'id UInt64, g String') ORDER BY id;
INSERT INTO FUNCTION file('$L', Parquet) SELECT if(id = 99999, NULL, CAST(tuple(g), 'Nullable(Tuple(g Nullable(String)))')) AS t FROM file('$S', Parquet, 'id UInt64, g String') ORDER BY id;
INSERT INTO FUNCTION file('$PA', Parquet) SELECT CAST([tuple(g), tuple(g)], 'Array(Nullable(Tuple(g Nullable(String))))') AS a FROM file('$S', Parquet, 'id UInt64, g String') ORDER BY id;
INSERT INTO FUNCTION file('$LA', Parquet) SELECT CAST([if(id = 99999, NULL, tuple(g)), tuple(g)], 'Array(Nullable(Tuple(g Nullable(String))))') AS a FROM file('$S', Parquet, 'id UInt64, g String') ORDER BY id;
"
$CLICKHOUSE_LOCAL -q "SELECT count(), countIf(toString(t) = '(NULL)') FROM file('$P', Parquet, 't Tuple(g Geometry)') SETTINGS input_format_null_as_default = 0"
$CLICKHOUSE_LOCAL -q "SELECT count(), countIf(toString(t) = '(NULL)') FROM file('$L', Parquet, 't Tuple(g Geometry)') SETTINGS input_format_null_as_default = 0" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1
$CLICKHOUSE_LOCAL -q "SELECT count(), countIf(toString(t) = '(NULL)') FROM file('$L', Parquet, 't Tuple(g Geometry)') SETTINGS input_format_null_as_default = 1"
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(length(a)) FROM file('$PA', Parquet, 'a Array(Tuple(g Geometry))') SETTINGS input_format_null_as_default = 0"
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(length(a)) FROM file('$LA', Parquet, 'a Array(Tuple(g Geometry))') SETTINGS input_format_null_as_default = 0" 2>&1 | grep -o 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1

rm -f "$S" "$P" "$L" "$PA" "$LA"
