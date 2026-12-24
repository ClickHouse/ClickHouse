#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `GeoJSON` emits a lone object-like column named `properties` directly as the top-level `properties`
# member instead of wrapping it under its own name; the shape that qualifies - exactly one
# non-geometry, non-`id` column, named `properties`, of an object-like or `Nothing` type - and the
# `Nullable(Nothing)` case are documented at the `emit_properties_column_directly` decision of the
# constructor in src/Processors/Formats/Impl/GeoJSONRowOutputFormat.cpp. Only for that shape does the
# format force `write_named_tuples_as_objects`, so only then can a named `Tuple` element name reach
# the output as an object key. The raw-bytes checker registered next to the format answers that same
# question from the header alone, and the `JSONEachPacketString` framing reads its verdict: an output
# format that may emit bytes which are not valid UTF-8 text is refused with `BAD_ARGUMENTS`, which
# points at `JSONEachPacketBase64` instead, while a textual one is streamed as `data` packets (see
# `createFramingFormatIfApplicable` in src/Interpreters/executeQuery.cpp).
#
# With `output_format_json_named_tuples_as_objects=0` an ordinary property column serializes a named
# `Tuple` as an array, so no element name reaches the payload unless the format forces the object
# form itself. One `Tuple` element name of a single 0xFF byte - a byte >= 0x80 is never valid UTF-8
# on its own - therefore makes the verdict below flip exactly with the direct-properties decision.
# `output_format_json_validate_utf8=0` keeps the format from replacing the invalid bytes, so a
# refused output really would carry the raw byte. `http_wait_end_of_query`,
# `http_response_buffer_size` and `output_format_parallel_formatting` are pinned because
# tests/clickhouse-test randomizes them and they change how the response is written.

PARAMS="framing_output_format=JSONEachPacketString&output_format_json_validate_utf8=0"
PARAMS="${PARAMS}&output_format_json_named_tuples_as_objects=0&output_format_parallel_formatting=0"
PARAMS="${PARAMS}&http_wait_end_of_query=0&http_response_buffer_size=0"

BAD_TUPLE='CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8))'
BAD_ARRAY='CAST([tuple(1)] AS Array(Tuple(`a\xFFb` UInt8)))'

# Prints "<label>: rejected" when the framing refused the output format (asserting the error code
# name) and "<label>: accepted" when the query streamed at least one `data` packet instead.
verdict() {
    local out
    out=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${PARAMS}" -d "SELECT $2 FORMAT GeoJSON")
    if echo "$out" | grep -q '(BAD_ARGUMENTS)'; then
        echo "$1: rejected"
    elif [ "$(echo "$out" | grep -c '"packet":"data"')" -ge 1 ]; then
        echo "$1: accepted"
    else
        echo "$1: UNEXPECTED"
    fi
}

echo '--- a lone properties column is emitted directly, whichever column carries the geometry'
# The geometry column is matched by type, either one of the concrete geo types or the `Geometry`
# variant that holds any of them (src/DataTypes/DataTypeCustomGeo.cpp), and is never a property.
verdict 'the geometry is the Geometry variant' "CAST((0, 0)::Point AS Geometry) AS g, ${BAD_TUPLE} AS properties"
# A column named `id` becomes the Feature id, so it is not a property either and does not stop the
# direct emission of a lone `properties` column next to it.
verdict 'an id column is not a property' "(0, 0)::Point AS g, 1::Int8 AS id, ${BAD_TUPLE} AS properties"

echo '--- it takes exactly one property column'
verdict 'a second property column' "(0, 0)::Point AS g, 1::Int8 AS n, ${BAD_TUPLE} AS properties"
# With no property column at all there is no lone column to look at: the count has to be checked
# before the index of that column is used, and `properties` is the empty object.
verdict 'no property column at all' "(0, 0)::Point AS g"

echo '--- and a properties column of an object-like or Nothing type'
# An `Array` of named tuples is not itself object-like, so this column is wrapped under its own name
# and its element names follow the user setting, as for any other property column.
verdict 'properties is Array(Tuple(...))' "(0, 0)::Point AS g, ${BAD_ARRAY} AS properties"
# A literal NULL has type `Nullable(Nothing)` and is emitted directly as `"properties": null`; there
# is no element name in such a header to leak, so this one is accepted either way.
verdict 'properties is the Nothing type' "(0, 0)::Point AS g, NULL AS properties"
