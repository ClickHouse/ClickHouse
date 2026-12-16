#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Short inputs are validated by the code-point-at-a-time walk of `DB::UTF8::isValidUTF8`, which
# decides well-formedness by the ranges of Table 3-7 "Well-Formed UTF-8 Byte Sequences" of
# http://www.unicode.org/versions/Unicode6.0.0/ch03.pdf (page 94), quoted in
# `src/Common/isValidUTF8.cpp`.
#
# The `Bool` representation settings are written verbatim by the plain text serialization kind that
# the presentational formats use, so they reach that walk before any row is written (see
# `settingsLiteralsMayProduceRawBytes`). A representation that is not valid UTF-8 therefore makes
# the output of `Vertical` non-textual, and the `JSONEachPacketString` framing, which embeds the
# output bytes into a JSON string, rejects such a query with `BAD_ARGUMENTS`; a well-formed
# representation is accepted and the result is streamed as `data` packets.
#
# Each probe below is a three- or four-byte sequence that is malformed in exactly one way, plus one
# well-formed four-byte sequence, so every range check of the walk is taken in both directions. The
# representation is percent-encoded in the URL, so the server sees exactly these bytes and nothing
# else - in particular the length is 3 or 4, which keeps the input in the scalar walk.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"
URL="${URL}&framing_output_format=JSONEachPacketString"

QUERY='SELECT true AS flag FORMAT Vertical'

# Prints "<label> rejected" when the framing refused the output format (asserting the error code
# name), and "<label> accepted" when the query streamed at least one `data` packet instead.
probe() {
    local response
    response=$(${CLICKHOUSE_CURL} -sS "${URL}&bool_true_representation=$2" -d "${QUERY}")
    if echo "${response}" | grep -q '(BAD_ARGUMENTS)'; then
        echo "$1 rejected"
    elif [ "$(echo "${response}" | grep -c '"packet":"data"')" -ge 1 ]; then
        echo "$1 accepted"
    else
        echo "$1 UNEXPECTED"
    fi
}

echo '--- three-byte sequences (E0..EF)'
# A second byte of A0..BF is well-formed after E0, but the third byte has to be a continuation byte
# as well, and 0x41 ("A") is not one.
probe 'E0 A0 41 (third byte is not a continuation byte)' '%E0%A0%41'
# U+0000 written in three bytes: E0 admits only A0..BF as its second byte.
probe 'E0 80 80 (overlong, second byte below A0)' '%E0%80%80'
# U+DFFF, a surrogate half: ED admits only 80..9F as its second byte.
probe 'ED BF BF (surrogate, second byte above 9F)' '%ED%BF%BF'

echo '--- four-byte sequences (F0..F4)'
probe 'F0 90 41 80 (third byte is not a continuation byte)' '%F0%90%41%80'
probe 'F0 90 80 41 (fourth byte is not a continuation byte)' '%F0%90%80%41'
# U+0000 written in four bytes: F0 admits only 90..BF as its second byte.
probe 'F0 80 80 80 (overlong, second byte below 90)' '%F0%80%80%80'
# U+110000, past the last code point: F4 admits only 80..8F as its second byte.
probe 'F4 90 80 80 (above U+10FFFF, second byte above 8F)' '%F4%90%80%80'
# U+40000, well-formed: F1..F3 admit any continuation byte in all three following positions.
probe 'F1 80 80 80 (U+40000, well-formed)' '%F1%80%80%80'
