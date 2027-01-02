#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the WebAssembly UDF engine (wasmtime) is not built in fasttest.
# Tag no-msan: the wasmtime engine behind WASM UDFs is not instrumented for MSan.
#
# `convertUTF8ToUTF16LE` (src/Functions/UserDefined/UserDefinedWebAssemblyScriptAbi.cpp) encodes every
# `String` ARGUMENT of a WASM UDF into the UTF-16LE that AssemblyScript expects. Documented behaviour,
# docs/reference/functions/regular-functions/wasm_udf.mdx:426: "`String` -- maps to AssemblyScript
# `string` (UTF-16 in WASM memory). ClickHouse handles the UTF-8 <-> UTF-16 conversion automatically."
# A ClickHouse `String` holds arbitrary bytes, so an argument need not be well-formed UTF-8. 04210
# passes only well-formed arguments, and 05899 covers the opposite direction (`appendUTF16LEAsUTF8`,
# the returned string), so no test feeds the encoder an ill-formed sequence.
#
# Asserted is what RFC 3629 section 3 and the Unicode Standard section 3.9 require, both cited by the
# source: an ill-formed sequence is never interpreted as a character, it is replaced by U+FFFD, and
# the well-formed bytes around it arrive unchanged -- and, the other way round, that the well-formed
# neighbour of every rejected range still arrives as the one code point it encodes. In the first two
# statements runs of U+FFFD are collapsed to a single `#`: how many replacement characters one
# ill-formed sequence yields ("substitution of maximal subparts") is a recommended practice, not a
# requirement, so those statements do not pin that number down.
#
# The last two statements assert the two rejections that the decoded greeting alone cannot see,
# because the return path (`appendUTF16LEAsUTF8`, same file) replaces a malformed UTF-16 unit with
# U+FFFD as well, which is what a rejected sequence already yields:
#  - the surrogate: `ED A0 80 ED B0 80` is the CESU-8 spelling of U+10000. UTF-8 may not encode a
#    surrogate code point at all, so both halves are ill-formed and the greeting may hold only
#    replacement characters; an encoder that passed U+D800 and U+DC00 through would hand
#    AssemblyScript a well-formed pair and the greeting would come back as U+10000. No code unit
#    count is involved, so this stays independent of the maximal-subparts question.
#  - U+110000: here the count is the only observable. A rejected sequence occupies one UTF-16 code
#    unit (the contract at line 50 of the source: "Invalid sequences emit U+FFFD" per sequence, and
#    all four bytes of this one are present, so it is consumed as one sequence), while the surrogate
#    pair of a code point above U+10FFFF would occupy two, as many as a real astral character does.
#    `str_length` is therefore compared for `F4 90 80 80` and for its last well-formed neighbour
#    U+10FFFF.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WASM_MOD="as_utf8_arg_${CLICKHOUSE_DATABASE}"
GREET="wasm_as_utf8_arg_greet_${CLICKHOUSE_DATABASE}"
UNITS="wasm_as_utf8_arg_units_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} << EOF
DROP FUNCTION IF EXISTS ${GREET};
DROP FUNCTION IF EXISTS ${UNITS};
DELETE FROM system.webassembly_modules WHERE name = '${WASM_MOD}';
EOF

cat "${CUR_DIR}/wasm/as_example.wasm" \
  | ${CLICKHOUSE_CLIENT} --query \
    "INSERT INTO system.webassembly_modules (name, code) SELECT '${WASM_MOD}', code FROM input('code String') FORMAT RawBlob"

${CLICKHOUSE_CLIENT} << EOF
CREATE OR REPLACE FUNCTION ${GREET}
    LANGUAGE WASM ABI ASSEMBLYSCRIPT
    FROM '${WASM_MOD}' :: 'greet'
    ARGUMENTS (name String) RETURNS String;

-- AssemblyScript's String.length: the number of UTF-16 code units the host wrote for the argument.
CREATE OR REPLACE FUNCTION ${UNITS}
    LANGUAGE WASM ABI ASSEMBLYSCRIPT
    FROM '${WASM_MOD}' :: 'str_length'
    ARGUMENTS (s String) RETURNS UInt32;

SELECT 'truncated sequences and lead bytes followed by ASCII';
-- A 2-, 3- or 4-byte sequence cut off at the end of the argument, the same sequences with an ASCII
-- byte where a continuation byte belongs, and 0xFF, which starts no sequence at all. Every trailing
-- A must still reach AssemblyScript: an ill-formed prefix may not swallow the text behind it.
SELECT hex(b) AS src_hex,
       replaceRegexpAll(${GREET}(b), '(\xEF\xBF\xBD)+', '#') AS greeting,
       isValidUTF8(${GREET}(b)) AS valid_utf8
FROM (SELECT arrayJoin([unhex('C2'), unhex('C241'), unhex('E286'), unhex('E24141'), unhex('E28641'),
                        unhex('F09080'), unhex('F0414141'), unhex('F0904141'), unhex('F0908041'),
                        unhex('FF')]) AS b)
ORDER BY src_hex;

SELECT 'overlong forms, surrogates, and a code point above U+10FFFF';
-- U+0000 written in 2, 3 and 4 bytes (RFC 3629: only the shortest form is well-formed), the
-- surrogate U+D800 (forbidden as a Unicode scalar), the CESU-8 pair U+D800 U+DC00 (which is how
-- U+10000 must NOT be written) and U+110000 (above the last code point). The pair must stay
-- replacement characters: decoding it as U+10000 would mean the surrogates were passed through.
SELECT hex(b) AS src_hex,
       replaceRegexpAll(${GREET}(b), '(\xEF\xBF\xBD)+', '#') AS greeting,
       isValidUTF8(${GREET}(b)) AS valid_utf8
FROM (SELECT arrayJoin([unhex('C080'), unhex('E08080'), unhex('F0808080'),
                        unhex('EDA080'), unhex('EDA080EDB080'), unhex('F4908080')]) AS b)
ORDER BY src_hex;

SELECT 'the well-formed neighbour of every rejected range arrives unchanged';
-- U+0080 and U+07FF (shortest 2-byte forms), U+0800 (shortest 3-byte form), U+D7FF and U+E000 (the
-- code points on either side of the surrogate block), U+10000 (shortest 4-byte form) and U+10FFFF
-- (the last code point). Each is one code point, so AssemblyScript must see one UTF-16 code unit for
-- the five in the BMP and a surrogate pair, two units, for the two above U+FFFF.
SELECT hex(b) AS src_hex,
       ${GREET}(b) = concat('Hello, ', b, '!') AS unchanged,
       ${UNITS}(b) AS utf16_units
FROM (SELECT arrayJoin([unhex('C280'), unhex('DFBF'), unhex('E0A080'), unhex('ED9FBF'),
                        unhex('EE8080'), unhex('F0908080'), unhex('F48FBFBF')]) AS b)
ORDER BY src_hex;

SELECT 'a code point above U+10FFFF does not become a surrogate pair';
-- U+10FFFF, the last code point, is one character and takes two UTF-16 code units. U+110000 is not
-- a character at all, so it must not occupy a pair: the rejected sequence is one sequence (all four
-- of its bytes are present) and takes the single code unit of U+FFFD.
SELECT hex(b) AS src_hex, ${UNITS}(b) AS utf16_units
FROM (SELECT arrayJoin([unhex('F48FBFBF'), unhex('F4908080')]) AS b)
ORDER BY src_hex;
EOF

${CLICKHOUSE_CLIENT} << EOF
DROP FUNCTION IF EXISTS ${GREET};
DROP FUNCTION IF EXISTS ${UNITS};
DELETE FROM system.webassembly_modules WHERE name = '${WASM_MOD}';
EOF
