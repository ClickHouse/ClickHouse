#!/usr/bin/env bash

# The XML parser that reads configuration files: what it supports, and the errors, with their positions,
# for documents that are not well-formed or that use what it does not support.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
# The files are referred to by relative names: the name of the file is a part of the error message.
cd "$dir" || exit 1

# Prints the value of a key, or the error of the parser.
function extract()
{
    $CLICKHOUSE_BINARY extract-from-config --config-file "$1" --key "$2" 2>&1 \
        | sed -r -e 's/^.*(SAXParseException: .* column [0-9]+).*$/\1/'
}

# Converts ASCII text to UTF-16 without a byte order mark.
function utf16le()
{
    LC_ALL=C sed -e 's/./&\x00/g'
}

function utf16be()
{
    LC_ALL=C sed -e 's/./\x00&/g'
}

echo "--- references, CDATA sections, comments and processing instructions inside a text"
printf '%s\n' \
    '<?xml version="1.0"?>' \
    '<!-- A comment with <markup> & with an ampersand -->' \
    '<?target some data?>' \
    '<clickhouse>' \
    '    <a>t&lt;&gt;&amp;&quot;&apos;&#65;&#x42;&#x44F;&#128512;<![CDATA[<raw>&amp;]]]]><![CDATA[>]]>e<!-- c -->f<?p d?>g</a>' \
    '    <empty/>' \
    '    <b><c>nested</c></b>' \
    '</clickhouse>' \
    '<!-- A comment after the document element -->' > text.xml
extract text.xml a
extract text.xml empty
extract text.xml b.c

echo "--- attributes"
printf '<clickhouse><a x="1&#10;2&amp;3\t4\n5&#9;6" y='"'"'"&lt;"'"'"' z = "" >v</a></clickhouse>' > attributes.xml
extract attributes.xml 'a[@x]' | sed -n l
extract attributes.xml 'a[@y]'
extract attributes.xml 'a[@z]'
{
    printf '<clickhouse><a'
    for i in {1..40}; do printf ' a%d="%d"' "$i" "$((i * i))"; done
    printf '/></clickhouse>'
} > many_attributes.xml
extract many_attributes.xml 'a[@a37]'

echo "--- line ends"
printf '<clickhouse><a>l1\r\nl2\rl3\n\r\r\nl6</a></clickhouse>' > line_ends.xml
extract line_ends.xml a | sed -n l

echo "--- encodings"
printf '\xef\xbb\xbf<clickhouse><a>BOM: привет, 😀</a></clickhouse>' > utf8_bom.xml
extract utf8_bom.xml a
printf '<?xml version="1.0" encoding="UTF-8"?><clickhouse><a>UTF-8: привет, 😀</a></clickhouse>' > utf8.xml
extract utf8.xml a
printf '<?xml version="1.0" encoding="ISO-8859-1"?><clickhouse><a>ISO-8859-1: caf\xe9 \xa3</a></clickhouse>' > latin1.xml
extract latin1.xml a
printf '<?xml version="1.0" encoding="US-ASCII" standalone="yes"?><clickhouse><a>US-ASCII</a></clickhouse>' > ascii.xml
extract ascii.xml a
{
    printf '\xff\xfe'
    printf '<clickhouse><a>UTF-16LE: ' | utf16le
    # U+00E9, U+044F and U+1F600 as a surrogate pair.
    printf '\xe9\x00\x4f\x04\x3d\xd8\x00\xde'
    printf '</a></clickhouse>' | utf16le
} > utf16le.xml
extract utf16le.xml a
{
    printf '\xfe\xff'
    printf '<?xml version="1.0" encoding="UTF-16"?><clickhouse><a>UTF-16BE: ' | utf16be
    printf '\x00\xe9\x04\x4f\xd8\x3d\xde\x00'
    printf '</a></clickhouse>' | utf16be
} > utf16be.xml
extract utf16be.xml a
# Without a byte order mark the encoding is detected by the first character.
printf '<clickhouse><a>UTF-16LE without BOM</a></clickhouse>' | utf16le > utf16le_no_bom.xml
extract utf16le_no_bom.xml a
printf '<?xml version="1.0" encoding="no-such-encoding"?><clickhouse><a>v</a></clickhouse>' > unknown_encoding.xml
extract unknown_encoding.xml a
printf '<?xml version="1.0" encoding="UTF-16"?><clickhouse><a>v</a></clickhouse>' > wrong_encoding.xml
extract wrong_encoding.xml a

echo "--- document type declaration"
printf '<!DOCTYPE clickhouse><clickhouse><a>name only</a></clickhouse>' > doctype.xml
extract doctype.xml a
printf '<!DOCTYPE clickhouse SYSTEM "clickhouse.dtd"><clickhouse><a>system</a></clickhouse>' > doctype_system.xml
extract doctype_system.xml a
printf '<!DOCTYPE clickhouse PUBLIC "-//Example//DTD Config//EN" "clickhouse.dtd"><clickhouse><a>public</a></clickhouse>' > doctype_public.xml
extract doctype_public.xml a
printf '<!DOCTYPE clickhouse [<!ENTITY e "value">]>\n<clickhouse><a>&e;</a></clickhouse>' > internal_subset.xml
extract internal_subset.xml a

echo "--- large documents"
{
    printf '<clickhouse><!-- '
    head -c 100000 /dev/zero | tr '\0' 'c'
    printf ' --><a x="'
    head -c 100000 /dev/zero | tr '\0' 'y'
    printf '">'
    head -c 1000000 /dev/zero | tr '\0' 'x'
    printf '</a>'
    seq 1 20000 | sed -r -e 's/^(.*)$/<e\1 n="\1">\&amp;\1<\/e\1>/'
    printf '</clickhouse>'
} > large.xml
extract large.xml a | wc -c
extract large.xml 'a[@x]' | wc -c
extract large.xml e20000
extract large.xml 'e12345[@n]'

echo "--- errors"
function error()
{
    printf '%b' "$1" > error.xml
    extract error.xml a
}
# Empty and truncated documents.
error ''
error '   \n'
error '<clickhouse><a>v</a>'
error '<clickhouse><a>v</a></clickhou'
error '<clickhouse><a x="1'
error '<clickhouse><a>v</a><!-- comment'
error '<clickhouse><a>v</a><![CDATA[text'
error '<clickhouse><a>\xd0'
# The structure.
error '<clickhouse><a>v</b></clickhouse>'
error '<clickhouse><a>v</a></clickhouse><b/>'
error '<clickhouse><a>v</a></clickhouse>text'
error 'text<clickhouse><a>v</a></clickhouse>'
error '<clickhouse>\n<a>v</a>\n</clickhouse>\n<?xml version="1.0"?>'
error ' <?xml version="1.0"?><clickhouse><a>v</a></clickhouse>'
error '<?xml version="2.0"?><clickhouse><a>v</a></clickhouse>'
error '<?xml encoding="UTF-8"?><clickhouse><a>v</a></clickhouse>'
# Attributes.
error '<clickhouse><a x="1" y="2" x="3">v</a></clickhouse>'
error '<clickhouse><a a1="" a2="" a3="" a4="" a5="" a6="" a7="" a8="" a9="" a10="" a11="" a12="" a7="">v</a></clickhouse>'
error '<clickhouse><a x=1>v</a></clickhouse>'
error '<clickhouse><a x>v</a></clickhouse>'
error '<clickhouse><a x="<">v</a></clickhouse>'
error '<clickhouse><a x="1"y="2">v</a></clickhouse>'
# References.
error '<clickhouse><a>&nbsp;</a></clickhouse>'
error '<clickhouse><a x="&unknown;">v</a></clickhouse>'
error '<clickhouse><a>&#0;</a></clickhouse>'
error '<clickhouse><a>&#xD800;</a></clickhouse>'
error '<clickhouse><a>&#x110000;</a></clickhouse>'
error '<clickhouse><a>&amp</a></clickhouse>'
error '<clickhouse><a>a & b</a></clickhouse>'
# Characters and tokens.
error '<clickhouse><a>\x01</a></clickhouse>'
error '<clickhouse><a>\xff</a></clickhouse>'
error '<clickhouse><a>\xc0\x80</a></clickhouse>'
error '<clickhouse><a>]]></a></clickhouse>'
error '<clickhouse><a><!-- a -- b --></a></clickhouse>'
error '<clickhouse><a>1 < 2</a></clickhouse>'
error '<clickhouse><1a>v</1a></clickhouse>'
error '<clickhouse><a><?xml version="1.0"?></a></clickhouse>'
# The column is counted in characters, not in bytes.
error '<clickhouse>\n\n  <a>привет, 😀 &error;</a>\n</clickhouse>'

cd "$CUR_DIR" || exit 1
rm -rf "$dir"
