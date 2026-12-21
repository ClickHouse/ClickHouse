#!/usr/bin/env bash

# The document type declaration of the XML parser that reads configuration files: the forms it accepts
# and the ones it rejects. Expected behaviour: XML 1.0 (Fifth Edition), productions [22] prolog,
# [28] doctypedecl, [75] ExternalID, [11] SystemLiteral, [12] PubidLiteral, [13] PubidChar, and the
# normalization of a public identifier in section 4.2.2. The parser reports the declaration without
# reading the external subset (src/Common/XML/Parser.h).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

# Writes the document and prints either the value of the key `a` or the error of the parser.
# The position of the error and the name of the file are cut off: only the description of the error
# code is asserted, so that the test does not depend on how the message is composed.
function doctype()
{
    printf '%b' "$1" > "$dir/doctype.xml"
    $CLICKHOUSE_BINARY extract-from-config --config-file "$dir/doctype.xml" --key a 2>&1 \
        | sed -r -e "s/^.*SAXParseException: (.*) in '.*/\1/"
}

document='<clickhouse><a>v</a></clickhouse>'

echo "--- accepted"
# Both kinds of quotes delimit a system identifier, and a public identifier may contain the other kind.
doctype "<!DOCTYPE a SYSTEM 'sys.dtd'>$document"
doctype "<!DOCTYPE a PUBLIC 'pub id' \"sys.dtd\">$document"
# The whitespace of a public identifier is normalized, so this one is `a b` and it is accepted.
doctype "<!DOCTYPE a PUBLIC \" a  b \" 'sys.dtd'>$document"

echo "--- the keyword and the name"
# Only a document type declaration is allowed here, and only one of them.
doctype "<!ENTITY e 'v'>$document"
doctype "<!DOCTYPE a><!DOCTYPE b>$document"
# The input ends before the name, so the document has no root element.
doctype '<!DOCTYPE '
# A name cannot start with a digit, and `=` cannot follow a name.
doctype "<!DOCTYPE 1a>$document"
doctype "<!DOCTYPE a=b>$document"

echo "--- the external identifier"
# The keyword of an external identifier is PUBLIC or SYSTEM.
doctype "<!DOCTYPE a FOO 'sys.dtd'>$document"
# A system identifier is quoted, it is closed, and nothing but whitespace follows it.
doctype "<!DOCTYPE a SYSTEM sys.dtd>$document"
doctype "<!DOCTYPE a SYSTEM 'sys.dtd"
doctype "<!DOCTYPE a SYSTEM 'sys.dtd'x>$document"
# A public identifier is followed by a system identifier, which is missing here: the input ends.
doctype "<!DOCTYPE a PUBLIC 'pub id'"
# Only one system identifier.
doctype "<!DOCTYPE a SYSTEM 'sys.dtd' 'other.dtd'>$document"

echo "--- characters of a public identifier"
# `&` and `\"` are not public identifier characters.
doctype "<!DOCTYPE a PUBLIC 'a&b' 'sys.dtd'>$document"
doctype "<!DOCTYPE a PUBLIC 'a\"b' 'sys.dtd'>$document"

rm -rf "$dir"
