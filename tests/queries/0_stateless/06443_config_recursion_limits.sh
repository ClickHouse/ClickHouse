#!/usr/bin/env bash

# A substitution that includes itself and a very deep document give an error instead of a stack overflow.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
# The files are referred to by relative names: the name of the file is a part of the error message.
cd "$dir" || exit 1

# Prints the value of the key `a`, or the error.
function extract()
{
    $CLICKHOUSE_BINARY extract-from-config --config-file "$1" --key "${2:-a}" 2>&1 \
        | sed -r \
            -e 's/^.*(SAXParseException: .* column [0-9]+).*$/\1/' \
            -e 's/^.*DB::Exception: ((Elements and substitutions|The configuration) .*): while preprocessing.*(TOO_DEEP_RECURSION).*$/\3: \1/'
}

# The arguments: the content of the file with substitutions, the content of the config, the key.
function substitute()
{
    echo "<clickhouse>$1</clickhouse>" > include.xml
    echo "<clickhouse><include_from>include.xml</include_from>$2</clickhouse>" > config.xml
    extract config.xml "${3:-a}"
}

function repeat()
{
    seq 1 "$2" | sed -e "s|.*|$1|" | tr -d '\n'
}

echo "--- a substitution that includes itself"
substitute '<loop incl="loop"/>' '<a incl="loop"/>'

echo "--- a cycle of two substitutions"
substitute '<l1><x incl="l2"/></l1><l2><y incl="l1"/></l2>' '<a incl="l1"/>'

echo "--- a cycle with 10 elements between the substitutions"
substitute "<loop>$(repeat '<x>' 10)<y incl=\"loop\"/>$(repeat '</x>' 10)</loop>" '<a incl="loop"/>'

echo "--- nested elements: 500, 501, 200000"
# The root element is one of them.
for depth in 500 501 200000
do
    {
        printf '<clickhouse><a>ok</a>'
        repeat '<x>' $((depth - 1))
        repeat '</x>' $((depth - 1))
        printf '</clickhouse>'
    } > deep.xml
    extract deep.xml
done

echo "--- 500 and 501 nested elements after substitutions"
# The value is read from the deepest element.
# The root, 498 elements and the one with the substitution.
RECURSION_LIMITS_VALUE=v substitute '' \
    "$(repeat '<x>' 498)<y from_env=\"RECURSION_LIMITS_VALUE\"/>$(repeat '</x>' 498)" \
    "$(repeat 'x.' 498)y"
section="<deep>$(repeat '<x>' 250)v$(repeat '</x>' 250)</deep>"
for depth in 250 251
do
    substitute "$section" \
        "$(repeat '<x>' $((depth - 1)))<include incl=\"deep\"/>$(repeat '</x>' $((depth - 1)))" \
        "$(repeat 'x.' $((depth - 1)))x$(repeat '.x' 249)"
done
for depth in 250 251
do
    substitute "$section" \
        "$(repeat '<x>' $((depth - 2)))<y incl=\"deep\"/>$(repeat '</x>' $((depth - 2)))" \
        "$(repeat 'x.' $((depth - 2)))y$(repeat '.x' 250)"
done

echo "--- substitutions that are not a cycle"
substitute '<x><v>1</v></x>' '<a incl="x"><b incl="x"/></a>' a.b.v
# 50 substitutions nested in each other.
substitute \
    "$(for i in {1..49}; do echo "<c$i><x incl=\"c$((i + 1))\"/></c$i>"; done)<c50>end</c50>" \
    '<a incl="c1"/>' \
    "a$(repeat '.x' 49)"
# 5000 substitutions side by side.
substitute '<x>v</x>' "$(for i in {1..5000}; do echo "<e$i incl=\"x\"/>"; done)" e5000

cd "$CUR_DIR" || exit 1
rm -rf "$dir"
