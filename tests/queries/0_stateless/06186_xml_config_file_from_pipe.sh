#!/usr/bin/env bash

# An XML configuration file that is not a regular file. A pipe gives the document in portions, so the file is read
# until the portions end and not until the first short read. A directory is reported as a directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
# The files are referred to by relative names: the name of the file is a part of the error message.
cd "$dir" || exit 1

# Leaves the message of the error. The number of the file descriptor of a pipe is not fixed.
function message()
{
    sed -r -e 's/^.*(SAXParseException: .* column [0-9]+).*$/\1/' -e 's/^.*(Cannot open file: [^(]*[^( ]).*$/\1/' -e 's!/dev/fd/[0-9]+!/dev/fd/N!'
}

# The document is larger than the buffer of a pipe and than the buffer of the parser, and it has multi-byte characters
# all over it, so the portions end in the middle of a character.
{
    echo '<?xml version="1.0" encoding="UTF-8"?>'
    echo '<clickhouse>'
    seq 1 20000 | sed -r -e 's!^(.*)$!    <key_\1 attr="\1">значение \1 \&lt;\&amp;\&gt;</key_\1>!'
    echo '</clickhouse>'
} > large.xml

echo "--- a regular file"
$CLICKHOUSE_BINARY extract-from-config --config-file large.xml --key key_20000

echo "--- a pipe"
$CLICKHOUSE_BINARY extract-from-config --config-file <(cat large.xml) --key key_19999
$CLICKHOUSE_BINARY extract-from-config --config-file <(cat large.xml) --key 'key_1[@attr]'

echo "--- the standard input"
$CLICKHOUSE_BINARY extract-from-config --config-file /dev/stdin --key key_12345 < large.xml
cat large.xml | $CLICKHOUSE_BINARY extract-from-config --config-file /dev/stdin --key 'key_12345[@attr]'

echo "--- a pipe that ends in the middle of the document"
$CLICKHOUSE_BINARY extract-from-config --config-file <(head -c 300000 large.xml) --key key_1 2>&1 | message

echo "--- a pipe without data"
$CLICKHOUSE_BINARY extract-from-config --config-file <(true) --key key_1 2>&1 | message

echo "--- a directory"
mkdir directory.xml
$CLICKHOUSE_BINARY extract-from-config --config-file directory.xml --key key_1 2>&1 | message

cd / || exit 1
rm -rf "$dir"
