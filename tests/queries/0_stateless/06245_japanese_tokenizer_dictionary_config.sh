#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the 'japanese' tokenizer is registered only in a build with MeCab (USE_MECAB).

# The 'japanese' tokenizer needs a MeCab dictionary that the server configuration names under
# <tokenizer><japanese>. This covers everything that is checked before the archive is fetched: the
# section itself, both required elements, the form of <dictionary_sha>, and the archive type, which
# is taken from <dictionary_location> after a query string is removed. Expected behaviour:
# docs/reference/engines/table-engines/mergetree-family/textindexes.mdx, section
# "Japanese tokenizer dictionary".
# Every case needs its own server configuration, so every case runs its own clickhouse-local; --tmp
# gives each of them an empty data directory, so none of them reads a dictionary another one cached.
# A dictionary that loads, and an archive whose checksum does not match, are covered by the
# integration test tests/integration/test_japanese_tokenizer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"

# Prints the name of the error code of a failing query and nothing else, so that neither the message
# text nor a temporary path can reach the reference.
function error_code()
{
    sed -n -r -e 's/^.*\. \(([A-Z_]+)\)$/\1/p'
}

# Tokenizes with <dictionary_location> $1 and <dictionary_sha> $2 configured; an empty argument
# leaves that element out.
function dictionary()
{
    local body=""
    [ -n "$1" ] && body="$body<dictionary_location>$1</dictionary_location>"
    [ -n "$2" ] && body="$body<dictionary_sha>$2</dictionary_sha>"
    printf '<clickhouse><tokenizer><japanese>%s</japanese></tokenizer></clickhouse>' "$body" > "$config"
    $CLICKHOUSE_LOCAL --config-file "$config" --query "SELECT tokens('日本語', 'japanese')" 2>&1 | error_code
}

# The name and the SHA-256 of the fixture of the integration test; here the file is never read.
archive="file:///nonexistent/dictionary.tar.gz"
sha="7477c765961bc60186bb517665194d6ee0d484071d3d06182de78f6d3da553f5"

echo '--- the tokenizer is registered, and fails closed while no dictionary is configured'
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.tokenizers WHERE name = 'japanese'"
$CLICKHOUSE_CLIENT --query "SELECT tokens('日本語', 'japanese')" 2>&1 | error_code

echo '--- <dictionary_location> and <dictionary_sha> are both required'
dictionary '' "$sha"
dictionary "$archive" ''

echo '--- <dictionary_sha> must be 64 hex characters: one below 0 and one above f are both rejected'
dictionary "$archive" '-z0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd'

echo '--- the archive type comes from the location, with a query string removed'
# .bin is not an archive extension, with or without the query string.
dictionary 'file:///nonexistent/dictionary.bin?v=1' "$sha"
# .tar.gz is one once the query string is removed, so this location is accepted and read.
dictionary "$archive?v=1" "$sha"

rm -f "$config"
