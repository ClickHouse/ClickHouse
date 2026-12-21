#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: python3 re-encodes the metadata of the backup to UTF-16.

# The metadata of a backup is an XML document, and the parser that reads it supports UTF-16
# (see the comment of `DB::XML::Parser` in src/Common/XML/Parser.h): a byte order mark selects
# the byte order, a surrogate pair becomes one character, and a surrogate that is not a part of
# a pair is not a character, so the parser reports it as an error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir/home"
# `allowed_path` is relative to the path of the server, so the backups stay inside the directory of the test.
printf '%s' '<clickhouse><backups><allowed_path>.</allowed_path></backups></clickhouse>' > "$dir/config.xml"

function local_query()
{
    $CLICKHOUSE_LOCAL --config-file "$dir/config.xml" --path "$dir/home" --query "$1"
}

# The name of the base backup holds U+1F600, which is outside the basic multilingual plane, so
# the `<base_backup>` element of the metadata of `b2` needs a surrogate pair when it is written
# in UTF-16, and the rows that `b2` keeps in its base are restored only when that pair decodes
# to exactly that character: the decoded name is the name of a directory that must be found.
local_query "
    CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1), (2), (3);
    BACKUP TABLE t TO File('b😀') SETTINGS id = 'base-ab😀cd' FORMAT Null;
    INSERT INTO t VALUES (4), (5);
    BACKUP TABLE t TO File('b2') SETTINGS id = 'utf16-ab😀cd', base_backup = File('b😀') FORMAT Null;
"

python3 - "$dir/home" <<'EOF'
import pathlib
import shutil
import sys

home = pathlib.Path(sys.argv[1])
text = (home / "b2" / ".backup").read_text(encoding="utf-8")
base = "File(&apos;b\U0001F600&apos;)"
# Without that character the variants below would hold no surrogate pair at all.
assert base in text, "the name of the base backup is not in the metadata"
little = text.encode("utf-16-le")
# The boundary between two tags, counted in code units, not in characters: the character above
# is one character of Python and two code units of UTF-16. One surrogate that is alone is put
# there, and nothing else, so when the decoder drops it instead of reporting it the document is
# again the one of the variant `le`, which restores, and the test sees the difference.
cut = len(text[: text.index("<contents>")].encode("utf-16-le"))
high, low = b"\x3d\xd8", b"\x00\xdc"

variants = {
    "le": b"\xff\xfe" + little,
    "be": b"\xfe\xff" + text.encode("utf-16-be"),
    # The same document, but with the one character of the name replaced by U+FFFD: this is what
    # the parser would hand over if it decoded the surrogate pair to another character.
    "other": b"\xff\xfe" + text.replace(base, "File(&apos;b�&apos;)").encode("utf-16-le"),
    # A high surrogate that no low surrogate follows: the next code unit is the `<` of `<contents>`.
    "high": b"\xff\xfe" + little[:cut] + high + little[cut:],
    # A low surrogate that no high surrogate precedes.
    "low": b"\xff\xfe" + little[:cut] + low + little[cut:],
    # The document ends in the middle of a surrogate pair.
    "end": b"\xff\xfe" + little + high,
}
for name, content in variants.items():
    shutil.copytree(home / "b2", home / ("c_" + name))
    (home / ("c_" + name) / ".backup").write_bytes(content)
EOF

function restore()
{
    local_query "RESTORE TABLE t AS t_$1 FROM File('c_$1') FORMAT Null; SELECT count(), sum(x) FROM t_$1;"
}

# Each surrogate that is alone is reported on its own: the restore must not succeed.
function expect_rejected()
{
    local_query "RESTORE TABLE t AS t_$1 FROM File('c_$1') FORMAT Null;" 2>&1 \
        | grep -o -F -m1 POCO_EXCEPTION || echo "the surrogate that is alone was accepted"
}

echo "--- a byte order mark of UTF-16, little endian"
restore le
echo "--- a byte order mark of UTF-16, big endian"
restore be
# Three of the five rows live in the base backup, so the two counts above are the proof that the
# surrogate pair became U+1F600: another character gives the name of a directory that is not
# there, which is what the next variant shows.
echo "--- the name of the base backup with another character in the place of U+1F600"
restore other 2>&1 | grep -o -F -m1 BACKUP_NOT_FOUND
echo "--- a high surrogate that no low surrogate follows"
expect_rejected high
echo "--- a low surrogate that no high surrogate precedes"
expect_rejected low
echo "--- the end of the document in the middle of a surrogate pair"
expect_rejected end

rm -rf "$dir"
