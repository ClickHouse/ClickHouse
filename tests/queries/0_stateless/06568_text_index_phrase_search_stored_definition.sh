#!/usr/bin/env bash
# https://github.com/ClickHouse/ClickHouse/issues/139013
# `enable_text_index_phrase_search` gates only new text indexes with `support_phrase_search = 1`: a table that already
# has one still loads and works when the setting is off, e.g. because `compatibility` is below 26.12.
# `clickhouse-local` stands in for a server restart with another `compatibility`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

data_dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}_data"
rm -rf "$data_dir"

local_query() { $CLICKHOUSE_LOCAL --path="$data_dir" "$@"; }
# The name of the error a statement fails with, or `OK`.
error_name()
{
    local out
    if out=$(local_query "$@" 2>&1); then
        echo OK
    else
        grep -o -m1 -E '\([A-Z_]+\)' <<< "$out" | tail -1 | tr -d '()'
    fi
}

index="INDEX idx s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)"
phrase="SELECT count() FROM t WHERE hasPhrase(s, 'quick brown') SETTINGS force_data_skipping_indices = 'idx'"

echo 'created at default settings'
local_query --query "
    CREATE TABLE t (s String, $index) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t VALUES ('quick brown fox'), ('brown quick');
    $phrase;
"

for compatibility in 26.11 26.10 26.7; do
    echo "loaded with compatibility $compatibility"
    local_query --compatibility "$compatibility" --query "$phrase"
done

echo 'INSERT, DETACH and ATTACH, and an unrelated ALTER with compatibility 26.11'
local_query --compatibility 26.11 --query "
    INSERT INTO t VALUES ('a quick brown dog');
    DETACH TABLE t;
    ATTACH TABLE t;
    ALTER TABLE t ADD COLUMN n UInt8;
    $phrase;
"

# Below 26.11 the default posting list codec is `none`: a new part has positions without a codec, which still answers phrases.
echo 'INSERT and merge with compatibility 26.10'
local_query --compatibility 26.10 --query "
    INSERT INTO t (s) VALUES ('quick brown bear');
    OPTIMIZE TABLE t FINAL;
    $phrase;
"

echo 'a new phrase search index is rejected with compatibility 26.11'
error_name --compatibility 26.11 --query "CREATE TABLE t2 (s String, $index) ENGINE = MergeTree ORDER BY tuple()"
error_name --compatibility 26.11 --query "ALTER TABLE t ADD INDEX idx2 s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)"

echo 'turning the setting off on the table is rejected'
error_name --query "ALTER TABLE t MODIFY SETTING enable_text_index_phrase_search = 0"
error_name --query "ALTER TABLE t MODIFY SETTING allow_experimental_text_index_phrase_search = 0"

# The table's setting is off already there, so the index keeps the state it loaded with, like the codec check does.
echo 'setting it to 0 with compatibility 26.11, where it is 0 already, is accepted'
error_name --compatibility 26.11 --query "ALTER TABLE t MODIFY SETTING enable_text_index_phrase_search = 0"

echo 'at default settings again'
local_query --query "$phrase; DROP TABLE t;"

rm -rf "$data_dir"
