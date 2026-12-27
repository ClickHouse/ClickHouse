#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the table is on S3.

# Reads of posting lists bounded by the next list of their dictionary block from S3 match the results without the index.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS tab SYNC;
CREATE TABLE tab
(
    id UInt64,
    str String,
    INDEX idx str TYPE text(tokenizer = 'splitByNonAlpha', dictionary_block_size = 64, posting_list_block_size = 1024, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache';

-- Per part: \`alpha\`, \`even\`, \`odd\` have several segments, \`hundred\` one, \`nine\` raw postings, \`c<n>\` embedded ones.
INSERT INTO tab SELECT number,
    format('alpha {} {} c{}{}', if(number % 2 = 0, 'even', 'odd'), if(number < 9, 'nine', 'x'), toString(number % 10000),
        if(number % 40 = 0, ' hundred', ''))
FROM numbers(20000);
INSERT INTO tab SELECT number + 20000,
    format('alpha {} {} c{}{}', if(number % 2 = 0, 'even', 'odd'), if(number < 9, 'nine', 'x'), toString(number % 10000),
        if(number % 40 = 0, ' hundred', ''))
FROM numbers(20000);
"

predicates=(
    "hasToken(str, 'alpha')"
    "hasToken(str, 'even')"
    "hasToken(str, 'hundred')"
    "hasToken(str, 'nine')"
    "hasToken(str, 'c42')"
    "hasAllTokens(str, ['nine', 'hundred'])"
    "hasAllTokens(str, ['nine', 'even'])"
    "hasPhrase(str, 'alpha even')"
    "hasPhrase(str, 'odd nine')"
    "hasPhrase(str, 'x c40 hundred')"
)

# For each predicate: the count (read from the index alone) and the sum of ids, with the index, then without it.
check()
{
    local queries=""
    local no_index="SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0"
    for predicate in "${predicates[@]}"; do
        queries+="SELECT count() FROM tab WHERE $predicate; SELECT sum(id) FROM tab WHERE $predicate;"
        queries+="SELECT count() FROM tab WHERE $predicate $no_index; SELECT sum(id) FROM tab WHERE $predicate $no_index;"
    done
    $CLICKHOUSE_CLIENT -m -q "$queries" | paste -d ' ' - - - - | paste -d ' ' <(printf '%s\n' "${predicates[@]}") -
}

echo '-- two parts'
check

$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE tab FINAL"

echo '-- one merged part'
check

$CLICKHOUSE_CLIENT -q "DROP TABLE tab SYNC"
