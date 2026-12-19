#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A text index with `coarse_granularity` stores blocks of rows in its posting lists.
# Every query must return the same result as without the index, for all ways of applying the posting lists.

# tokenizer | coarse_granularity | posting_list_codec | posting_list_block_size
configs=(
    "ngrams(3)|2|pfor|1048576"
    "ngrams(3)|16|bitpacking|256"
    "sparseGrams(3, 6)|8|pfor|128"
    "sparseGrams(3, 6)|128|bitpacking|1048576"
    "splitByNonAlpha|4|pfor|128"
    "splitByNonAlpha|65536|pfor|1048576"
)

# 'needle' is in every 1013th row, 'cluster' in 101 consecutive rows, 'unique' in 3 rows.
# The ranges of the primary key clip the postings to blocks that hold rows outside of them.
queries=(
    "hasAnyTokens(s, 'needle')"
    "hasAllTokens(s, 'needle cluster')"
    "hasAnyTokens(s, 'unique cluster')"
    "hasToken(s, 'needle')"
    "s LIKE '%needle%'"
    "match(s, 'clu.ter')"
    "NOT hasAnyTokens(s, 'needle')"
    "hasAnyTokens(s, 'needle') OR hasAllTokens(s, 'unique')"
    "hasAllTokens(s, 'row17') AND NOT hasAnyTokens(s, 'unique')"
    "id BETWEEN 3000 AND 21000 AND hasAnyTokens(s, 'needle')"
    "id BETWEEN 15200 AND 15230 AND hasAllTokens(s, 'cluster')"
    "id BETWEEN 1000 AND 29000 AND hasAnyTokens(s, 'unique cluster')"
)

variants=(
    "use_skip_indexes = 0"
    "text_index_posting_list_apply_mode = 'lazy', text_index_postings_intersection_algorithm = 'bruteforce'"
    "text_index_posting_list_apply_mode = 'lazy', text_index_postings_intersection_algorithm = 'leapfrog'"
    "text_index_posting_list_apply_mode = 'materialize'"
    "use_skip_indexes_on_data_read = 0"
    "query_plan_direct_read_from_text_index = 0"
    "query_plan_text_index_add_hint = 0"
)

common_settings="force_primary_key_reverse_order = 0, use_query_condition_cache = 0"

for config_num in "${!configs[@]}"
do
    IFS='|' read -r tokenizer granularity codec block_size <<< "${configs[$config_num]}"

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS tab;
        CREATE TABLE tab
        (
            id UInt64,
            s String,
            INDEX idx s TYPE text(tokenizer = $tokenizer, coarse_granularity = $granularity,
                posting_list_codec = '$codec', posting_list_block_size = $block_size)
        )
        ENGINE = MergeTree ORDER BY id
        SETTINGS allow_experimental_text_index_coarse_granularity = 1, index_granularity = 1024, index_granularity_bytes = '100Mi';
    " --force_primary_key_reverse_order 0

    # Two parts with numbers of rows that are not multiples of the granularity.
    for range in "0 17001" "17001 13010"
    do
        read -r start count <<< "$range"
        $CLICKHOUSE_CLIENT -q "
            INSERT INTO tab SELECT number,
                concat('row', toString(number % 97), ' ',
                    if(number % 1013 = 7, 'needle ', ''),
                    if(number BETWEEN 15150 AND 15250, 'cluster ', ''),
                    if(number IN (5, 20000, 30010), 'unique ', ''),
                    'v', toString(intHash32(number) % 1000))
            FROM numbers($start, $count)"
    done

    sql=""
    for query_num in "${!queries[@]}"
    do
        for variant_num in "${!variants[@]}"
        do
            sql+="SELECT $query_num, $variant_num, count(), sum(id) FROM tab WHERE ${queries[$query_num]} SETTINGS $common_settings, ${variants[$variant_num]};"
        done
    done

    echo "config $config_num"
    # The first variant reads without the index: it is the expected result of the other variants.
    $CLICKHOUSE_CLIENT -q "$sql" | awk -F '\t' '
        $2 == 0 { expected = $3 "\t" $4; print $1, $3; next }
        $3 "\t" $4 != expected { print "query", $1, "variant", $2, "returned", $3, $4, "instead of", expected }'
done

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
