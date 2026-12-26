#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A text index with `coarse_granularity` stores blocks of rows in its posting lists.
# Every query must return the same result as for the table without the index, for all ways of applying the posting lists.

# tokenizer | coarse_granularity | posting_list_codec | posting_list_block_size
configs=(
    "ngrams(3)|2|pfor|1048576"
    "sparseGrams(3, 6)|128|bitpacking|1048576"
    "splitByNonAlpha|65536|pfor|1048576"
    "ngrams(3)|4|bitpacking|256"
    "splitByNonAlpha|8|pfor|128"
)

# 'needle' is in every 1013th row, 'cluster' in 101 consecutive rows, 'unique' in 3 rows.
# The ranges of the primary key clip the postings to blocks that hold rows outside of them.
filters=(
    "hasAnyTokens(s, 'needle')"
    "hasAllTokens(s, 'needle cluster')"
    "hasAnyTokens(s, 'unique cluster')"
    "s LIKE '%needle%'"
    "NOT hasAnyTokens(s, 'needle')"
    "hasAnyTokens(s, 'needle') OR hasAllTokens(s, 'unique')"
    "hasAllTokens(s, 'row17') AND NOT hasAnyTokens(s, 'unique')"
    "id BETWEEN 3000 AND 21000 AND hasAnyTokens(s, 'needle')"
    "id BETWEEN 15200 AND 15230 AND hasAllTokens(s, 'cluster')"
    "id BETWEEN 12000 AND 13000 AND hasAllTokens(s, 'row17')"
)

# Ways to apply the posting lists, checked for all configs.
apply_variants=(
    "text_index_posting_list_apply_mode = 'lazy', text_index_postings_intersection_algorithm = 'bruteforce'"
    "text_index_posting_list_apply_mode = 'lazy', text_index_postings_intersection_algorithm = 'leapfrog'"
    "text_index_posting_list_apply_mode = 'materialize'"
)

# Ways to use the index in the plan. They do not depend on the format of the posting lists, so they are checked for the last config.
plan_variants=(
    "use_skip_indexes_on_data_read = 0"
    "query_plan_direct_read_from_text_index = 0"
    "query_plan_text_index_add_hint = 0"
)

# One query for all filters: `label`, the number of the filter, the number of the found rows and the sum of their ids.
function select_all_filters()
{
    local table=$1 label=$2 settings=$3 union="" i
    for i in "${!filters[@]}"
    do
        union+="${union:+ UNION ALL }SELECT $i AS filter, count() AS rows, sum(id) AS ids FROM $table WHERE ${filters[$i]}"
    done
    echo "SELECT '$label', * FROM ($union) ORDER BY filter SETTINGS use_query_condition_cache = 0${settings:+, $settings};"
}

# Two parts with numbers of rows that are not multiples of the granularity.
function insert_two_parts()
{
    local table=$1 source=$2
    echo "INSERT INTO $table SELECT * FROM $source WHERE id < 17001 SETTINGS max_insert_threads = 1;"
    echo "INSERT INTO $table SELECT * FROM $source WHERE id >= 17001 SETTINGS max_insert_threads = 1;"
}

sql="
SET force_primary_key_reverse_order = 0;
CREATE TABLE expected (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO expected SELECT number,
    concat('row', toString(number % 97), ' ',
        if(number % 1013 = 7, 'needle ', ''),
        if(number BETWEEN 15150 AND 15250, 'cluster ', ''),
        if(number IN (5, 20000, 30010), 'unique ', ''),
        'v', toString(intHash32(number) % 1000))
FROM numbers(30011);
$(select_all_filters expected expected "")"

for config_num in "${!configs[@]}"
do
    IFS='|' read -r tokenizer granularity codec block_size <<< "${configs[$config_num]}"
    table="tab_$config_num"

    sql+="
        CREATE TABLE $table
        (
            id UInt64,
            s String,
            INDEX idx s TYPE text(tokenizer = $tokenizer, coarse_granularity = $granularity,
                posting_list_codec = '$codec', posting_list_block_size = $block_size)
        )
        ENGINE = MergeTree ORDER BY id
        SETTINGS allow_experimental_text_index_coarse_granularity = 1, index_granularity = 1024, index_granularity_bytes = '100Mi';
        $(insert_two_parts "$table" expected)"

    variants=("${apply_variants[@]}")
    [[ $config_num -eq $((${#configs[@]} - 1)) ]] && variants+=("${plan_variants[@]}")

    for variant in "${variants[@]}"
    do
        sql+=$(select_all_filters "$table" "$table: ${variant//\'/}" "$variant")
    done

    sql+="
        DROP TABLE $table;"
done

sql+="
DROP TABLE expected;"

# Prints the expected results, and for every variant the number of filters with the same result or the differences.
$CLICKHOUSE_CLIENT -q "$sql" | awk -F '\t' '
    function report() { if (label != "" && label != "expected") print label ": " same " filters match" }
    $1 != label { report(); label = $1; same = 0 }
    $1 == "expected" { expected[$2] = $3 "\t" $4; print $2, $3; next }
    $3 "\t" $4 == expected[$2] { ++same; next }
    { print label ": filter", $2, "returned", $3, $4, "instead of", expected[$2] }
    END { report() }'
